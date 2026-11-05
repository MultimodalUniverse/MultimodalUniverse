"""Independent checks of expression semantics, actual field paths, and projected Arrow reads."""

from unittest.mock import Mock

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mmu import expressions_and_filters as e


def test_temporary_dependencies_and_metadata(analysis_table):
    specs = e.normalize_derived_columns({
        "squared": {"expression": "ratio ** 2", "description": "Squared ratio"},
        "ratio": {"expression": "measurement / uncertainty"},
        "nested": {"expression": "properties.score * 2"},
    })
    before = analysis_table.to_pylist()
    schema = e.validate_expression_schema(analysis_table.schema, specs)
    result = e.append_derived_columns(analysis_table.to_batches()[0], list(specs), specs)
    assert result.schema.equals(schema, check_metadata=True)
    assert result.column("ratio").to_pylist() == [1., 2., None, None, 3., 4., 5., 6.]
    assert result.column("squared").to_pylist() == [1., 4., None, None, 9., 16., 25., 36.]
    assert result.column("nested").to_pylist() == [0., 2., None, 6., 8., 10., 12., None]
    assert result.schema.field("squared").metadata[b"description"] == b"Squared ratio"
    for field in analysis_table.schema:
        assert field.equals(result.schema.field(field.name), check_metadata=True)
    assert analysis_table.to_pylist() == before


def test_boolean_missingness_and_filter_conjunction(analysis_table):
    spec = e.parse_derived_expression("good", "(measurement > 4) and eligible")
    result = e.evaluate_derived_column(analysis_table.to_batches()[0], spec)
    assert np.flatnonzero(result.missing).tolist() == [2]
    assert np.flatnonzero(result.values & ~result.missing).tolist() == [4, 6]
    filters = e.normalize_filters({"chosen": [{"column": "properties.score", "operator": ">", "value": 3}, {"column": "eligible", "operator": "=", "value": True}]})
    assert np.flatnonzero(e.batch_filter_mask(analysis_table.to_batches()[0], filters["chosen"])).tolist() == [4, 6]
    assert e.batch_filter_mask(analysis_table.to_batches()[0], filters["all"]).all()


@pytest.mark.parametrize("function,expression", [("abs", "abs(x)"), ("log", "log(x)"), ("ln", "ln(x)"), ("log10", "log10(x)"), ("log1p", "log1p(x)"), ("sqrt", "sqrt(x)"), ("minimum", "minimum(x, 2)"), ("maximum", "maximum(x, 2)")])
def test_whitelisted_numeric_functions(function, expression):
    batch = pa.record_batch({"x": [1., 4., None]})
    result = e.evaluate_derived_column(batch, e.parse_derived_expression("result", expression))
    func = e.DERIVED_EXPRESSION_FUNCTIONS[function]
    expected = func(np.array([1., 4.]), 2) if function in {"minimum", "maximum"} else func(np.array([1., 4.]))
    np.testing.assert_allclose(result.values[:2], expected)
    assert result.missing.tolist() == [False, False, True]


@pytest.mark.parametrize("expression", ["__import__('os')", "x[0]", "(lambda x: x)(x)", "x.__class__()", "np.sqrt(x)", "x // 2", "[x]", "x & 1", "sqrt(x, 2)", "sqrt(x=x)"])
def test_unsupported_syntax_is_rejected(expression):
    with pytest.raises(ValueError):
        e.parse_derived_expression("result", expression)


def test_integer_comparisons_are_exact_and_arithmetic_guarded():
    value = 2**53 + 1
    batch = pa.record_batch({"identifier": pa.array([value, value + 1], type=pa.uint64())})
    spec = e.parse_derived_expression("exact", f"identifier == {value}")
    assert e.evaluate_derived_column(batch, spec).values.tolist() == [True, False]
    with pytest.raises(ValueError, match="precision"):
        e.evaluate_derived_column(batch, e.parse_derived_expression("unsafe", "identifier + 1"))


def test_nonfinite_values_and_explicit_null_operators():
    batch = pa.record_batch({"x": [None, np.nan, np.inf, 1.]})
    filters = e.normalize_filters({"null": [{"column": "x", "operator": "IS NULL"}], "positive": [{"column": "x", "operator": ">", "value": 0}]})
    assert e.batch_filter_mask(batch, filters["null"]).tolist() == [True, False, False, False]
    assert e.batch_filter_mask(batch, filters["positive"]).tolist() == [False, False, False, True]
    batch = pa.record_batch({"x": [-1., 0., 4.]})
    result = e.evaluate_derived_column(batch, e.parse_derived_expression("root", "sqrt(x)"))
    assert result.missing.tolist() == [True, False, False]


def test_membership_strings_and_type_errors():
    batch = pa.record_batch({"label": [None, "a", "b"], "number": [1, 2, 3]})
    spec = e.normalize_filters({"selected": [{"column": "label", "operator": "IN", "value": [None, "b"]}]})["selected"]
    assert e.batch_filter_mask(batch, spec).tolist() == [False, False, True]
    spec = e.normalize_filters({"bad": [{"column": "number", "operator": "=", "value": "2"}]})["bad"]
    with pytest.raises(ValueError, match="incompatible"):
        e.batch_filter_mask(batch, spec)


def test_schema_validation_and_no_implicit_aliases(analysis_table):
    for expression in ["properties_score * 2", "properties.unknown * 2", "measurement.__class__"]:
        with pytest.raises(ValueError, match="unknown"):
            e.validate_expression_schema(analysis_table.schema, {"result": e.parse_derived_expression("result", expression)})
    with pytest.raises(ValueError, match="nested tensor"):
        e.validate_expression_schema(analysis_table.schema, {"result": e.parse_derived_expression("result", "properties.samples * 2")})
    with pytest.raises(ValueError, match="collid"):
        e.validate_expression_schema(analysis_table.schema, {"measurement": e.parse_derived_expression("measurement", "uncertainty * 2")})
    specs = e.normalize_derived_columns({"a": {"expression": "b * 2"}, "b": {"expression": "a + 1"}})
    with pytest.raises(ValueError, match="cycle"):
        e.validate_expression_schema(analysis_table.schema, specs)


def test_projection_preserves_parent_nulls_and_field_metadata(analysis_inputs, analysis_table):
    parquet = pq.ParquetFile(analysis_inputs[0])
    proxy = Mock(schema_arrow=parquet.schema_arrow, iter_batches=Mock(wraps=parquet.iter_batches))
    batches = list(e.iter_expression_batches(proxy, ["properties.score"], batch_size=2))
    assert proxy.iter_batches.call_args.kwargs == {"columns": ["properties.score"], "batch_size": 2}
    assert [value for batch in batches for value in batch.column(0).to_pylist()] == [0., 1., None, 3.]
    for batch in batches:
        assert batch.schema.field(0).metadata == {b"unit": b"score", b"custom": b"preserve me"}
        assert batch.schema.field(0).nullable
        assert batch.schema.metadata == analysis_table.schema.metadata
    with pytest.raises(ValueError, match="Unknown"):
        list(e.iter_expression_batches(proxy, ["properties_score"], batch_size=2))


def test_multilevel_paths_and_ambiguous_schema():
    field = pa.field("outer", pa.struct([pa.field("inner", pa.struct([pa.field("value", pa.int64(), nullable=False)]))]))
    batch = pa.RecordBatch.from_pylist([{"outer": {"inner": {"value": 3}}}, {"outer": None}, {"outer": {"inner": None}}], schema=pa.schema([field]))
    assert e.expression_array(batch, "outer.inner.value").to_pylist() == [3, None, None]
    ambiguous = pa.schema([pa.field("a.b", pa.int64()), pa.field("a", pa.struct([pa.field("b", pa.int64())]))])
    with pytest.raises(ValueError, match="Ambiguous"):
        e.schema_fields(ambiguous)


@pytest.mark.parametrize("config", [{"x": {"expression": "measurement", "persist": True}}, {"x": {"expression": "measurement", "persist": "false"}}, {"x": {"expression": "measurement", "typo": True}}])
def test_read_only_expression_configuration(config):
    with pytest.raises(ValueError):
        e.normalize_derived_columns(config)


@pytest.mark.parametrize("cut", [{"table": "source", "column": "x", "operator": ">", "value": 1}, {"column": "x", "operator": "IN", "value": 1}, {"column": "x", "operator": ">"}, {"column": "x", "operator": "LIKE", "value": 1}])
def test_invalid_filters(cut):
    with pytest.raises(ValueError):
        e.normalize_filters({"bad": [cut]})
