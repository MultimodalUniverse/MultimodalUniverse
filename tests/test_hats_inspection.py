"""Read-only inspection checks on generic scalar inputs and a small native HATS collection."""

from dataclasses import replace
import hashlib
import time
from unittest.mock import Mock

from astropy import units as u
import matplotlib
import matplotlib.pyplot as plt
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mmu import expressions_and_filters as e
from mmu import hats_inspection as i


def test_schema_metadata_and_scalar_missingness(analysis_table, analysis_inputs):
    columns = i.schema_column_info(analysis_table.schema)
    assert columns["properties.score"].metadata == {"unit": "score", "custom": "preserve me"}
    assert columns["properties.samples"].is_nested
    summary = {row["column"]: row for row in i.collect_schema_summary(columns)}
    assert summary["properties.samples"]["inner_shape"] == "(3,)"
    assert summary["properties.score"]["metadata"]["custom"] == "preserve me"
    rates = {row["column"]: row for row in i.compute_null_rates(analysis_inputs, columns, 8)}
    assert rates["measurement"]["missing"] == 1
    assert rates["properties.score"]["missing"] == 2
    assert rates["properties.score"]["missing_rate"] == 0.25
    assert "properties.samples" not in rates


def test_no_product_flag_shortcuts(tmp_path):
    table = pa.table({"store_image": [False, False], "image_quantity": [1., None]})
    path = tmp_path / "ordinary_columns.parquet"
    pq.write_table(table, path)
    rates = {row["column"]: row["missing"] for row in i.compute_null_rates([path], i.schema_column_info(table.schema), 2)}
    assert rates == {"store_image": 0, "image_quantity": 1}


def test_typed_value_counts_and_filtered_nested_fields(analysis_inputs):
    counts = i.compute_unique_counts(analysis_inputs, "label")
    assert counts[None] == 2
    assert counts["None"] == 2
    assert counts["<MISSING>"] == 1
    assert counts[""] == 1
    assert sum(counts.values()) == 8
    assert None not in i.compute_unique_counts(analysis_inputs, "label", include_missing=False)
    selected = e.normalize_filters({"selected": [{"column": "properties.score", "operator": ">", "value": 3}]})["selected"]
    assert dict(i.compute_unique_counts(analysis_inputs, "label", filter_spec=selected)) == {None: 1, "alpha": 1, "": 1}


def test_filter_totals_and_independent_cut_exclusions(analysis_inputs):
    filters = e.normalize_filters({"selected": [{"column": "measurement", "operator": ">", "value": 4}, {"column": "eligible", "operator": "=", "value": True}]})
    summaries = {summary.spec.name: summary for summary in i.compute_filter_counts(analysis_inputs, filters, 8)}
    assert summaries["all"].kept == 8
    assert summaries["selected"].kept == 2
    assert summaries["selected"].cut_excluded == (4, 5)


def test_repeated_nans_are_one_typed_entry(tmp_path):
    path = tmp_path / "typed_nans.parquet"
    pq.write_table(pa.table({"value": [np.nan, None, np.nan, 1., np.nan]}), path, row_group_size=2)
    counts = i.compute_unique_counts([path], "value")
    assert counts[np.nan] == 3
    assert counts[None] == 1 and counts[1.] == 1 and len(counts) == 3
    without_nulls = i.compute_unique_counts([path], "value", include_missing=False)
    assert without_nulls[np.nan] == 3 and None not in without_nulls
    pq.write_table(pa.table({"value": ["NaN", None, "NaN", "None"]}), path)
    counts = i.compute_unique_counts([path], "value")
    assert dict(counts) == {"NaN": 2, None: 1, "None": 1}


def test_histogram_transforms_and_temporary_expressions(analysis_inputs):
    values, summary = i.collect_hist_values(analysis_inputs, i.HistSpec("measurement", "log10"))
    assert summary == {"total": 8, "nulls": 1, "nonfinite": 0, "transform_dropped": 1, "plotted": 6}
    np.testing.assert_allclose(values, np.log10([1., 4., 9., 16., 25., 36.]))
    derived = e.normalize_derived_columns({"ratio": {"expression": "measurement / uncertainty"}})
    selected = e.normalize_filters({"selected": [{"column": "properties.score", "operator": ">", "value": 3}]})["selected"]
    values, summary = i.collect_hist_values(analysis_inputs, i.HistSpec("ratio"), selected, derived)
    assert values.tolist() == [3., 4., 5.]
    assert summary["total"] == 3
    fig, ax = plt.subplots()
    backend = matplotlib.get_backend()
    actual_fig, actual_ax = i.plot_histogram(values, i.HistSpec("ratio"), fig=fig, ax=ax)
    assert actual_fig is fig and actual_ax is ax
    fig.canvas.draw()
    assert plt.fignum_exists(fig.number)
    assert matplotlib.get_backend() == backend
    plt.close(fig)


def test_nonfinite_histogram_summary_and_zero_rows(tmp_path):
    table = pa.table({"x": [None, np.nan, np.inf, -1., 0., 2.]})
    path = tmp_path / "nonfinite.parquet"
    pq.write_table(table, path)
    values, summary = i.collect_hist_values([path], i.HistSpec("x", "log10"))
    assert values.tolist() == [np.log10(2.)]
    assert summary == {"total": 6, "nulls": 1, "nonfinite": 2, "transform_dropped": 2, "plotted": 1}
    pq.write_table(table.slice(0, 0), path)
    assert i.total_rows([path]) == 0
    assert i.compute_unique_counts([path], "x") == {}
    assert np.isnan(i.compute_null_rates([path], i.schema_column_info(table.schema), 0)[0]["missing_rate"])


def test_scalar_projection_does_not_load_tensor_values(analysis_inputs, monkeypatch):
    original = i.iter_expression_batches
    seen = []
    def projected(parquet, columns, **kwargs):
        seen.extend(columns)
        assert "properties.samples" not in columns and "properties" not in columns
        yield from original(parquet, columns, **kwargs)
    monkeypatch.setattr(i, "iter_expression_batches", projected)
    i.compute_unique_counts(analysis_inputs, "properties.score")
    assert seen == ["properties.score", "properties.score"]
    with pytest.raises(ValueError, match="nested tensor"):
        i.collect_hist_values(analysis_inputs, i.HistSpec("properties.samples"))
    with pytest.raises(ValueError, match="unknown"):
        i.collect_hist_values(analysis_inputs, i.HistSpec("properties_score"))


def catalog_digest(root):
    deadline = time.monotonic() + 120
    pending = [(root, 0)]
    result = {}
    while pending:
        directory, depth = pending.pop()
        assert depth <= 7 and time.monotonic() < deadline
        for path in directory.iterdir():
            assert not path.is_symlink()
            if path.is_dir():
                pending.append((path, depth + 1))
            else:
                result[str(path.relative_to(root))] = hashlib.sha256(path.read_bytes()).hexdigest()
    return result


def test_native_collection_metadata_counts_and_read_only_reports(inspection_catalog, monkeypatch):
    before = catalog_digest(inspection_catalog)
    context = i.load_inspection_context(inspection_catalog)
    assert context.layout.catalog_dir == inspection_catalog / "probe"
    assert context.n_rows == 12
    counts = i.catalog_row_counts(context.layout)
    assert counts["primary"] == 12
    assert counts["margins"] and sum(counts["margins"].values()) > 0
    metadata_only = Mock(side_effect=AssertionError("payload read during metadata summary"))
    with monkeypatch.context() as scoped:
        scoped.setattr(i, "_iter_batches", metadata_only)
        assert i.catalog_row_counts(context.layout) == counts
        assert i.collect_schema_summary(context.columns)
    assert i.compute_null_rates(context.layout.parquet_files, context.columns, 12)
    assert sum(i.compute_unique_counts(context.layout.parquet_files, "ordinal").values()) == 12
    assert i.discover_hats_catalog(context.layout.catalog_dir).catalog_dir == context.layout.catalog_dir
    with pytest.raises(FileNotFoundError, match="explicit"):
        i.discover_hats_catalog(inspection_catalog.parent)
    assert catalog_digest(inspection_catalog) == before


def test_native_coverage_and_coordinate_fallback(inspection_catalog):
    before = catalog_digest(inspection_catalog)
    layout = i.discover_hats_catalog(inspection_catalog)
    moc, source = i.build_coverage_moc(layout)
    assert "HATS skymap" in source and moc.sky_fraction > 0
    fallback, source = i.build_coverage_moc(replace(layout, skymap=None), fallback_order=9)
    assert "fallback" in source and fallback.max_order <= 9
    coords = pa.concat_tables([pq.ParquetFile(path).read(columns=["ra", "dec"]) for path in layout.parquet_files])
    assert fallback.contains_lonlat(np.asarray(coords["ra"]) * u.deg, np.asarray(coords["dec"]) * u.deg).all()
    backend = matplotlib.get_backend()
    fig, ax = i.plot_coverage_moc(moc)
    assert i.plot_coverage_moc(fallback, fig=fig, ax=ax) == (fig, ax)
    fig.canvas.draw()
    assert matplotlib.get_backend() == backend and plt.fignum_exists(fig.number)
    plt.close(fig)
    assert catalog_digest(inspection_catalog) == before
