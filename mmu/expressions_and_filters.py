"""Evaluate scalar column expressions and filters on Arrow batches without changing catalogs."""

from __future__ import annotations

import ast
import warnings
from dataclasses import dataclass
from typing import Any, Mapping, Sequence

import numpy as np
import pyarrow as pa


VALID_FILTER_OPERATORS = {
    "=",
    "!=",
    ">",
    "<",
    ">=",
    "<=",
    "IS NULL",
    "IS NOT NULL",
    "IN",
}


DERIVED_EXPRESSION_FUNCTIONS = {
    "abs": np.abs,
    "log": np.log,
    "ln": np.log,
    "log10": np.log10,
    "log1p": np.log1p,
    "maximum": np.maximum,
    "minimum": np.minimum,
    "sqrt": np.sqrt,
}


@dataclass(frozen=True)
class DerivedColumnSpec:
    """Parsed temporary scalar calculation with its stored-field or temporary dependencies."""

    name: str
    expression: str
    normalized_expression: str
    tree: ast.Expression
    source_columns: tuple[str, ...]
    description: str = ""
    persist: bool = False


@dataclass(frozen=True)
class FilterSpec:
    """Named conjunction of normalized scalar cuts; no cuts means every row passes."""

    name: str
    cuts: tuple[dict[str, Any], ...]
    description: str = ""
    persist: bool = False


@dataclass(frozen=True)
class EvaluatedExpression:
    """Batch values, their missingness mask, and the evaluator's scalar type category."""

    values: np.ndarray
    missing: np.ndarray
    kind: str


def as_dict(value: Any, *, name: str) -> dict:
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be a mapping, got {type(value).__name__}.")
    return value


def as_list(value: Any, *, name: str) -> list:
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValueError(f"{name} must be a list, got {type(value).__name__}.")
    return value


def _expression_field_path(node: ast.AST) -> str:
    """Interpret names and dotted names as Arrow field paths, never Python object attributes."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return f"{_expression_field_path(node.value)}.{node.attr}"
    raise ValueError("Field references must be names or dotted Arrow field paths.")


def _validate_derived_node(
    node: ast.AST,
    *,
    expression_name: str,
    source_columns: set[str],
) -> None:
    if isinstance(node, ast.Expression):
        _validate_derived_node(node.body, expression_name=expression_name, source_columns=source_columns)
        return
    if isinstance(node, ast.BinOp):
        if not isinstance(node.op, (ast.Add, ast.Sub, ast.Mult, ast.Div, ast.Pow)):
            raise ValueError(f"Unsupported operator in derived column {expression_name!r}.")
        _validate_derived_node(node.left, expression_name=expression_name, source_columns=source_columns)
        _validate_derived_node(node.right, expression_name=expression_name, source_columns=source_columns)
        return
    if isinstance(node, ast.UnaryOp):
        if not isinstance(node.op, (ast.UAdd, ast.USub, ast.Not)):
            raise ValueError(f"Unsupported unary operator in derived column {expression_name!r}.")
        _validate_derived_node(node.operand, expression_name=expression_name, source_columns=source_columns)
        return
    if isinstance(node, ast.BoolOp):
        if not isinstance(node.op, (ast.And, ast.Or)):
            raise ValueError(f"Unsupported boolean operator in derived column {expression_name!r}.")
        for value in node.values:
            _validate_derived_node(value, expression_name=expression_name, source_columns=source_columns)
        return
    if isinstance(node, ast.Compare):
        _validate_derived_node(node.left, expression_name=expression_name, source_columns=source_columns)
        for op in node.ops:
            if not isinstance(op, (ast.Eq, ast.NotEq, ast.Gt, ast.GtE, ast.Lt, ast.LtE)):
                raise ValueError(f"Unsupported comparison operator in derived column {expression_name!r}.")
        for comparator in node.comparators:
            _validate_derived_node(comparator, expression_name=expression_name, source_columns=source_columns)
        return
    if isinstance(node, ast.Call):
        if not isinstance(node.func, ast.Name) or node.func.id not in DERIVED_EXPRESSION_FUNCTIONS:
            raise ValueError(f"Unsupported function in derived column {expression_name!r}. Expected one of {sorted(DERIVED_EXPRESSION_FUNCTIONS)}.")
        if node.keywords:
            raise ValueError(f"Keyword arguments are not supported in derived column {expression_name!r}.")
        arity = 2 if node.func.id in {"minimum", "maximum"} else 1
        if len(node.args) != arity:
            raise ValueError(f"{node.func.id}() requires exactly {arity} argument(s) in derived column {expression_name!r}.")
        for arg in node.args:
            _validate_derived_node(arg, expression_name=expression_name, source_columns=source_columns)
        return
    if isinstance(node, ast.Attribute):
        source_columns.add(_expression_field_path(node))
        return
    if isinstance(node, ast.Name):
        if node.id in DERIVED_EXPRESSION_FUNCTIONS:
            raise ValueError(f"Function {node.id!r} must be called in derived column {expression_name!r}.")
        if node.id in {"True", "False"}:
            return
        source_columns.add(node.id)
        return
    if isinstance(node, ast.Constant):
        if isinstance(node.value, bool) or isinstance(node.value, (int, float)):
            return
        raise ValueError(f"Only numeric and boolean constants are supported in derived column {expression_name!r}.")
    raise ValueError(
        f"Unsupported syntax {type(node).__name__} in derived column {expression_name!r}."
    )


def parse_derived_expression(
    name: str,
    expression: str,
    *,
    description: str = "",
    persist: bool = False,
) -> DerivedColumnSpec:
    """Parse and validate the restricted expression syntax without evaluating data or Python attributes."""
    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError as exc:
        raise ValueError(f"Invalid expression for derived column {name!r}: {expression!r}.") from exc
    source_columns: set[str] = set()
    _validate_derived_node(tree, expression_name=name, source_columns=source_columns)
    if not source_columns:
        raise ValueError(f"Derived column {name!r} must reference at least one source column.")
    return DerivedColumnSpec(
        name=name,
        expression=expression,
        normalized_expression=ast.unparse(tree),
        tree=tree,
        source_columns=tuple(sorted(source_columns)),
        description=description,
        persist=bool(persist),
    )


def strict_bool(value: Any, *, name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a boolean, not {value!r}.")
    return value


def normalize_expression_options(spec: dict, *, name: str) -> tuple[str, bool]:
    unknown = set(spec) - {"expression", "description", "persist"}
    if unknown:
        raise ValueError(f"Unknown keys in {name}: {sorted(unknown)}")
    description = spec.get("description", "")
    if not isinstance(description, str):
        raise ValueError(f"{name}.description must be a string.")
    persist = strict_bool(spec.get("persist", False), name=f"{name}.persist")
    if persist:
        raise ValueError(f"{name}.persist: true is not supported; evaluation does not write catalog columns.")
    return description, persist


def normalize_derived_columns(raw_derived: dict | None) -> dict[str, DerivedColumnSpec]:
    """Validate plain configuration dictionaries for temporary expressions, rejecting persisted output requests."""
    if raw_derived is None:
        return {}
    raw_derived = as_dict(raw_derived, name="derived_columns")
    derived: dict[str, DerivedColumnSpec] = {}
    for name, raw_spec in raw_derived.items():
        if not isinstance(name, str) or not name:
            raise ValueError(f"Derived column names must be non-empty strings, got {name!r}.")
        spec = as_dict(raw_spec, name=f"derived_columns.{name}")
        expression = spec.get("expression")
        if not isinstance(expression, str) or not expression.strip():
            raise ValueError(f"derived_columns.{name}.expression must be a non-empty string.")
        description, persist = normalize_expression_options(spec, name=f"derived_columns.{name}")
        derived[name] = parse_derived_expression(
            name,
            expression.strip(),
            description=description,
            persist=persist,
        )
    return derived


def derived_column_dependencies(
    derived_columns: Mapping[str, DerivedColumnSpec] | None = None,
) -> dict[str, tuple[str, ...]]:
    derived_columns = derived_columns or {}
    names = set(derived_columns)
    return {
        name: tuple(source for source in spec.source_columns if source in names)
        for name, spec in derived_columns.items()
    }


def _find_cycle(
    dependencies: Mapping[str, Sequence[str]],
) -> list[str] | None:
    visiting: set[str] = set()
    visited: set[str] = set()
    stack: list[str] = []

    def visit(name: str) -> list[str] | None:
        if name in visiting:
            start = stack.index(name)
            return [*stack[start:], name]
        if name in visited:
            return None
        visiting.add(name)
        stack.append(name)
        for dependency in dependencies.get(name, ()):
            cycle = visit(dependency)
            if cycle is not None:
                return cycle
        stack.pop()
        visiting.remove(name)
        visited.add(name)
        return None

    for name in dependencies:
        cycle = visit(name)
        if cycle is not None:
            return cycle
    return None


def sorted_derived_column_names(
    derived_columns: Mapping[str, DerivedColumnSpec] | None = None,
    requested_names: Sequence[str] | None = None,
) -> list[str]:
    """Return derived column names in dependency-safe evaluation order."""
    derived_columns = derived_columns or {}
    if requested_names is None:
        requested = list(derived_columns)
    else:
        requested = list(dict.fromkeys(requested_names))
    missing = [name for name in requested if name not in derived_columns]
    if missing:
        raise ValueError(f"Unknown derived column(s): {missing}")

    dependencies = derived_column_dependencies(derived_columns)
    cycle = _find_cycle(dependencies)
    if cycle is not None:
        raise ValueError(f"Derived column dependency cycle detected: {' -> '.join(cycle)}")

    needed: set[str] = set()

    def collect(name: str) -> None:
        if name in needed:
            return
        needed.add(name)
        for dependency in dependencies[name]:
            collect(dependency)

    for name in requested:
        collect(name)

    out: list[str] = []
    emitted: set[str] = set()

    def emit(name: str) -> None:
        if name in emitted or name not in needed:
            return
        for dependency in dependencies[name]:
            emit(dependency)
        emitted.add(name)
        out.append(name)

    for name in derived_columns:
        emit(name)
    return out


def resolve_filter_column(cut: dict) -> str:
    if "table" in cut:
        raise ValueError(
            "Filters must reference actual stored fields with 'column'; source-table resolution belongs to dataset preparation."
        )
    if "column" not in cut:
        raise ValueError(f"Filter cut is missing column: {cut!r}")
    column = cut["column"]
    if not isinstance(column, str) or not column.strip():
        raise ValueError("Filter column must be a nonempty string.")
    return column


def normalize_filter_cut(raw_cut: dict) -> dict[str, Any]:
    cut = as_dict(raw_cut, name="filter cut")
    column = resolve_filter_column(cut)
    unknown = set(cut) - {"column", "operator", "value"}
    if unknown:
        raise ValueError(f"Unknown filter cut keys: {sorted(unknown)}")
    op = str(cut.get("operator", "")).strip().upper()
    if not op:
        raise ValueError(f"Filter cut for {column!r} is missing operator.")
    if op not in VALID_FILTER_OPERATORS:
        raise ValueError(
            f"Unsupported filter operator {op!r} for {column!r}. "
            f"Expected one of {sorted(VALID_FILTER_OPERATORS)}."
        )
    if op not in {"IS NULL", "IS NOT NULL"} and "value" not in cut:
        raise ValueError(f"Filter cut {column!r} {op} is missing value.")
    if op == "IN" and not isinstance(cut.get("value"), list):
        raise ValueError(f"Filter cut {column!r} IN requires a list value.")
    out: dict[str, Any] = {"column": column, "operator": op}
    if "value" in cut:
        out["value"] = cut["value"]
    return out


def normalize_filters(raw_filters: dict | None) -> dict[str, FilterSpec]:
    """Validate scalar cut configurations and add an unrestricted all filter when absent."""
    if raw_filters is None:
        raw_filters = {"all": []}
    raw_filters = as_dict(raw_filters, name="filters")
    if "all" not in raw_filters:
        raw_filters = {"all": [], **raw_filters}
    filters: dict[str, FilterSpec] = {}
    for name, raw_spec in raw_filters.items():
        if not isinstance(name, str) or not name:
            raise ValueError(f"Filter names must be non-empty strings, got {name!r}.")
        if isinstance(raw_spec, dict):
            spec = raw_spec
            description, persist = normalize_expression_options(
                spec, name=f"filters.{name}",
            )
            if "expression" not in spec or spec["expression"] is None:
                raise ValueError(f"filters.{name}.expression must be an explicit list.")
            cut_list = as_list(spec["expression"], name=f"filters.{name}.expression")
        else:
            if raw_spec is None:
                raise ValueError(f"filters.{name} must be an explicit list or mapping.")
            cut_list = as_list(raw_spec, name=f"filters.{name}")
            description = ""
            persist = False
        filters[name] = FilterSpec(
            name=name,
            cuts=tuple(normalize_filter_cut(cut) for cut in cut_list),
            description=description,
            persist=persist,
        )
    return filters


def physical_scan_columns(
    column_names: Sequence[str],
    derived_columns: Mapping[str, DerivedColumnSpec] | None = None,
) -> list[str]:
    """Resolve the deduplicated stored fields needed by requested fields and temporary calculations."""
    derived_columns = derived_columns or {}
    scan_columns: list[str] = []
    for column in column_names:
        if column in derived_columns:
            for source in sorted_derived_column_names(derived_columns, [column]):
                for source_column in derived_columns[source].source_columns:
                    if source_column not in derived_columns:
                        scan_columns.append(source_column)
        else:
            scan_columns.append(column)
    return list(dict.fromkeys(scan_columns))


def requested_derived_columns(
    column_names: Sequence[str],
    derived_columns: Mapping[str, DerivedColumnSpec] | None = None,
) -> list[str]:
    """Return requested temporary calculations and their dependencies in evaluation order."""
    derived_columns = derived_columns or {}
    requested = [column for column in dict.fromkeys(column_names) if column in derived_columns]
    return sorted_derived_column_names(derived_columns, requested)


def filter_columns(filter_spec: FilterSpec | None) -> list[str]:
    if filter_spec is None:
        return []
    return [str(cut["column"]) for cut in filter_spec.cuts]


def _is_missing_value(value: Any) -> bool:
    return value is None or isinstance(value, (float, np.floating)) and not np.isfinite(value)


def schema_fields(schema: pa.Schema) -> dict[str, pa.Field]:
    """Index stored struct paths and metadata, propagating nullable parents to child references."""
    fields = {}

    def visit(field, prefix="", parent_nullable=False):
        name = f"{prefix}.{field.name}" if prefix else field.name
        if name in fields:
            raise ValueError(f"Ambiguous stored field path {name!r}.")
        nullable = parent_nullable or field.nullable
        fields[name] = field.with_name(name).with_nullable(nullable)
        if pa.types.is_struct(field.type):
            for child in field.type:
                visit(child, name, nullable)

    for field in schema:
        visit(field)
    return fields


def expression_array(batch: Any, name: str):
    """Read an actual field path, preserving nulls on every parent struct."""
    if name in batch.schema.names:
        return batch.column(batch.schema.get_field_index(name))
    parts = name.split(".")
    if parts[0] not in batch.schema.names:
        raise ValueError(f"Expression column {name!r} was not read in batch.")
    array = batch.column(batch.schema.get_field_index(parts[0]))
    for part in parts[1:]:
        if not pa.types.is_struct(array.type):
            raise ValueError(f"Expression field {name!r} does not resolve through structs.")
        index = array.type.get_field_index(part)
        if index < 0:
            raise ValueError(f"Expression column {name!r} was not read in batch.")
        array = array.flatten()[index]
    return array


def iter_expression_batches(parquet, column_names, *, batch_size):
    """Project stored paths without reading unrelated products; returned columns retain their full path names."""
    fields = schema_fields(parquet.schema_arrow)
    column_names = list(dict.fromkeys(column_names))
    missing = set(column_names) - fields.keys()
    if missing:
        raise ValueError(f"Unknown physical expression columns: {sorted(missing)}")
    for batch in parquet.iter_batches(columns=column_names, batch_size=batch_size):
        yield pa.RecordBatch.from_arrays([expression_array(batch, name) for name in column_names], schema=pa.schema([fields[name] for name in column_names], metadata=parquet.schema_arrow.metadata))


def _array_to_expression_value(arr: Any) -> EvaluatedExpression:
    missing = np.asarray(arr.is_null().to_numpy(zero_copy_only=False), dtype=bool)
    if pa.types.is_boolean(arr.type):
        return EvaluatedExpression(np.asarray(arr.fill_null(False).to_numpy(zero_copy_only=False), dtype=bool), missing, "bool")
    if pa.types.is_integer(arr.type):
        # Python integers also compare exactly against floats and unsigned integers.
        values = np.asarray(arr.fill_null(0).to_pylist(), dtype=object)
        return EvaluatedExpression(values, missing, "integer")
    if pa.types.is_floating(arr.type):
        values = np.asarray(arr.to_numpy(zero_copy_only=False), dtype=float)
        return EvaluatedExpression(values, missing | ~np.isfinite(values), "number")
    if pa.types.is_string(arr.type) or pa.types.is_large_string(arr.type):
        return EvaluatedExpression(np.asarray(arr.fill_null("").to_pylist(), dtype=object), missing, "object")
    raise ValueError(f"Expressions require scalar numeric, boolean or string columns, got {arr.type}.")


def _constant_expression_value(value: Any, n_rows: int) -> EvaluatedExpression:
    missing = np.zeros(n_rows, dtype=bool)
    if isinstance(value, bool):
        return EvaluatedExpression(np.full(n_rows, value, dtype=bool), missing, "bool")
    if isinstance(value, int):
        return EvaluatedExpression(np.full(n_rows, value, dtype=object), missing, "integer")
    if isinstance(value, float):
        return EvaluatedExpression(np.full(n_rows, value), missing | (not np.isfinite(value)), "number")
    raise ValueError(f"Unsupported constant {value!r}.")


def _as_numeric(value: EvaluatedExpression, *, context: str) -> EvaluatedExpression:
    if value.kind == "number":
        return value
    if value.kind in {"integer", "bool"}:
        values = value.values.astype(float)
        if value.kind == "integer":
            unsafe = any(not miss and (not np.isfinite(f) or int(f) != x)
                         for x, f, miss in zip(value.values, values, value.missing))
            if unsafe:
                raise ValueError(f"{context} would lose integer precision in float64.")
        return EvaluatedExpression(values, value.missing.copy(), "number")
    raise ValueError(f"{context} requires numeric inputs.")


def _as_bool(value: EvaluatedExpression, *, context: str) -> EvaluatedExpression:
    if value.kind == "bool":
        return value
    raise ValueError(f"{context} requires boolean inputs.")


def _boolean_combine(left: EvaluatedExpression, right: EvaluatedExpression, *, conjunction: bool) -> EvaluatedExpression:
    left = _as_bool(left, context="boolean expression")
    right = _as_bool(right, context="boolean expression")
    if conjunction:
        known = (~left.missing & ~left.values) | (~right.missing & ~right.values)
        values = left.values & right.values
    else:
        known = (~left.missing & left.values) | (~right.missing & right.values)
        values = left.values | right.values
    missing = (left.missing | right.missing) & ~known
    values = np.where(known, not conjunction, values)
    return EvaluatedExpression(values, missing, "bool")


def _compare_values(left: np.ndarray, right: np.ndarray, op: ast.cmpop) -> np.ndarray:
    if isinstance(op, ast.Eq):
        return left == right
    if isinstance(op, ast.NotEq):
        return left != right
    if isinstance(op, ast.Gt):
        return left > right
    if isinstance(op, ast.GtE):
        return left >= right
    if isinstance(op, ast.Lt):
        return left < right
    if isinstance(op, ast.LtE):
        return left <= right
    raise ValueError(f"Unsupported comparison operator {type(op).__name__}.")


def _compare_present_values(left: EvaluatedExpression, right: EvaluatedExpression, op: ast.cmpop, *, context: str) -> EvaluatedExpression:
    if (left.kind == "object") != (right.kind == "object"):
        raise ValueError(f"{context}: Comparison uses incompatible column/value types.")
    missing = left.missing | right.missing
    present = ~missing
    # Missing results keep their null mask; comparing their NaN placeholders would only produce misleading warnings.
    all_present = bool(present.all())
    left_values = left.values if all_present else left.values[present]
    right_values = right.values if all_present else right.values[present]
    try:
        with warnings.catch_warnings(record=True) as caught:
            compared = _compare_values(left_values, right_values, op)
    except (TypeError, ValueError, FloatingPointError) as exc:
        raise ValueError(f"{context}: {exc}") from exc
    except RuntimeWarning as exc:
        # Respect callers that promote warnings to errors, while still identifying the responsible condition.
        raise RuntimeWarning(f"{context}: {exc}") from exc
    for warning in caught:
        warnings.warn(f"{context}: {warning.message}", warning.category, stacklevel=2)
    values = np.zeros(len(missing), dtype=bool)
    values[present] = compared
    return EvaluatedExpression(values, missing, "bool")


def _evaluate_node(batch: Any, node: ast.AST, *, context: str) -> EvaluatedExpression:
    n_rows = batch.num_rows
    if isinstance(node, ast.Expression):
        return _evaluate_node(batch, node.body, context=context)
    if isinstance(node, ast.Name):
        if node.id == "True":
            return _constant_expression_value(True, n_rows)
        if node.id == "False":
            return _constant_expression_value(False, n_rows)
        return _array_to_expression_value(expression_array(batch, node.id))
    if isinstance(node, ast.Attribute):
        return _array_to_expression_value(expression_array(batch, _expression_field_path(node)))
    if isinstance(node, ast.Constant):
        return _constant_expression_value(node.value, n_rows)
    if isinstance(node, ast.UnaryOp):
        operand = _evaluate_node(batch, node.operand, context=context)
        if isinstance(node.op, ast.Not):
            operand = _as_bool(operand, context="not")
            return EvaluatedExpression(~operand.values, operand.missing.copy(), "bool")
        if operand.kind == "integer":
            values = -operand.values if isinstance(node.op, ast.USub) else operand.values
            return EvaluatedExpression(values, operand.missing.copy(), "integer")
        operand = _as_numeric(operand, context="unary arithmetic")
        if isinstance(node.op, ast.UAdd):
            return EvaluatedExpression(+operand.values, operand.missing.copy(), "number")
        if isinstance(node.op, ast.USub):
            return EvaluatedExpression(-operand.values, operand.missing.copy(), "number")
    if isinstance(node, ast.BinOp):
        left = _as_numeric(_evaluate_node(batch, node.left, context=context), context="arithmetic")
        right = _as_numeric(_evaluate_node(batch, node.right, context=context), context="arithmetic")
        missing = left.missing | right.missing
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            if isinstance(node.op, ast.Add):
                values = left.values + right.values
            elif isinstance(node.op, ast.Sub):
                values = left.values - right.values
            elif isinstance(node.op, ast.Mult):
                values = left.values * right.values
            elif isinstance(node.op, ast.Div):
                values = left.values / right.values
            elif isinstance(node.op, ast.Pow):
                values = left.values ** right.values
            else:  # pragma: no cover - guarded by parser
                raise ValueError(f"Unsupported binary operator {type(node.op).__name__}.")
        values = np.asarray(values, dtype=float)
        missing |= ~np.isfinite(values)
        return EvaluatedExpression(values, missing, "number")
    if isinstance(node, ast.Call):
        func_name = node.func.id
        args = [_as_numeric(_evaluate_node(batch, arg, context=context), context=f"{func_name}()") for arg in node.args]
        missing = np.zeros(n_rows, dtype=bool)
        for arg in args:
            missing |= arg.missing
        with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
            values = DERIVED_EXPRESSION_FUNCTIONS[func_name](*[arg.values for arg in args])
        values = np.asarray(values, dtype=float)
        missing |= ~np.isfinite(values)
        return EvaluatedExpression(values, missing, "number")
    if isinstance(node, ast.Compare):
        left_node = node.left
        left = _evaluate_node(batch, left_node, context=context)
        result = _constant_expression_value(True, n_rows)
        for op, comparator in zip(node.ops, node.comparators):
            right = _evaluate_node(batch, comparator, context=context)
            condition = ast.unparse(ast.Compare(left=left_node, ops=[op], comparators=[comparator]))
            pair = _compare_present_values(left, right, op, context=f"{context}, condition {condition!r}")
            result = _boolean_combine(result, pair, conjunction=True)
            left = right
            left_node = comparator
        return result
    if isinstance(node, ast.BoolOp):
        result = _evaluate_node(batch, node.values[0], context=context)
        for value in node.values[1:]:
            result = _boolean_combine(result, _evaluate_node(batch, value, context=context), conjunction=isinstance(node.op, ast.And))
        return result
    raise ValueError(f"Unsupported expression node {type(node).__name__}.")


def evaluate_derived_column(batch: Any, spec: DerivedColumnSpec) -> EvaluatedExpression:
    """Evaluate one parsed expression, keeping missingness separate from placeholder values."""
    return _evaluate_node(batch, spec.tree, context=f"Derived column {spec.name!r}")


def append_derived_columns(
    batch: Any,
    derived_names: Sequence[str],
    derived_columns: Mapping[str, DerivedColumnSpec] | None = None,
):
    """Return a new batch with temporary scalar fields, preserving existing fields and metadata."""
    if not derived_names:
        return batch
    derived_columns = derived_columns or {}
    for name in sorted_derived_column_names(derived_columns, derived_names):
        if name in batch.schema.names:
            raise ValueError(f"Derived column {name!r} collides with an existing dataset column.")
        spec = derived_columns[name]
        try:
            result = evaluate_derived_column(batch, spec)
        except Exception as exc:
            raise ValueError(
                f"Failed to evaluate derived column {name!r} from expression {spec.expression!r}: {exc}"
            ) from exc
        if result.kind != "bool":
            result = _as_numeric(result, context=f"derived column {name!r}")
        arr_type = pa.bool_() if result.kind == "bool" else pa.float64()
        arrays = [batch.column(i) for i in range(batch.num_columns)]
        fields = [batch.schema.field(i) for i in range(batch.num_columns)]
        arrays.append(pa.array(result.values, mask=result.missing, type=arr_type))
        metadata = {b"_logical_kind": b"scalar"}
        if spec.description:
            metadata[b"description"] = spec.description.encode()
        fields.append(pa.field(name, arr_type, nullable=True, metadata=metadata))
        batch = pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields, metadata=batch.schema.metadata))
    return batch


def array_to_numeric(arr: Any) -> tuple[np.ndarray, np.ndarray]:
    value = _as_numeric(_array_to_expression_value(arr), context="numeric conversion")
    return value.values, value.missing


def batch_filter_mask(batch: Any, filter_spec: FilterSpec | None) -> np.ndarray:
    """Return the conjunction of all cuts, using Arrow validity for explicit null tests."""
    mask = np.ones(batch.num_rows, dtype=bool)
    if filter_spec is None:
        return mask
    operators = {"=": ast.Eq(), "!=": ast.NotEq(), ">": ast.Gt(), "<": ast.Lt(), ">=": ast.GtE(), "<=": ast.LtE()}
    for cut in filter_spec.cuts:
        arr = expression_array(batch, cut["column"])
        nulls = np.asarray(arr.is_null().to_numpy(zero_copy_only=False), dtype=bool)
        op = cut["operator"]
        if op == "IS NULL":
            current = nulls
        elif op == "IS NOT NULL":
            current = ~nulls
        else:
            source = _array_to_expression_value(arr)
            condition = f"{cut['column']} {op} {cut['value']!r}"
            values = cut["value"] if op == "IN" else [cut["value"]]
            current = np.zeros(batch.num_rows, dtype=bool)
            for target in values:
                if _is_missing_value(target):
                    continue
                if isinstance(target, str):
                    rhs = EvaluatedExpression(np.full(batch.num_rows, target, dtype=object), np.zeros(batch.num_rows, dtype=bool), "object")
                else:
                    rhs = _constant_expression_value(target, batch.num_rows)
                comparison = _compare_present_values(source, rhs, ast.Eq() if op == "IN" else operators[op], context=f"Filter {filter_spec.name!r}, condition {condition!r}")
                current |= comparison.values & ~comparison.missing
        mask &= current
    return mask


def validate_expression_schema(schema: Any, derived_columns: Mapping[str, DerivedColumnSpec], filters: Mapping[str, FilterSpec] | None = None):
    """Type-check expressions on an empty batch, independent of the data values."""
    fields = schema_fields(schema)
    collisions = set(derived_columns) & fields.keys()
    filters = filters or {}
    collisions |= set(derived_columns) & filters.keys()
    if collisions:
        raise ValueError(f"Column name collides or is ambiguous: {sorted(collisions)}")
    physical = physical_scan_columns(
        [*derived_columns, *(name for spec in filters.values() for name in filter_columns(spec))],
        derived_columns,
    )
    for name in physical:
        if name not in fields:
            raise ValueError(f"Expression references unknown source column {name!r}.")
        dtype = fields[name].type
        if not (pa.types.is_integer(dtype) or pa.types.is_floating(dtype)
                or pa.types.is_boolean(dtype) or pa.types.is_string(dtype) or pa.types.is_large_string(dtype)):
            raise ValueError(f"Expression references nested tensor or unsupported scalar column {name!r}: {dtype}.")
    batch = pa.RecordBatch.from_arrays([pa.array([], type=f.type) for f in schema], schema=schema)
    batch = append_derived_columns(batch, list(derived_columns), derived_columns)
    for spec in filters.values():
        batch_filter_mask(batch, spec)
    return batch.schema
