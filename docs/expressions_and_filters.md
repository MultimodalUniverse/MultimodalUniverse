# Define column expressions and row filters

Use `mmu.expressions_and_filters` to describe calculations and row selections for your analysis. You can pass these definitions to the [HATS inspection functions](hats_inspection.md#use-filters-and-calculated-columns), or evaluate them on Arrow batches yourself.

## Expressions and filters at a glance

- An **expression** calculates a value for each row. For example, `measurement / uncertainty` calculates a signal-to-noise ratio.
- A **filter** specifies which rows to include. For example, `measurement > 5` selects rows above a threshold.

Calculated columns are temporary. Defining a calculation or filter does not write columns or remove rows from the stored dataset. The configuration helpers reject `persist: true`.

## Define a calculated column

Give the column a name and an expression:

```python
from mmu.expressions_and_filters import normalize_derived_columns

derived = normalize_derived_columns({
    "signal_to_noise": {
        "expression": "measurement / uncertainty",
        "description": "Measurement divided by its uncertainty",
    },
})
```

This prepares a definition; values are calculated when an analysis needs them. `description` is optional. A calculation can use another calculated column, and the evaluator works out the required order. Circular dependencies, such as two columns depending on each other, are rejected.

## Define a filter

A filter contains one or more conditions, also called cuts. Every cut must pass for a row to be selected:

```python
from mmu.expressions_and_filters import normalize_filters

filters = normalize_filters({
    "selected": [
        {"column": "measurement", "operator": ">", "value": 5.0},
        {"column": "properties.score", "operator": ">", "value": 0.5},
    ],
})
```

The result contains a named filter at `filters["selected"]`. `normalize_filters` also adds an `all` filter with no cuts unless you supplied one yourself. A filter with no cuts selects every row.

Definitions are ordinary Python dictionaries and lists, so a dataset script can also load them from its own YAML file. A filter may instead be a dictionary with `expression` containing the cut list and an optional `description`.

## Use a calculated column in a filter

Reference the calculated column by its name. With `derived` from the calculation example, this filter selects rows with signal-to-noise at least 5 and score above 0.5:

```python
from mmu.expressions_and_filters import normalize_filters

filters = normalize_filters({
    "selected": [
        {"column": "signal_to_noise", "operator": ">=", "value": 5.0},
        {"column": "properties.score", "operator": ">", "value": 0.5},
    ],
})
```

## Use expressions and filters in an analysis

Pass the definitions to an analysis that supports them. For example, count the labels among the selected rows:

```python
from mmu.hats_inspection import compute_unique_counts, load_inspection_context

context = load_inspection_context("/data/example_run/example")
counts = compute_unique_counts(
    context.layout.parquet_files,
    "label",
    filter_spec=filters["selected"],
    derived_columns=derived,
)
```

This example uses `derived` and `filters` from the preceding sections. Replace the catalog path and example field names with your own. The inspection functions read the needed stored columns and calculate temporary values for you. See [which analyses accept these inputs](hats_inspection.md#use-filters-and-calculated-columns).

## Supported operations

### Calculations

| Operation | Supported syntax |
| --- | --- |
| Arithmetic | `+`, `-`, `*`, `/`, `**`, unary `+` and `-` |
| Comparisons | `==`, `!=`, `>`, `<`, `>=`, `<=`, including chained comparisons |
| Boolean combinations | `and`, `or`, `not` |
| One-argument functions | `abs`, `log`, `ln`, `log10`, `log1p`, `sqrt` |
| Two-argument functions | `minimum`, `maximum` |

Numeric and boolean constants are allowed. Every expression must reference at least one source column. Use only the listed syntax and functions; arbitrary Python calls, indexing, comprehensions, and keyword arguments are unsupported.

### Filter conditions

| Operator | Meaning |
| --- | --- |
| `=`, `!=` | Equal to or different from a value |
| `>`, `<`, `>=`, `<=` | Compare against a threshold |
| `IS NULL`, `IS NOT NULL` | Test whether the stored value is missing |
| `IN` | Match any value in a supplied list |

Use `==` inside a calculation and `=` in a filter condition. `IN` requires a list. String columns can be selected with string filter values, such as `{"column": "label", "operator": "IN", "value": ["a", "b"]}`. String literals are not supported inside calculation expressions, and comparisons do not convert between strings and numbers.

### Column names

Use the stored names, including dots for fields inside a struct: `properties.score` refers to the `score` field within `properties`. `properties_score` refers to a different stored name; it is not an alias.

Expression field names must be valid Python identifiers, separated by dots for nested fields. A dot refers to a stored field, not a Python object attribute. Numeric, boolean, and string scalar fields (single values rather than arrays) are supported; list and array-valued fields are not expression inputs.

Calculated names must not collide with stored field paths or filter names. `validate_expression_schema` checks these collisions, unknown or ambiguous paths, unsupported types, and calculation dependencies before evaluating data.

## Handle missing values and numeric precision

An Arrow null is a missing value, usually read as `None`. A floating NaN or infinity can be stored without being null. The distinction matters:

- Arithmetic and ordinary comparisons treat nulls, NaNs, and infinities as missing. Invalid results, such as division by zero or a square root of a negative number, also become missing calculated values.
- A missing comparison does not pass a filter. `IS NULL` tests Arrow nulls only, so it does not select a stored NaN. `IS NOT NULL` includes non-null NaNs and infinities.
- Nulls, NaNs, and infinities in an `IN` list do not select missing values. Use `IS NULL` to select Arrow nulls.
- Boolean operations keep results that are already determined: `False and null` is false, and `True or null` is true.
- When a parent struct is null, its nested fields are also missing, even if their underlying storage contains values.

Integer comparisons remain exact, including above `2**53`. Arithmetic and numeric functions use float64 and reject integer conversions that would lose precision. Calculated numeric columns are float64; calculated boolean columns are boolean.

## Advanced: process data in batches

The inspection functions handle batch processing automatically. Use these lower-level functions when writing your own analysis.

### Evaluate an Arrow batch

Using `derived` and `filters` from the combined example above:

```python
import pyarrow as pa
from mmu.expressions_and_filters import (
    append_derived_columns,
    batch_filter_mask,
    validate_expression_schema,
)

batch = pa.RecordBatch.from_pylist([
    {"measurement": 12.0, "uncertainty": 2.0, "properties": {"score": 0.9}},
    {"measurement": 3.0, "uncertainty": 0.0, "properties": {"score": 0.8}},
])
validate_expression_schema(batch.schema, derived, filters)
calculated = append_derived_columns(batch, list(derived), derived)
keep = batch_filter_mask(calculated, filters["selected"])
selected_batch = calculated.filter(pa.array(keep))
```

The calculated ratios are `6.0` and null; only the first row is selected. `batch` is unchanged. Existing field and table metadata are preserved in the returned batch. New fields carry a scalar annotation and any description supplied in their definition.

### Read only the Parquet columns you need

Include both the output columns and every column referenced by the filter. The helpers resolve calculated-column dependencies to the stored columns that must be read:

```python
import pyarrow.parquet as pq
from mmu.expressions_and_filters import (
    append_derived_columns,
    batch_filter_mask,
    filter_columns,
    iter_expression_batches,
    physical_scan_columns,
    requested_derived_columns,
    validate_expression_schema,
)

selected_filter = filters["selected"]
requested = ["signal_to_noise", *filter_columns(selected_filter)]
physical = physical_scan_columns(requested, derived)
temporary = requested_derived_columns(requested, derived)
parquet = pq.ParquetFile("/data/prepared/part-00000.parquet")
validate_expression_schema(parquet.schema_arrow, derived, filters)
for batch in iter_expression_batches(parquet, physical, batch_size=65_536):
    calculated = append_derived_columns(batch, temporary, derived)
    keep = batch_filter_mask(calculated, selected_filter)
```

Returned columns keep their full stored path names, field metadata, and missingness from parent structs. Reading only the needed columns avoids loading unrelated arrays. Memory use still depends on the batch size and selected columns.
