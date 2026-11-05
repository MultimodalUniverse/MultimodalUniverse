# Inspect a HATS dataset

Use `mmu.hats_inspection` to examine a completed HATS catalog from a script or notebook. Choose an analysis below; filters and calculated columns are optional inputs to some analyses.

## Supported analyses

| Analysis | What it tells you |
| --- | --- |
| [Column information](#inspect-columns-and-metadata) | Stored field names, types, units, descriptions, and shape annotations |
| [Row counts](#count-rows) | Primary and margin totals, or how many rows meet selection criteria |
| [Missing-value rates](#measure-missing-value-rates) | How often scalar values are missing |
| [Value counts](#count-occurrences-of-each-value) | How often each distinct value occurs |
| [Histograms](#plot-a-histogram) | The distribution of a numeric column |
| [Sky coverage](#show-sky-coverage) | Which sky cells contain catalog objects |

## Open a catalog

Install the HATS dependencies with `python -m pip install '.[hats]'`, then open your catalog:

```python
from mmu.hats_inspection import load_inspection_context

context = load_inspection_context("/data/example_run/example")
```

Pass the collection directory or its inner catalog directory, rather than a parent containing several catalogs. Paths must be local. A collection includes its primary catalog and margin references; opening an inner catalog describes that catalog alone.

`context` holds the catalog paths, column information, schema, and primary row total. Reuse it in the examples below. The examples assume fields named `measurement`, `uncertainty`, `properties.score`, and `label`; substitute the fields in your dataset.

For plotting on a machine without a display, set `MPLBACKEND=Agg` before starting Python. Plot examples save PNG files in the current working directory: choose a report directory outside the catalog. You can use `plt.show()` instead when working interactively, and close figures when finished.

## Inspect columns and metadata

```python
from mmu.hats_inspection import collect_schema_summary

schema_rows = collect_schema_summary(context.columns)
```

The result is a list of dictionaries describing stored names, types, units, descriptions, shape annotations, and other field metadata. This summary reads metadata rather than loading image, spectrum, or other array values.

Nested names use their stored paths, such as `properties.score`. Structs and array-valued fields appear with their types and annotations. Text metadata is decoded for display; raw metadata remains available through `context.schema` if it is not UTF-8 text.

## Count rows

### All rows and margins

```python
from mmu.hats_inspection import catalog_row_counts

row_counts = catalog_row_counts(context.layout)
```

The result has the form `{"primary": count, "margins": {catalog_path: count}}`. Margin rows duplicate objects near partition boundaries, so their totals are reported separately from the primary sample. Counts come from file metadata.

### Rows meeting criteria

To count a selected sample, define the criteria and request their counts:

```python
from mmu.expressions_and_filters import normalize_filters
from mmu.hats_inspection import compute_filter_counts

filters = normalize_filters({
    "selected": [
        {"column": "measurement", "operator": ">", "value": 5.0},
        {"column": "properties.score", "operator": ">", "value": 0.5},
    ],
})
summaries = compute_filter_counts(
    context.layout.parquet_files, filters, context.n_rows,
)
```

Each summary contains the filter definition (`spec`), the total row count (`total`), the count passing all cuts (`kept`), and the count excluded by each cut (`cut_excluded`). Each cut is tested against the whole sample, not just rows surviving earlier cuts. A filter with no cuts keeps all rows; `normalize_filters` supplies an `all` filter by default.

The supplied filters are counted together in one read of the needed columns. See [Define a filter](expressions_and_filters.md#define-a-filter) for the definition format and [calculated inputs](#use-filters-and-calculated-columns) for selections based on calculated values.

## Measure missing-value rates

```python
from mmu.hats_inspection import compute_null_rates

null_rates = compute_null_rates(
    context.layout.parquet_files, context.columns, context.n_rows,
)
```

Each result contains the column name, missing count (`missing`), and fraction missing (`missing_rate`). Only scalar fields (single values rather than arrays) are measured; array-valued products are not decoded or flattened. A nested field is missing whenever its parent struct is null.

Missing means an Arrow null, usually read as `None`. Stored NaNs and scientific quality flags do not count as nulls. When the supplied row total is zero, the rate is NaN.

## Count occurrences of each value

```python
from mmu.hats_inspection import compute_unique_counts

counts = compute_unique_counts(context.layout.parquet_files, "label")
```

The returned `Counter` maps each distinct value to its occurrence count. Values keep their types: missing values use `None`, while strings such as `"None"`, `"<MISSING>"`, and `"NaN"` are counted as strings. Pass `include_missing=False` to omit Arrow nulls.

For numeric columns, repeated floating NaNs share one entry, separate from nulls. With NumPy imported as `np`, read that entry with `counts[np.nan]`; a new `float("nan")` is a different key. `include_missing=False` still includes non-null NaNs. Preserve these distinctions when exporting results to JSON or CSV.

Memory use grows with the number of distinct values. This function reads scalar columns only; it does not flatten product arrays. To restrict the rows counted, see [optional analysis inputs](#use-filters-and-calculated-columns).

## Plot a histogram

Start with a stored numeric column:

```python
import matplotlib.pyplot as plt
from mmu.hats_inspection import HistSpec, collect_hist_values, plot_histogram

spec = HistSpec("measurement")
values, exclusions = collect_hist_values(context.layout.parquet_files, spec)
fig, ax = plot_histogram(values, spec, bins=50)
fig.savefig("measurement_histogram.png")
plt.close(fig)
```

`values` contains the finite numbers used in the histogram. `exclusions` explains which rows contributed:

| Field | Meaning |
| --- | --- |
| `total` | Rows considered, after any filter |
| `nulls` | Rows with an Arrow null |
| `nonfinite` | Non-null NaNs or infinities |
| `transform_dropped` | Finite values outside the chosen transform's domain |
| `plotted` | Values returned for plotting |

To transform the values first, use a specification such as `HistSpec("measurement", transform="log10")`. Available transforms are `none`, `log10`, `ln`, `log1p`, and `asinh`. Log10 and ln require positive values; log1p requires values greater than -1.

Collection holds all selected, transformed values in memory, and joining batches can temporarily require another array. Reading in batches does not make histogram collection use a fixed amount of memory.

The plot helper returns `(fig, ax)`. Pass both `fig` and `ax` to reuse a figure; display, saving, and closing remain under your control. [Filters and calculated columns](#use-filters-and-calculated-columns) can supply the histogram's input sample and values.

## Show sky coverage

```python
import matplotlib.pyplot as plt
from mmu.hats_inspection import build_coverage_moc, plot_coverage_moc

moc, source = build_coverage_moc(context.layout, fallback_order=10)
fig, ax = plot_coverage_moc(moc)
fig.savefig("sky_coverage.png")
plt.close(fig)
```

A MOC describes covered sky cells at a chosen resolution. `build_coverage_moc` returns that coverage and a description of its source. It uses the catalog's `skymap.fits` when available. Otherwise it reads the configured RA/Dec columns, drops nonfinite coordinates, and builds coverage at `fallback_order`.

The skymap reader requires NESTED HEALPix ordering. The coordinate-based fallback collects all coordinates in memory.

Coverage shows occupied catalog cells; it does not estimate survey completeness or an instrument footprint. You can export the returned MOC separately. The plot helper returns a figure and WCS axes; pass both back to reuse compatible axes. Close figures when finished and keep saved reports outside the catalog.

## Use filters and calculated columns

These inputs let an analysis use a selected sample or a temporary calculation:

| Analysis | Function | Optional inputs |
| --- | --- | --- |
| Counts of selected rows | `compute_filter_counts` | A `filters` mapping and optional `derived_columns` |
| Value counts | `compute_unique_counts` | One `filter_spec` and optional `derived_columns` |
| Histogram values | `collect_hist_values` | One `filter_spec` and optional `derived_columns` |

Column summaries, overall row totals, missing-value rates, and sky coverage describe the full catalog. Filters define analysis inputs; they are not a separate analysis and do not remove stored rows.

For example, collect signal-to-noise values only for rows passing both criteria:

```python
from mmu.expressions_and_filters import normalize_derived_columns, normalize_filters
from mmu.hats_inspection import HistSpec, collect_hist_values

derived = normalize_derived_columns({
    "signal_to_noise": {"expression": "measurement / uncertainty"},
})
filters = normalize_filters({
    "selected": [
        {"column": "signal_to_noise", "operator": ">=", "value": 5.0},
        {"column": "properties.score", "operator": ">", "value": 0.5},
    ],
})
spec = HistSpec("signal_to_noise")
values, exclusions = collect_hist_values(
    context.layout.parquet_files, spec,
    filter_spec=filters["selected"], derived_columns=derived,
)
```

The analysis reads only the required stored columns and calculates the temporary values as it goes. See [Calculate values and define filters](expressions_and_filters.md) for supported syntax, field naming, missing values, and precision rules.
