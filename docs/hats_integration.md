# Building a HATS collection

The shared ingestion API starts with prepared Arrow tables or immutable Parquet shards. It writes a spatially partitioned HATS collection, including a default margin catalog, and validates its storage structure before returning.

Follow this guide to prepare and ingest a new dataset. The [HATS integration reference](hats_integration_reference.md) contains the complete requirements, guarantees, limitations, and design rationale.

## Install dependencies

Use Python 3.11 and install the optional ingestion dependencies:

```bash
python -m pip install '.[hats]'
```

## Prepare inputs

Prepare Arrow tables or Parquet shards in your dataset builder before calling shared ingestion. The builder owns scientific preparation and checks:

| Dataset builder | Shared ingestion |
| --- | --- |
| Obtain raw data and select the scientific sample. | Read prepared Arrow tables or stream Parquet batches. |
| Define fields, units, shapes, mask meanings, and missing-value conventions. | Preserve original field types and metadata without interpreting their scientific meaning. |
| Convert source data to plain Arrow types and pack any nested products. | Construct HATS partitions, the spatial index, the default margin, and collection metadata. |
| Check extraction completeness, expected row counts, identifiers, and product consistency. | Check input schema consistency, ingestion workspace compatibility, output structure, and primary row totals. |
| Choose input-shard paths and preserve inputs after failure. | Manage only its owned ingestion workspace. |
| Decide whether further scientific or operation-specific checks are required. | Support retained checkpoints until the caller releases them. |

No object identifier, unique-key rule, instrument, band, or product column is required by the shared writer. A dataset may carry arbitrary scalar and nested product fields. Scientific validation remains the builder's responsibility.

Useful upstream checks include matching the expected extracted sample, checking parallel product lengths, preserving source dtypes, attaching units and descriptions, and distinguishing absent products from bad values inside present products. The exact rules depend on the dataset.

Before ingestion, check these essentials:

- Use plain Arrow types, float64 `ra` and `dec` in degrees, at least one input row overall, and identical input schemas including nullability and metadata. Leave `_healpix_29` for ingestion. See [prepared-input requirements](hats_integration_reference.md#prepared-inputs-and-local-paths).
- Attach scientifically required units, descriptions, and shape information to fields, including nested fields. Column metadata is preserved; custom whole-table metadata is not guaranteed. See [column metadata](hats_integration_reference.md#column-metadata) and [whole-table metadata](hats_integration_reference.md#whole-table-metadata).
- Represent an absent array as null and a present empty array as `[]`. Preserve quality flags separately; preserve supported partial missingness or reject unsupported representations. See [missing products and quality flags](hats_integration_reference.md#missing-products-and-quality-flags).
- Use local paths without symlinks for inputs and managed locations. For resumable builds, keep prepared shards immutable and store both inputs and ingestion state at stable persistent paths.

## Run a small build

```python
import pyarrow as pa
from mmu.hats_import import write_hats

table = pa.table({"ra": [45.0, 45.0001], "dec": [-0.0001, 0.0001], "measurement": [1.0, 2.0]})
catalog_path = write_hats([table], "/persistent_storage/example_run", "example", debug=True)
```

`write_hats` is for fresh builds whose prepared Arrow tables fit comfortably in memory. It does not support resume or save hidden input shards. Start with `debug=True` for one in-process worker with one thread. If a build fails, preserve its output and workspace for investigation and use a fresh destination for another in-memory build.

## Build from prepared Parquet

```python
from mmu.hats_import import write_hats_from_parquet_dir

catalog_path = write_hats_from_parquet_dir(
    "/persistent_storage/example_run/_hats_shard_scratch",
    "/persistent_storage/example_run",
    "example",
    chunksize=100_000,
    n_workers=8,
)
```

The dataset must write its Parquet shards before this call. Input-shard placement is dataset-owned: a stable output-relative default such as `<run>/_hats_shard_scratch`, plus an explicit override, is recommended. There is no shared input-shard scratch helper or hardcoded cluster path.

Choose `n_workers` for your allocated resources; the default is 32, so set it explicitly for your build. Use `debug=True` for a small local check. Choose `chunksize` and partition settings for your row widths: reducers may hold a complete output partition, so batch size alone does not bound memory. The [settings reference](hats_integration_reference.md#build-settings-and-compression) lists defaults, compression options, and parameter meanings; [memory limitations](hats_integration_reference.md#memory-and-input-identity) explain what streaming guarantees.

Primary and margin files default to ZSTD compression at level 15. Prepared source shards keep their own compression. If selecting a codec without levels, pass `compression_level=None`; repeat your codec and level when resuming. See [compression requirements](hats_integration_reference.md#build-settings-and-compression).

## Locate the output and workspace

```text
example_run/
├── _hats_shard_scratch/                  # Dataset-owned prepared input files
├── _hats_ingest_scratch/
│   └── hats_import_example/             # Shared ingestion workspace
└── example/                             # HATS collection
    ├── collection.properties
    ├── example/                         # Primary catalog
    └── ...                              # Default margin catalog
```

The return value identifies the inner catalog, `<output_path>/<catalog_name>/<catalog_name>`. Upload or move the complete collection, including its margins and metadata, when preserving collection functionality.

Keep input shards, catalog output, and the managed ingestion workspace separate. `ingest_scratch_parent=` can select a dedicated workspace parent; use persistent storage for cross-job resume. See [workspace layout and locking](hats_integration_reference.md#workspace-layout-and-locks) for override rules and retained lock files.

## Resume an interrupted build

An ordinary call (`resume=False`) requires the specific catalog target and workspace to be absent or empty. It never deletes existing catalog output. To resume an interrupted Parquet build, repeat the call with the same input and layout settings and `resume=True`:

```python
catalog_path = write_hats_from_parquet_dir(
    "/persistent_storage/example_run/_hats_shard_scratch",
    "/persistent_storage/example_run",
    "example",
    chunksize=100_000,
    n_workers=8,
    resume=True,
)
```

Resume is available only for prepared Parquet inputs and requires an existing matching owned workspace. Keep input files and paths unchanged, and repeat the partition, margin, batch, and compression settings. Worker count and debug mode may change. See the full [resume compatibility requirements](hats_integration_reference.md#resume-compatibility).

For large row-count-based Parquet ingests, `sparse_mapping=True` uses sparse per-file HEALPix counts and submits at most 16 pending mapping tasks. A client-side check of the first checkpoint verifies that client and workers see the same storage. An explicit `highest_healpix_order` controls the maximum partition order. Both options are matched on resume. Native binning and alignment still use dense full-sky histograms, so estimate their memory and measure the occupancy at the candidate orders before building. [JADES cluster runbook](../scripts/jades/CLUSTER.md)

Both input shards and ingestion state must remain accessible at the same paths across jobs. Use persistent storage for cross-job resume. Do not delete prepared shards in a `finally` block after failure. The shared writer does not understand or search for dataset extraction manifests.

## Run checks and release retained checkpoints

The writer checks input schemas, output structure, field metadata, and primary row totals. Perform scientific sample and product checks in the dataset builder; ingestion does not compare all payload values. See [validation and failure handling](hats_integration_reference.md#validation-failures-and-cleanup).

Failures preserve input shards, partial output, and ingestion state. After successful validation, the managed workspace is removed unless you pass `retain_checkpoints=True`. Shared ingestion never removes input shards.

An operation that needs additional checks can delay cleanup:

```python
from mmu.hats_import import cleanup_hats_ingest_workspace

catalog_path = write_hats_from_parquet_dir(input_dir, output_root, catalog_name, retain_checkpoints=True)
# Run the caller's additional checks before releasing ingestion state.
cleanup_hats_ingest_workspace(output_root, catalog_name)
```

For an overridden workspace parent, pass the same `ingest_scratch_parent` to cleanup. Cleanup releases only matching successfully validated ingestion state; investigate failed or foreign state rather than trying to force-delete it. See [cleanup guarantees](hats_integration_reference.md#validation-failures-and-cleanup).

## Inspect the completed catalog

Use [Inspect a HATS dataset](hats_inspection.md) to examine columns and metadata, row counts, missing-value rates, value counts, histograms, and sky coverage. For analyses that accept calculated columns or row selections, see [Define column expressions and row filters](expressions_and_filters.md). These helpers complement the writer's structural checks; scientific validation and dataset-specific product checks remain the dataset's responsibility.
