# HATS integration reference

This reference describes the current shared writer contract: requirements callers must satisfy, guarantees the writer enforces, limitations callers must account for, and the rationale behind particular choices. For the contributor workflow and build examples, start with [Building a HATS collection](hats_integration.md).

## Requirements

### Installation and preparation helpers

Use Python 3.11 and install the optional ingestion dependencies:

```bash
python -m pip install '.[hats]'
```

The tested initial stack is HATS/hats-import 0.9, PyArrow 24, and Dask/distributed 2025.3.1. HATS dependencies are separate from the existing dataset-building environment.

`ArrowTableReader` is available for callers preparing in-memory Arrow inputs. `to_native_endian` and `np_to_pyarrow_list` provide lightweight native-endian and 1D/2D list conversion; higher-dimensional product preparation remains dataset-owned.

### Prepared inputs and local paths

Both interfaces require float64 `ra` and `dec` columns in degrees, a positive total row count, and identical schemas across their inputs. Schemas include nullability and field metadata. Use plain Arrow types; extension types are not part of the supported product contract. The generated `_healpix_29` column is reserved for ingestion. Existing spatial-index reuse is outside these interfaces.

The wrapper supports local filesystem paths, including mounted shared storage. URI paths and symlinked input or managed paths are rejected. Input discovery accepts nested directories through seven levels, uses a 120-second deadline, and refuses symlinks or deeper trees instead of silently omitting inputs.

### Build settings and compression

Default arguments are `pixel_threshold=100_000`, `lowest_healpix_order=4`, `margin_threshold_arcsec=10.0`, `n_workers=32`, `chunksize=500_000`, and `debug=False`. Pixel threshold controls partition row counts; the lowest order controls the coarsest partitioning; the margin width is in arcseconds. Choose settings appropriate to row width and allocated resources. Dataset builders remain responsible for resolving their resource budgets before calling ingestion.

Both writers also accept `compression="zstd"` and `compression_level=15`. These explicit defaults match the native ingestion default and apply to the primary catalog and its margins. They do not rewrite prepared source shards. Supported codecs are `none`, `snappy`, `gzip`, `brotli`, `lz4`, and `zstd`, subject to availability in the installed PyArrow build. Names are case-insensitive. Levels must be supported integers; pass `None` for codecs without levels, or to use a codec's own default level. For example, disable compression with `compression="none", compression_level=None`, or use Snappy with `compression="snappy", compression_level=None`. Invalid settings are rejected before ingestion creates output or workspace state. The public `validate_parquet_compression` helper validates these same settings and returns normalized Parquet keyword arguments for callers preparing or rewriting Parquet data.

Both ingestion writers validate and normalize their common settings together before inspecting input files or creating ingestion state. Compression validation is also exposed separately because a caller writing Parquet directly needs codec settings without HATS partition or execution settings. Early validation reports invalid settings before native writing tasks run.

### Resume compatibility

The Parquet interface supports explicit resume; the in-memory interface supports fresh builds only. A fresh call requires the specific catalog target and workspace to be absent or empty, and does not delete existing catalog output.

Resume requires an existing workspace with the correct ownership marker and matching manifest. A missing workspace is an error, not a fresh build. Malformed, unowned, or incompatible state is refused without deleting it. Previously completed retained ingestion is revalidated without rerunning native ingestion tasks.

Compatibility includes canonical paths, ordered file inventory, file sizes and modification timestamps, schema fingerprints, total rows, ingestion-library versions, and partition/margin/batch settings. Worker count and debug mode may change. This is metadata-based identity, not full content hashing: datasets must keep inputs immutable and verify their extraction state independently. Input identity is checked again before success is reported.

The resolved compression codec and level are also part of compatibility. Repeat them when resuming a build that used nondefault compression; changing either is refused rather than mixing settings across completed and new partitions. Workspaces created before compression settings were recorded are incompatible and are not adopted automatically.

Both input shards and ingestion state must remain accessible at the same paths across jobs. Use persistent storage for cross-job resume. Do not delete prepared shards in a `finally` block after failure. The shared writer does not understand or search for dataset extraction manifests.

## Guarantees

### Column metadata

Column metadata must survive ingestion. This requirement includes metadata on fields nested inside structs or lists, such as units, descriptions, and array-shape annotations. The writer checks original field types, nullability, and metadata in the primary and margin partitions before reporting success; changed or missing field metadata causes validation to fail. Input schema compatibility checks also include metadata attached to the whole table.

### Workspace layout and locks

The return value identifies the inner catalog, `<output_path>/<catalog_name>/<catalog_name>`. Upload or move the complete collection, including its margins and metadata, when preserving collection functionality.

`ingest_scratch_parent=` overrides the ingestion scratch parent. Its child workspace remains `hats_import_<catalog_name>`. Input shards, catalog output, and the managed workspace must not overlap. Use a dedicated parent rather than `/`, `/tmp`, or another shared scratch root.

Other catalogs under the output root do not block a new collection. The writer leaves a per-catalog lock file in the output root and a workspace lock file in the ingestion scratch parent. Locking both locations prevents collisions even when different output roots request the same overridden workspace. The lock files and scratch parent are retained; they are not catalog data and are not uploaded as part of a collection.

### Client ownership

`debug=True` creates one in-process worker with one thread. Otherwise an internally created client uses the requested worker count and one thread per worker. Passing `client=` reuses an existing Dask client without closing it; its configuration takes precedence over `n_workers` and `debug`.

### Validation, failures, and cleanup

The writer checks consistent input schemas before ingestion. After ingestion it validates the collection and member structure, original field types and metadata, partition/catalog row-count agreement, and primary row totals. These are storage checks, not scientific validation or a full payload comparison.

On failure, input shards, partial catalog output, and ingestion state remain available. The original ingestion exception takes precedence over a secondary client-shutdown error. A shutdown-only error after native ingestion is logged, and output validation must still succeed before the call returns successfully.

Native intermediate files and task logs are retained until shared validation completes. This can increase temporary disk use compared with deleting intermediate files immediately. After successful validation the workspace is removed unless `retain_checkpoints=True`. Input shards are never removed by shared ingestion.

Cleanup requires a matching ownership marker, manifest, and successful-validation record. It holds the same per-catalog lock as ingestion and refuses symlinked workspace contents. It removes only that workspace, never source shards, output catalogs, or sibling workspaces. If ingestion used an override, supply the same `ingest_scratch_parent` when cleaning up. Failed or foreign state must be investigated; cleanup does not provide a force-delete mode.

## Limitations

### Whole-table metadata

Custom whole-table metadata is not guaranteed to survive. The native Parquet reader removes it from the Arrow tables it passes to ingestion, without modifying the input files. The in-memory reader passes tables through without deliberately removing their whole-table metadata, but its output has no stronger preservation guarantee. Both interfaces require field metadata to survive. Do not use custom whole-table metadata as the only location for scientifically required column units or descriptions, or rely on other custom table annotations appearing in the final catalog.

### Missing products and quality flags

A missing product and a present product with flagged measurements have different meanings. Dataset preparation decides which arrays are absent and how to encode missing values. Shared ingestion consumes the prepared Arrow representation without deciding which products or measurements are scientifically useful.

Represent an absent array as a null list, read logically as `None`. An empty list `[]` instead represents a present array with zero entries. Keep scientific quality flags as ordinary stored data alongside present measurements; a flag does not automatically make the corresponding measurement a storage null. A dataset converter must preserve any supported partial missingness or reject an unsupported representation rather than silently marking an entire array absent.

Underlying values beneath a null are not part of the logical data and need not survive a round trip. For example, an entirely missing image can be reconstructed with placeholder zeros and its missingness mask; those zeros do not become measured pixels. Round-trip checks should compare missingness, shapes, types, metadata, and every present value, without requiring identical placeholder buffers beneath nulls. The writer's storage validation checks schemas and row counts; it does not reread all product values to perform that comparison.

### Memory and input identity

`write_hats` receives a list of prepared Arrow tables. It supports fresh builds only and does not save them as hidden input shards. In-memory tables can be serialized to multiple workers, so this interface is appropriate only when the inputs fit comfortably in memory. Failed output and workspace are preserved for investigation; use a fresh destination for another in-memory build.

The native reader streams batches of up to `chunksize` rows. A reducer can still hold a complete output partition, so batch size alone does not bound peak ingestion memory. The writer does not load all prepared shards into memory, expand product arrays into Python objects, or hash complete payloads during preflight.

Input identity uses file and schema metadata rather than full content hashes. Preserve immutable inputs and validate extraction independently; see [resume compatibility](#resume-compatibility) for the exact compared settings. Structural output validation does not perform a full payload comparison.

## Design rationale

### List-entry labels

Arrow commonly calls the entries inside a list `item`; compliant Parquet writing uses `element`. For example, a column named `flux` containing `[1.0, 2.0, 3.0]` may have these schema representations:

```text
Arrow:   flux: list<item: float32>
Parquet: flux: list<element: float32>
```

The internal word changes while the column name, values, and element type remain the same. Shared validation accepts this list-entry name difference while still requiring column and struct-field names, types, nullability, and field metadata to match. Contributors can use ordinary Arrow list constructors; no renaming pass or array copy is required just to replace `item` with `element`.

### Absent payloads and storage

Omitting placeholder payloads for absent arrays can reduce storage and ingestion work. As uncompressed arithmetic, one four-band, 160 by 160 float32 image contains `4 * 160 * 160 * 4 = 409,600` bytes, so omitting 100,000 such absent images avoids about 41 GB of raw flux payload. This is not a measured file-size saving or speedup: compression, other fields, offsets, and null encoding affect actual storage, and packing present rows can itself require a copy. If measurements must remain recoverable, store them as present data with separate quality flags rather than placing them beneath storage nulls.

### Ownership boundaries

The dataset builder owns source extraction, scientific selections, prepared-shard placement, and additional scientific checks. Shared ingestion owns the spatial collection build and its managed workspace. This separation lets different datasets reuse ingestion without inheriting another dataset's object-ID, band, product, or quality rules. See the [responsibility table](hats_integration.md#prepare-inputs) for the division of work.
