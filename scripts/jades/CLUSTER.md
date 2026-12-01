# JADES DR5 cluster runbook

The Slurm scripts expect the repository and activated Python environment to be visible on all nodes. Use shared persistent paths for the FITS files, extraction shards, HATS output, ingestion scratch and Dask scheduler JSON. Choose scratch and output paths with enough space for both intermediate and final data.

## Extract and preflight

The following configuration creates 32 shards per GOODS field. The first 32 tasks select GOODS-S and the next 32 select GOODS-N. Use your cluster's normal partition, account and time options with `sbatch`.

```bash
export JADES_RAW=/shared/JADES_DR5
export JADES_RUN=/shared/jades_run
export JADES_MANIFEST=scripts/jades/dr5_manifest.json
export JADES_NUM_SHARDS=32 JADES_SPLIT_FIELDS=1
export JADES_EXTRACT_THREADS=4 JADES_SPATIAL_BATCH_SIZE=256
sbatch --array="0-$((2 * JADES_NUM_SHARDS - 1))%16" --cpus-per-task=4 scripts/jades/slurm_extract.sh
```

The builder creates `$JADES_RUN/extraction` unless `JADES_SCRATCH` is set. Extracted Parquet shards are committed atomically. Resubmit failed tasks with the original sampling, input, and shard layout. Worker thread counts and spatial scheduling can change between attempts. For historical extraction state, use its original manifest, raw path, shard count and extraction parameters, then verify its checkpoints before ingest. Stop other writers using older code before restarting the same field and shard.

After all tasks finish, run the scalar preflight. Use the same highest order and pixel threshold for preflight and ingest. The production digest checks the retained source population against the historical run.

```bash
python -m scripts.jades.hats_healpix_preflight \
  --scratch-dir "${JADES_SCRATCH:-$JADES_RUN/extraction}" \
  --raw-root "$JADES_RAW" --manifest "$JADES_MANIFEST" --expected-rows 484219 \
  --expected-id-sha256 1b8a58e05dde752307228b62a352a2366bb63309452c2da1f0bc419375b42f57
```

The cache contains only fields, IDs and coordinates, keyed to the exact extraction inventory. Warm checks avoid rereading Parquet. Use `--refresh-cache` after storage repairs that preserve timestamps and sizes.

## Ingest and validate

The example worker allocation below matches the historical run. Request enough RAM for the scheduler and separately for the client process. Dense binning and alignment allocate full-sky arrays even though per-file mapping is sparse. One int64 histogram is 1.5 GiB at order 12 and 6 GiB at order 13, and native alignment can hold multiple allocations. Reducers may hold one whole image partition.

```bash
export JADES_HATS_OUT="$JADES_RUN/hats"
export JADES_DASK_FILE="$JADES_RUN/scheduler.json"
export JADES_DASK_WORKERS=8 JADES_DASK_WORKER_MEMORY=56GiB
sbatch scripts/jades/slurm_dask_scheduler.sh
sbatch --array="0-$((JADES_DASK_WORKERS - 1))" --mem=64G scripts/jades/slurm_dask_worker.sh
sbatch --mem=64G scripts/jades/slurm_hats_ingest.sh --retain-checkpoints
```

The fresh ingest uses a new collection and workspace for `jades_jwst`. On failure, inspect the logs and leave the shards, output and workspace in place. Resubmit the ingest with `--hats-resume` and the same paths and layout options. Use a fresh scheduler JSON path when replacing the Dask cluster. The shared writer refuses unmatched resume state. Its manifest also records the highest HEALPix order and sparse-mapping setting. After the following check, use `cleanup_hats_ingest_workspace` with the original `ingest_scratch_parent` to remove successfully validated retained state.

```bash
python -m scripts.jades.validate_hats \
  --collection "$JADES_HATS_OUT/jades_jwst" \
  --scratch-dir "${JADES_SCRATCH:-$JADES_RUN/extraction}" --expected-rows 484219
```

## Historical production reference

The production results below were recorded for [the historical extraction implementation](https://github.com/MaxRonce/MultimodalUniverse/commit/6c6b7aba1d3ec5e741af69fb58da8460dbb247d8). Validation of this port uses synthetic FITS inputs and a real HATS and LSDB round-trip. A new full production run remains to be verified.

| Metric | Historical result |
| --- | ---: |
| Parent catalog rows | 485,510 |
| Retained sources | 484,219 |
| Retained GOODS-S | 303,762 |
| Retained GOODS-N | 180,457 |
| Extraction Parquet files | 7,600 |
| Extraction size | approximately 961 GiB |
| Completed field checkpoints | 64 of 64 |
| Primary HATS partitions | 527 |
| Maximum occupancy, order 12 | 1,718 |
| Maximum occupancy, order 13 | 485 |

The historical layout used orders 4–12, a threshold of 2,048 rows, four rows per HATS read batch and eight workers. The digest above is SHA256 over UTF-8 encoded, newline-joined, lexicographically sorted field-qualified object IDs without a trailing newline. The [historical published collection](https://huggingface.co/datasets/hugging-science/mmu_jades_dr5_JWST) provides its separate distribution metadata and provenance.
