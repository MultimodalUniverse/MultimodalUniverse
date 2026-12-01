#!/usr/bin/env bash
# Client job: verify all completed Slurm shards, then launch distributed HATS import.
set -euo pipefail

: "${JADES_RUN:?Export JADES_RUN}"
: "${JADES_NUM_SHARDS:?Export JADES_NUM_SHARDS}"
: "${JADES_DASK_FILE:?Export JADES_DASK_FILE}"
: "${JADES_HATS_OUT:?Export the parent of the HATS collection}"

cd "${SLURM_SUBMIT_DIR:?Submit from the MMU repository root}"
exec python -m scripts.jades.build_parent_sample_hats \
    --manifest "${JADES_MANIFEST:-scripts/jades/dr5_manifest.json}" \
    --scratch-dir "${JADES_SCRATCH:-${JADES_RUN}/extraction}" \
    --num-shards "$JADES_NUM_SHARDS" --ingest-only \
    --output-root "$JADES_HATS_OUT" \
    --ingest-scratch-parent "${JADES_HATS_TMP:-${JADES_RUN}/hats-workspace}" \
    --scheduler-file "$JADES_DASK_FILE" \
    --min-ingest-workers "${JADES_DASK_WORKERS:-8}" "$@"
