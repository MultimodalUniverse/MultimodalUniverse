#!/bin/bash
#SBATCH --job-name=lotss-dr3-extract
#SBATCH --array=1-1580%24
#SBATCH --cpus-per-task=2
#SBATCH --mem=16G
#SBATCH --time=00:45:00
#SBATCH --output=logs/stage1_%A_%a.out
#SBATCH --error=logs/stage1_%A_%a.err

set -euo pipefail

# Override via environment: MANIFEST=pilot_tiles.csv sbatch --array=1-16%8 slurm/stage1_extract.sbatch
WORKDIR="${WORKDIR:?Set WORKDIR to shared scratch root}"
REPO_DIR="${REPO_DIR:-$(pwd)}"
PYTHON="${PYTHON:-${REPO_DIR}/.venv/bin/python}"
MANIFEST="${MANIFEST:-${WORKDIR}/stage0/tiles_manifest.csv}"
TMP_SCRATCH="${SLURM_TMPDIR:-${TMPDIR:-/tmp}}"

mkdir -p "${WORKDIR}/stage1_parquet" logs

"${PYTHON}" "${REPO_DIR}/scripts/lotss_dr3/extract_tile.py" \
    --tile-index "${SLURM_ARRAY_TASK_ID}" \
    --manifest "${MANIFEST}" \
    --catalog-dir "${WORKDIR}/stage0/catalog_by_tile" \
    --output-dir "${WORKDIR}/stage1_parquet" \
    --tmp-dir "${TMP_SCRATCH}"
