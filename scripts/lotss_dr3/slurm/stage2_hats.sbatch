#!/bin/bash
#SBATCH --job-name=lotss-dr3-hats
#SBATCH --nodes=1
#SBATCH --ntasks=1
#SBATCH --cpus-per-task=32
#SBATCH --mem=256G
#SBATCH --time=08:00:00
#SBATCH --output=logs/stage2_%j.out
#SBATCH --error=logs/stage2_%j.err

set -euo pipefail

WORKDIR="${WORKDIR:?Set WORKDIR to shared scratch root}"
REPO_DIR="${REPO_DIR:-$(pwd)}"
PYTHON="${PYTHON:-${REPO_DIR}/.venv/bin/python}"
COLLECTION_NAME="${COLLECTION_NAME:-mmu_lotss_dr3}"

mkdir -p "${WORKDIR}/hats_out" "${WORKDIR}/hats_tmp" logs

"${PYTHON}" "${REPO_DIR}/scripts/lotss_dr3/build_hats.py" \
    --input-dir "${WORKDIR}/stage1_parquet" \
    --output-dir "${WORKDIR}/hats_out" \
    --collection-name "${COLLECTION_NAME}" \
    --catalog-name lotss_dr3 \
    --pixel-threshold 1500 \
    --lowest-order 4 \
    --highest-order 8 \
    --margin-threshold 10.0 \
    --row-group-size 128 \
    --tmp-dir "${WORKDIR}/hats_tmp" \
    --n-workers 16 \
    --resume

"${PYTHON}" "${REPO_DIR}/scripts/lotss_dr3/validate_hats.py" \
    --collection-dir "${WORKDIR}/hats_out/${COLLECTION_NAME}" \
    --catalog-name lotss_dr3
