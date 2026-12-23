#!/usr/bin/env bash
#SBATCH --cpus-per-task=2
#SBATCH --mem=12G
#SBATCH --time=12:00:00
set -euo pipefail
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
exec "$ROMAN_PYTHON" auto.py "$1" "$ROMAN_ROOT" --task "${SLURM_ARRAY_TASK_ID:-0}" --stride "$ROMAN_STRIDE"
