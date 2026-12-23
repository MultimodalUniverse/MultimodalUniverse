#!/usr/bin/env bash
#SBATCH --job-name=roman160
#SBATCH --cpus-per-task=2
#SBATCH --mem=12G
#SBATCH --time=12:00:00
set -euo pipefail
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
args=(work "$ROMAN_ROOT" --index "$SLURM_ARRAY_TASK_ID" --stride "$ROMAN_STRIDE" --bits "${ROMAN_DQ_BITS:-3}")
if [[ -n "${ROMAN_CATALOG:-}" ]]; then args+=(--catalog "$ROMAN_CATALOG"); fi
"$ROMAN_PYTHON" roman.py "${args[@]}"
