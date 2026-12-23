#!/usr/bin/env bash
set -euo pipefail
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
export MPLBACKEND=Agg
exec "$ROMAN_PYTHON" -u mosaics.py run "$ROMAN_ROOT" --preset "$ROMAN_PRESET" \
    --pilot "$ROMAN_PILOT" --jobs "$SLURM_CPUS_PER_TASK"
