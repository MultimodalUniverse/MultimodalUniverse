#!/usr/bin/env bash
set -euo pipefail
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
export PYTHONPATH="$PWD/../..${PYTHONPATH:+:$PYTHONPATH}"
export MPLBACKEND=Agg
exec "$ROMAN_HATS_PYTHON" -u build_parent_sample_hats.py "$ROMAN_ROOT" \
    --jobs "$SLURM_CPUS_PER_TASK"
