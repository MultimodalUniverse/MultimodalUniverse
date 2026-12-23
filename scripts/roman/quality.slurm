#!/usr/bin/env bash
set -euo pipefail
args=("$ROMAN_QUALITY_ACTION" "$ROMAN_INVENTORY" "$ROMAN_ROOT" --jobs "$SLURM_CPUS_PER_TASK")
if [[ "$ROMAN_QUALITY_ACTION" == count ]]; then
    args+=(--max-catalog-gb "${ROMAN_MAX_CATALOG_GB:-25}")
else
    args+=(--snr "${ROMAN_SNR:-10}" --max-objects "$ROMAN_MAX_OBJECTS" --max-l3-gb "$ROMAN_MAX_L3_GB")
fi
exec "$ROMAN_PYTHON" -u quality.py "${args[@]}"
