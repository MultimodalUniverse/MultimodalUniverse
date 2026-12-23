#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
: "${ROMAN_ROOT:?set ROMAN_ROOT to shared writable storage}"
mkdir -p "$ROMAN_ROOT/logs"
export ROMAN_ROOT="$(cd "$ROMAN_ROOT" && pwd -P)"
export ROMAN_PYTHON="${ROMAN_PYTHON:-$PWD/.venv/bin/python}"
if [[ -n "${ROMAN_CATALOG:-}" ]]; then export ROMAN_CATALOG="$(realpath -e "$ROMAN_CATALOG")"; fi
"$ROMAN_PYTHON" roman.py plan "$ROMAN_ROOT" --preset "${ROMAN_PRESET:-galaxy-fields}" --pilot "${ROMAN_PILOT:-0}"
n=$("$ROMAN_PYTHON" -c 'import json,sys;print(len(json.load(open(sys.argv[1]))))' "$ROMAN_ROOT/manifest.json")
export ROMAN_STRIDE=$(( n < 128 ? n : 128 ))
sbatch --chdir="$PWD" --export=ALL --array="0-$((ROMAN_STRIDE-1))%${ROMAN_JOBS:-4}" --output="$ROMAN_ROOT/logs/%A_%a.log" "$@" worker.slurm
