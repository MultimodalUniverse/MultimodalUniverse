#!/usr/bin/env bash
set -euo pipefail
: "${ROMAN_ROOT:?Set ROMAN_ROOT to a shared writable directory}"
mkdir -p "$ROMAN_ROOT/logs"
export ROMAN_ROOT="$(cd "$ROMAN_ROOT" && pwd -P)"
cd "$(dirname "$0")"
if [[ -z "${ROMAN_PYTHON:-}" ]]; then
    venv="$ROMAN_ROOT/venv"
    if [[ ! -x "$venv/bin/python" ]]; then
        interpreter="${PYTHON:-python3.12}"
        if ! command -v "$interpreter" >/dev/null && [[ -z "${PYTHON:-}" ]]; then interpreter=python3; fi
        "$interpreter" -m venv "$venv"
    fi
    "$venv/bin/python" -m pip install -r requirements.txt
    export ROMAN_PYTHON="$venv/bin/python"
fi
"$ROMAN_PYTHON" -m unittest -bq test_auto
"$ROMAN_PYTHON" auto.py setup "$ROMAN_ROOT" --preset "${ROMAN_PRESET:-all-curated}" \
    --pilot "${ROMAN_PILOT:-0}" --bits "${ROMAN_DQ_BITS:-3}"
n=$("$ROMAN_PYTHON" -c 'import json,sys; print(len(json.load(open(sys.argv[1]))))' "$ROMAN_ROOT/manifest.json")
export ROMAN_STRIDE=$((n < 128 ? n : 128))
array="0-$((ROMAN_STRIDE-1))%${ROMAN_JOBS:-8}"
submit() {
    local id
    id=$(sbatch --parsable --export=ALL --chdir="$PWD" --output="$ROMAN_ROOT/logs/%x-%A_%a.log" "$@")
    echo "${id%%;*}"
}
w=$(submit "$@" --job-name=roman-project --array="$array" auto.slurm work)
echo "Extraction $w"
i=$(submit "$@" --job-name=roman-index --dependency="afterok:$w" --kill-on-invalid-dep=yes auto.slurm index)
r=$(submit "$@" --job-name=roman-coadd --dependency="afterok:$i" --kill-on-invalid-dep=yes --array="$array" auto.slurm reduce)
s=$(submit "$@" --job-name=roman-report --dependency="afterok:$r" --kill-on-invalid-dep=yes auto.slurm report)
echo "Index $i; coadd $r; final report $s -> $ROMAN_ROOT/summary.json"
