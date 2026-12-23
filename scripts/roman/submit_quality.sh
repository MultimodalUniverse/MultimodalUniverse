#!/usr/bin/env bash
# Use a completed full inventory and its environments, never its output directory.
set -euo pipefail
cd "$(dirname "$0")"
source_root="${ROMAN_INVENTORY:-/mnt/ceph/users/$USER/roman-l3-full}"
export ROMAN_ROOT="${ROMAN_QUALITY_ROOT:-/mnt/ceph/users/$USER/roman-l3-quality}"
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1 MPLBACKEND=Agg
export WANDB_PROJECT="${WANDB_PROJECT:-MMU-Roman}"
export WANDB_NAME="${ROMAN_QUALITY_NAME:-roman-clean-cutouts}"
mkdir -p "$ROMAN_ROOT/logs"
python_bin="$(cat "$source_root/python-path.txt")"
action="${1:-inventory}"
if [[ "$action" == inventory ]]; then
    exec "$python_bin" quality.py inventory "$source_root" "$ROMAN_ROOT"
fi
case "$action" in
    count) ;;
    cutouts)
        : "${ROMAN_MAX_OBJECTS:?Set ROMAN_MAX_OBJECTS based on census.json and your quota}"
        : "${ROMAN_MAX_L3_GB:?Set ROMAN_MAX_L3_GB for the nominal volume of uncached L3 files}"
        export ROMAN_HATS_PYTHON="$(cat "$source_root/hats-python-path.txt")"
        test -x "$ROMAN_HATS_PYTHON"
        test -s "$ROMAN_ROOT/census.json"
        ;;
    *) echo "Choose inventory, count or cutouts" >&2; exit 1 ;;
esac
export ROMAN_INVENTORY="$source_root"
export ROMAN_PYTHON="$python_bin"
export ROMAN_QUALITY_ACTION="$action"
job=$(sbatch --parsable --export=ALL --chdir="$PWD" --job-name="roman-$action" \
    -p "${ROMAN_PARTITION:-gen}" --cpus-per-task="${ROMAN_QUALITY_JOBS:-3}" --mem=48G \
    --time=24:00:00 --output="$ROMAN_ROOT/logs/$action-%j.log" quality.slurm)
echo "Submitted ${job%%;*}. Log: $ROMAN_ROOT/logs/$action-${job%%;*}.log"
if [[ "$action" == count ]]; then
    echo "Catalog counts only -> $ROMAN_ROOT/census.json"
else
    sbatch --job-name=roman-quality-hats --chdir="$PWD" --export=ALL \
        --dependency="afterok:${job%%;*}" --kill-on-invalid-dep=yes \
        -p "${ROMAN_PARTITION:-gen}" --cpus-per-task=4 --mem=64G --time=24:00:00 \
        --output="$ROMAN_ROOT/logs/hats-%j.log" hats.slurm
fi
