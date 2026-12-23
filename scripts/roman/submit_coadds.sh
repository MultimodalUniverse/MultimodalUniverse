#!/usr/bin/env bash
set -euo pipefail

: "${ROMAN_ROOT:?Set ROMAN_ROOT to a shared writable directory}"
mkdir -p "$ROMAN_ROOT/logs"
ROMAN_ROOT="$(cd "$ROMAN_ROOT" && pwd -P)"
export ROMAN_ROOT
cd "$(dirname "$0")"
export ROMAN_PRESET="${ROMAN_PRESET:-all-curated}"
export ROMAN_PILOT="${ROMAN_PILOT:-0}"
export ROMAN_JOBS="${ROMAN_JOBS:-8}"
export WANDB_PROJECT="${WANDB_PROJECT:-mmu-roman}"
export WANDB_MODE="${WANDB_MODE:-online}"
output="${ROMAN_OUTPUT:-hats}"
case "$output" in
    hats|hdf5) ;;
    hats-only)
        if [[ ! -s "$ROMAN_ROOT/summary.json" || ! -s "$ROMAN_ROOT/index.sqlite" ]]; then
            echo "Complete the Roman extraction before using hats-only." >&2
            exit 1
        fi
        if [[ -z "${ROMAN_PYTHON:-}" ]]; then
            ROMAN_PYTHON="$(cat "$ROMAN_ROOT/python-path.txt")"
        fi
        ;;
    *) echo "Choose ROMAN_OUTPUT=hats, hats-only or hdf5" >&2; exit 1 ;;
esac

compatible_python() {
    command -v "$1" >/dev/null && "$1" -c 'import sys; sys.exit(sys.version_info < (3, 11))'
}

if [[ -z "${ROMAN_PYTHON:-}" ]]; then
    venv="$ROMAN_ROOT/venv"
    if [[ -d "$venv" ]] && ! compatible_python "$venv/bin/python"; then
        echo "Existing venv cannot run the Roman stack. Using a separate environment."
        venv="$ROMAN_ROOT/venv-roman"
    fi
    if [[ ! -x "$venv/bin/python" ]]; then
        for interpreter in "${PYTHON:-}" python3.12 python3.11 python3; do
            if compatible_python "$interpreter"; then
                "$interpreter" -m venv "$venv"
                break
            fi
        done
    fi
    if [[ ! -x "$venv/bin/python" ]]; then
        echo "Bootstrapping Python 3.12 on shared storage"
        export UV_PYTHON_INSTALL_DIR="$ROMAN_ROOT/managed-python"
        uv_bin="$(command -v uv || true)"
        if [[ -z "$uv_bin" ]]; then
            uv_bin="$ROMAN_ROOT/bootstrap/bin/uv"
            if [[ ! -x "$uv_bin" ]]; then
                bootstrap_python=python3
                if [[ -x "$ROMAN_ROOT/venv/bin/python" ]]; then
                    bootstrap_python="$ROMAN_ROOT/venv/bin/python"
                fi
                "$bootstrap_python" -m pip install --target "$ROMAN_ROOT/bootstrap" 'uv>=0.6'
            fi
        fi
        "$uv_bin" venv --python 3.12 --seed "$venv"
    fi
    export ROMAN_PYTHON="$venv/bin/python"
    "$ROMAN_PYTHON" -m pip install --upgrade 'pip>=24'
    "$ROMAN_PYTHON" -m pip install -r requirements-coadds.txt
fi
if ! compatible_python "$ROMAN_PYTHON"; then
    echo "Roman needs Python >=3.11. Set ROMAN_PYTHON to a compatible environment." >&2
    exit 1
fi
prepare_coadds() {
    "$ROMAN_PYTHON" -c 'import sys, astroquery, roman_datamodels
from astroquery.mast import MastMissions
from packaging.version import Version
print("Python", sys.version.split()[0], "astroquery", astroquery.__version__, "roman_datamodels", roman_datamodels.__version__)
if Version(astroquery.__version__) < Version("0.4.12") or not MastMissions(mission="roman_wfi").get_dataset_kwd():
    raise SystemExit("Install astroquery >=0.4.12 for Roman WFI support")'
    echo "$ROMAN_PYTHON" > "$ROMAN_ROOT/python-path.txt"
    "$ROMAN_PYTHON" -m unittest -bq test_mosaics
    local action=plan
    if [[ "${ROMAN_PREFETCH:-0}" == 1 && "${ROMAN_PLAN_ONLY:-0}" != 1 ]]; then action=prefetch; fi
    "$ROMAN_PYTHON" mosaics.py "$action" "$ROMAN_ROOT" --preset "$ROMAN_PRESET" \
        --pilot "$ROMAN_PILOT" --jobs "$ROMAN_JOBS"
}

if [[ "$output" != hats-only ]]; then prepare_coadds; fi
if [[ "${ROMAN_PLAN_ONLY:-0}" == 1 ]]; then exit 0; fi
if [[ "$output" != hdf5 ]]; then
    # Keep the MMU writer's pinned Arrow/Dask stack separate from Roman calibration.
    if [[ -z "${ROMAN_HATS_PYTHON:-}" ]]; then
        hats_env="$ROMAN_ROOT/hats-venv"
        if [[ ! -x "$hats_env/bin/python" ]]; then
            "$ROMAN_PYTHON" -m venv "$hats_env"
        fi
        export ROMAN_HATS_PYTHON="$hats_env/bin/python"
        "$ROMAN_HATS_PYTHON" -m pip install --upgrade 'pip>=24'
        "$ROMAN_HATS_PYTHON" -m pip install -r requirements-hats.txt
    fi
    PYTHONPATH="$PWD/../..${PYTHONPATH:+:$PYTHONPATH}" "$ROMAN_HATS_PYTHON" -c \
        'import build_parent_sample_hats, mmu.hats_import, lsdb'
    echo "$ROMAN_HATS_PYTHON" > "$ROMAN_ROOT/hats-python-path.txt"
fi

dependency=()
if [[ "$output" != hats-only ]]; then
    if [[ "$WANDB_MODE" == online && -t 0 && -z "${WANDB_API_KEY:-}" ]]; then
        "$ROMAN_PYTHON" -m wandb login
    fi
    job=$(sbatch --parsable --job-name=roman-l3 --chdir="$PWD" --export=ALL \
        --cpus-per-task="$ROMAN_JOBS" --mem-per-cpu=5G --time=24:00:00 \
        --output="$ROMAN_ROOT/logs/coadds-%j.log" "$@" coadds.slurm)
    echo "Roman L3/L4 extraction job ${job%%;*}"
    dependency=(--dependency="afterok:${job%%;*}" --kill-on-invalid-dep=yes)
fi
if [[ "$output" != hdf5 ]]; then
    sbatch --job-name=roman-hats --chdir="$PWD" --export=ALL \
        --cpus-per-task="${ROMAN_HATS_JOBS:-4}" --mem=64G --time=24:00:00 \
        --output="$ROMAN_ROOT/logs/hats-%j.log" "$@" "${dependency[@]}" hats.slurm
    echo "Roman HATS collection -> $ROMAN_ROOT/hats/roman_wfi"
fi
