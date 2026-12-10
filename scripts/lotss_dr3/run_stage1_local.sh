#!/usr/bin/env bash
# Resilient local parallel Stage 1 runner for single-node HPC machines (e.g. astroai01).
# Runs xargs -P WORKERS with automatic retry sweeps until all manifest tiles have .done markers.
set -euo pipefail

MANIFEST="${1:?Usage: run_stage1_local.sh <manifest.csv> <catalog_dir> <output_dir> [workers] [tmp_dir]}"
CATALOG_DIR="${2:?Missing catalog_dir}"
OUTPUT_DIR="${3:?Missing output_dir}"
WORKERS="${4:-10}"
TMP_DIR="${5:-/tmp}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
PYTHON="${PYTHON:-${REPO_ROOT}/.venv/bin/python}"

mkdir -p "${OUTPUT_DIR}" "${OUTPUT_DIR}/logs"
TOTAL_TILES=$(( $(wc -l < "${MANIFEST}") - 1 ))
echo "Stage 1: ${TOTAL_TILES} tiles in ${MANIFEST} -> ${OUTPUT_DIR} (workers=${WORKERS}, tmp=${TMP_DIR})"

for attempt in 1 2 3 4; do
    DONE_COUNT=$(find "${OUTPUT_DIR}" -maxdepth 1 -name 'HP-*.done' | wc -l)
    if [ "${DONE_COUNT}" -ge "${TOTAL_TILES}" ]; then
        echo "All ${TOTAL_TILES} tiles complete!"
        exit 0
    fi
    echo "=== Pass ${attempt}: ${DONE_COUNT}/${TOTAL_TILES} done; launching remaining tiles ==="
    # Collect only incomplete 1-based tile indices so retries don't even spawn Python for finished tiles.
    "${PYTHON}" - "${MANIFEST}" "${OUTPUT_DIR}" <<'PY' \
    | xargs -r -P "${WORKERS}" -I{} bash -c '
        idx="$1"
        if ! "'"${PYTHON}"'" "'"${SCRIPT_DIR}"'/extract_tile.py" \
            --tile-index "${idx}" \
            --manifest "'"${MANIFEST}"'" \
            --catalog-dir "'"${CATALOG_DIR}"'" \
            --output-dir "'"${OUTPUT_DIR}"'" \
            --tmp-dir "'"${TMP_DIR}"'" \
            >> "'"${OUTPUT_DIR}"'/logs/tile_${idx}.log" 2>&1; then
            echo "FAILED tile_index=${idx} (see '"${OUTPUT_DIR}"'/logs/tile_${idx}.log)" >&2
        fi
    ' _ {}
import csv, pathlib, sys
manifest, out_dir = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
with open(manifest, newline="") as f:
    for idx, row in enumerate(csv.DictReader(f), start=1):
        hp = int(row["healpix"])
        if not (out_dir / f"HP-{hp}.done").exists():
            print(idx)
PY
    DONE_COUNT=$(find "${OUTPUT_DIR}" -maxdepth 1 -name 'HP-*.done' | wc -l)
    echo "=== End of pass ${attempt}: ${DONE_COUNT}/${TOTAL_TILES} done ==="
    if [ "${DONE_COUNT}" -ge "${TOTAL_TILES}" ]; then
        echo "All ${TOTAL_TILES} tiles complete!"
        exit 0
    fi
    sleep 15
done

DONE_COUNT=$(find "${OUTPUT_DIR}" -maxdepth 1 -name 'HP-*.done' | wc -l)
echo "ERROR: Only ${DONE_COUNT}/${TOTAL_TILES} tiles completed after 4 passes." >&2
exit 1
