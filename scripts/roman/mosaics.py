"""Roman-only commissioning workflow. One controller owns the W&B run."""

import argparse
import hashlib
import json
import multiprocessing as mp
import os
import sqlite3
from collections import Counter
from contextlib import closing, nullcontext
from pathlib import Path

import numpy as np
from archive import PRESETS, fetch
from auto import index, stage
from filelock import FileLock
from mosaic_images import (
    RADIUS,
    SCALE,
    init_batches,
    init_sources,
    project_file,
    write_batch,
)
from mosaic_qa import DEPTH, SNR, Report, preview_tile
from skycell import MATCH_ARCSEC, candidates, discover, match

POOL = mp.get_context("spawn")


def setup(root, preset, pilot):
    config = {
        "preset": preset,
        "pilot_cells": pilot,
        "scale_arcsec": SCALE,
        "aperture_radius_arcsec": RADIUS,
        "match_arcsec": MATCH_ARCSEC,
        "snr_cuts": SNR.tolist(),
        "depth_cuts": DEPTH.tolist(),
    }
    code = [
        "archive.py",
        "auto.py",
        "coadd.py",
        "skycell.py",
        "mosaics.py",
        "mosaic_images.py",
        "mosaic_qa.py",
    ]
    config["revision"] = hashlib.sha256(
        b"".join(Path(__file__).with_name(k).read_bytes() for k in code)
    ).hexdigest()
    manifest = root / "mosaics.json"
    if (root / "manifest.json").exists():
        raise ValueError("Choose a fresh ROMAN_ROOT for the L3 workflow")
    if manifest.exists():
        data = json.loads(manifest.read_text())
        if data["config"] != config:
            raise ValueError("Selection or code changed. Choose a new ROMAN_ROOT.")
    else:
        rows, missing = discover(preset, pilot)
        data = {"config": config, "rows": rows, "visits_without_selected_l3": missing}
        with stage(manifest) as tmp:
            tmp.write_text(json.dumps(data, indent=2))
    rows = data["rows"]
    sizes = {
        "l3_bytes": sum(r["size"] for r in rows),
        "l4_bytes": sum(r["catalog"]["size"] for r in rows if r["catalog"]),
    }
    print(
        f"{len(rows)} L3 coadds, {sum(bool(r['catalog']) for r in rows)} L4 catalogs, "
        f"{sum(sizes.values()) / 1e9:.2f} GB. By band: {dict(Counter(r['band'] for r in rows))}",
        flush=True,
    )
    print(
        f"Visits outside the selection or without L3: {len(data['visits_without_selected_l3'])}",
        flush=True,
    )
    return rows, config, sizes


def get_product(args):
    root, product = args
    fetch(product, root / "raw")


def progress(run, name, n, total):
    if n == 1 or n == total or n % max(10, total // 100) == 0:
        print(f"{name} {n}/{total}", flush=True)
        if run:
            run.log({f"progress/{name}": n, f"progress/{name}_fraction": n / total})


def build_parents(root, rows, jobs, run):
    output = root / "parents.npy"
    if not output.exists():
        tasks = [(root, i, row) for i, row in enumerate(rows) if row["catalog"]]
        with POOL.Pool(min(jobs, len(tasks))) as pool:
            chunks = []
            for n, chunk in enumerate(pool.imap_unordered(candidates, tasks), 1):
                chunks.append(chunk)
                progress(run, "catalogs", n, len(tasks))
        merged = match(np.concatenate(chunks))
        with stage(output) as tmp:
            np.save(tmp, merged)
    sources = np.load(output, mmap_mode="r")
    return {
        "extended_detections": int(sources["matches"].sum()),
        "unique_l4_candidates": len(sources),
    }


def process(root, rows, jobs, run, info):
    info.update(build_parents(root, rows, jobs, run))
    print(info, flush=True)
    if run:
        run.log(info)
    dbpath = root / "index.sqlite"
    if not dbpath.exists():
        with POOL.Pool(
            min(jobs, len(rows)),
            initializer=init_sources,
            initargs=(root / "parents.npy",),
        ) as pool:
            tasks = ((root, row) for row in rows)
            stamps = 0
            previewed = set()
            for n, (path, count) in enumerate(
                pool.imap_unordered(project_file, tasks), 1
            ):
                stamps += count
                if count and run and len(previewed) < 8:
                    preview_tile(run, path, previewed)
                progress(run, "mosaics", n, len(rows))
        print(f"{stamps:,} projected cutouts", flush=True)
        index(root, rows)
    with closing(sqlite3.connect(dbpath)) as db:
        batches = db.execute("SELECT * FROM batch ORDER BY k").fetchall()
    if not batches:
        raise RuntimeError(
            "No extended candidate has a usable center in the selected mosaics"
        )
    report = Report(root, run)
    with POOL.Pool(
        min(jobs, len(batches)), initializer=init_batches, initargs=(root, rows)
    ) as pool:
        tasks = ((root, batch) for batch in batches)
        for n, path in enumerate(pool.imap_unordered(write_batch, tasks), 1):
            report.consume(path)
            if n == 1 or n == len(batches) or n % 10 == 0:
                report.progress(n, len(batches))
                print(
                    f"MMU shards {n}/{len(batches)}, {report.total:,} candidates",
                    flush=True,
                )
    report.finish(info)


def tracking(root, config):
    mode = os.getenv("WANDB_MODE", "online")
    if mode == "disabled":
        return nullcontext(None)
    import wandb

    options = {
        "project": os.getenv("WANDB_PROJECT", "mmu-roman"),
        "dir": str(root),
        "name": os.getenv("WANDB_NAME", root.name),
        "config": config,
    }
    try:
        run = wandb.init(mode=mode, **options)
    except (wandb.Error, TimeoutError) as exc:
        if mode != "online":
            raise
        print(f"W&B unavailable ({type(exc).__name__}). Recording offline.", flush=True)
        run = wandb.init(mode="offline", **options)
    location = run.url if not run.offline else str(Path(run.dir).parent)
    (root / "tracking.txt").write_text(location + "\n")
    print("W&B", location, flush=True)
    return run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["plan", "prefetch", "run"])
    parser.add_argument("root", type=Path)
    parser.add_argument("--preset", choices=PRESETS, default="all-curated")
    parser.add_argument(
        "--pilot",
        type=int,
        default=0,
        help="Number of complete skycells; zero selects all",
    )
    parser.add_argument("--jobs", type=int, default=4)
    args = parser.parse_args()
    if args.jobs < 1 or args.pilot < 0:
        parser.error("Use positive jobs and a nonnegative pilot size")
    root = args.root.resolve()
    root.mkdir(exist_ok=True, parents=True)
    with FileLock(root / "mosaic.lock", timeout=0):
        rows, config, info = setup(root, args.preset, args.pilot)
        if args.command == "prefetch":
            tasks = [(root, p) for row in rows for p in (row["catalog"], row) if p]
            with POOL.Pool(args.jobs) as pool:
                for n, _ in enumerate(pool.imap_unordered(get_product, tasks), 1):
                    progress(None, "downloads", n, len(tasks))
        if args.command == "run":
            with tracking(root, config) as run:
                process(root, rows, args.jobs, run, info)


if __name__ == "__main__":
    main()
