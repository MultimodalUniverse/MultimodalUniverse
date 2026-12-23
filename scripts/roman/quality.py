"""Audit an existing Roman manifest, count L4 candidates, then optionally cut selected L3 tiles."""

import argparse
import hashlib
import json
import multiprocessing as mp
import os
import sqlite3
import tempfile
from collections import Counter, defaultdict
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path

import h5py
import mosaic_images as images
import numpy as np
from archive import fetch, visit_lists
from astropy.coordinates import Latitude, Longitude
from auto import Readers, destination, part, stage
from cdshealpix import lonlat_to_healpix
from coadd import append
from filelock import FileLock
from mosaic_qa import Report
from mosaics import tracking
from skycell import match, read_catalog

FIELDS = {
    "01061": "Abell 3128",
    "01060": "Fornax A",
    "01049": "COSMOS",
    "01089": "NGC 1433",
    "01084": "PFAC deep",
}
LATE_VISITS = {"H": "2026-11-16", "O": "2026-11-06"}
CUTS = (5, 10, 20, 30, 50, 100)
POOL = mp.get_context("spawn")


def cached(raw, product):
    path = raw / product["name"]
    return path.is_file() and path.stat().st_size == product["size"]


@contextmanager
def temporary_product(raw, product):
    if cached(raw, product):
        yield raw / product["name"]
        return
    scratch = os.getenv("SLURM_TMPDIR") or os.getenv("TMPDIR") or "/tmp"
    with tempfile.TemporaryDirectory(dir=scratch) as tmp:
        yield fetch(product, Path(tmp))


def select_fields(rows):
    # PID 1089 also observed NGC 300. Use both the curated group and the
    # observation date to exclude the focus excursion and early PFAC visits.
    dated = {
        r["visit"]
        for r in rows
        if r["dataset"] in LATE_VISITS and r["visit"][:5] in FIELDS
    }
    dates = visit_lists("galaxy-fields") if dated else {}
    if dated - dates.keys():
        raise ValueError("Selected visits missing from the current RDox visit lists")
    selected = []
    for row in rows:
        pid, group = row["visit"][:5], row["dataset"]
        if (group, pid) in {("F", "01061"), ("F", "01060"), ("G", "01049")}:
            selected.append(row)
        elif (group, pid) in {("H", "01089"), ("O", "01084")}:
            code, date = dates[row["visit"]]
            if code == group and date >= LATE_VISITS[group]:
                selected.append(row)
    return selected


def inventory(source):
    rows = json.loads((source / "mosaics.json").read_text())["rows"]
    stats = defaultdict(Counter)
    cells = defaultdict(set)
    for row in rows:
        key = (row["dataset"], row["visit"][:5])
        stats[key]["l3"] += row["size"]
        stats[key]["files"] += 1
        stats[key]["l4"] += (row["catalog"] or {}).get("size", 0)
        cells[key].add(row["cell"])
    print("Group PID   L3_files   skycells     L3_GB    L4_GB")
    for key, s in sorted(stats.items(), key=lambda x: -x[1]["l3"]):
        print(
            f"{key[0]:5} {key[1]} {s['files']:9} {len(cells[key]):9} "
            f"{s['l3'] / 1e9:9.2f} {s['l4'] / 1e9:8.2f}  {FIELDS.get(key[1], '')}"
        )
    selected = select_fields(rows)
    if not selected:
        raise ValueError("No matching extragalactic visits in the provided inventory")
    return selected


def catalog_chunk(task):
    raw, i, row = task
    with temporary_product(raw, row["catalog"]) as path:
        data = read_catalog(path, row["band"], i)
        if len(data) and (
            np.all(data["flags"] == -1) or not np.isfinite(data["snr"]).any()
        ):
            import pyarrow.parquet as pq

            names = {name.lower() for name in pq.read_schema(path).names}
            band = row["band"].lower()
            if "image_flags" not in names or not any(
                {f"{prefix}_flux", f"{prefix}_flux_err"} <= names
                for prefix in ("kron", f"kron_{band}")
            ):
                raise ValueError(
                    f"{path.name}: need image_flags and Kron flux/error for this selection"
                )
        return data[
            (data["flags"] == 0) & np.isfinite(data["snr"]) & (data["snr"] >= min(CUTS))
        ]


def count(raw, root, rows, jobs, limit):
    tasks = [(raw, i, r) for i, r in enumerate(rows) if r["catalog"]]
    if not tasks:
        raise ValueError("No L4 catalogs for these programs")
    missing = sum(
        r["catalog"]["size"] for _, _, r in tasks if not cached(raw, r["catalog"])
    )
    print(
        f"Uncached L4: {missing / 1e9:.2f} GB. This step requests zero L3 images.",
        flush=True,
    )
    if missing > limit * 1e9:
        raise ValueError(
            "L4 inventory exceeds --max-catalog-gb. Check the inventory first."
        )
    with POOL.Pool(min(jobs, len(tasks))) as pool:
        parts = []
        for n, chunk in enumerate(pool.imap_unordered(catalog_chunk, tasks), 1):
            parts.append(chunk)
            if n % 50 == 0:
                print(f"L4 catalogs {n}/{len(tasks)}", flush=True)
    all_detections = np.concatenate(parts)
    del parts
    if not len(all_detections):
        raise ValueError("No clean extended L4 detections at Kron S/N >= 5")
    parents = match(all_detections)
    # Clean detections are matched in descending S/N. The anchor holds the
    # best S/N in the group. Counts refer to any single visit and band.
    programs = np.array([r["visit"][:5] for r in rows])[parents["file"]]
    result = {
        "l4_bytes_uncached": missing,
        "catalogs": len(tasks),
        "l3_files_planned": len(rows),
        "l3_bytes_planned": sum(r["size"] for r in rows),
        "counts": {},
    }
    for snr in CUTS:
        keep = parents["snr"] >= snr
        n = int(keep.sum())
        result["counts"][str(snr)] = {
            "unique": n,
            "cube_GB_uncompressed": n * 8 * 160**2 * 9 / 1e9,
            "fields": {
                name: int(np.sum(keep & (programs == pid)))
                for pid, name in FIELDS.items()
            },
        }
    with stage(root / "quality-parents.npy") as path:
        np.save(path, parents)
    with stage(root / "census.json") as path:
        path.write_text(json.dumps(result, indent=2))
    print(json.dumps(result, indent=2), flush=True)


def process_cell(task):
    """Project a single owner skycell, using node scratch for all visit-level data."""
    root, raw, cell, seq, total, pairs, indices = task
    marker = root / "tiles" / f"{cell}.json"
    if marker.is_file():
        outputs = json.loads(marker.read_text())
        if all((root / p).is_file() for p in outputs):
            return outputs
    parents = np.load(root / "parents.npy", mmap_mode="r")[indices]
    hp = lonlat_to_healpix(
        Longitude(parents["ra"], unit="deg"),
        Latitude(parents["dec"], unit="deg"),
        depth=4,
    )
    import roman_datamodels as rdm

    scratch = os.getenv("SLURM_TMPDIR") or os.getenv("TMPDIR") or "/tmp"
    with tempfile.TemporaryDirectory(dir=scratch) as temp:
        tmp = Path(temp)
        np.save(tmp / "coords.npy", parents)
        images.init_sources(tmp / "coords.npy")
        (tmp / "projected").mkdir()
        appearances = defaultdict(list)
        inputs = dict(pairs)
        for file, row in pairs:
            with (
                temporary_product(raw, row) as path,
                rdm.open(str(path)) as model,
                h5py.File(part(tmp, row), "w") as out,
            ):
                images.project(model, row, out)
                if "id" in out:
                    for pos, j in enumerate(out["id"][:]):
                        appearances[j].append((j, file, pos))
        writers = {}
        outputs = []
        with ExitStack() as stack, closing(Readers()) as readers:
            for j, entries in appearances.items():
                pixel = int(hp[j])
                item = images.merge_object(
                    tmp, inputs, readers, entries, pixel, int(indices[j]), parents[j]
                )
                if item is None:
                    continue
                if pixel not in writers:
                    path = destination(root, pixel, seq, total)
                    out = stack.enter_context(
                        h5py.File(stack.enter_context(stage(path)), "w")
                    )
                    out.attrs.update(
                        image_mask_true="invalid",
                        flux_unit="nJy/pixel",
                        ivar_unit="nJy^-2",
                        scale_arcsec=images.SCALE,
                        zp_ab=images.ZP,
                        wcs="ICRS TAN",
                        crpix=[80.5, 80.5],
                        cdelt=[-images.SCALE / 3600, images.SCALE / 3600],
                        aperture_radius_arcsec=images.RADIUS,
                        background_subtracted=False,
                    )
                    outputs.append(str(path.relative_to(root)))
                    writers[pixel] = out
                append(writers[pixel], item)
        del images.parents, images.tree
    with stage(marker) as path:
        path.write_text(json.dumps(outputs))
    return outputs


def extract(args, root, raw, rows):
    if not (root / "census.json").is_file():
        raise ValueError("Run count first")
    if (
        not args.max_objects
        or args.max_objects < 1
        or not args.max_l3_gb
        or args.max_l3_gb <= 0
    ):
        raise ValueError("Set --max-objects and --max-l3-gb after reading census.json")
    parents = np.load(root / "quality-parents.npy")
    parents = parents[parents["snr"] >= args.snr][: args.max_objects]
    if not len(parents):
        raise ValueError("No candidates at the requested S/N")
    groups = defaultdict(list)
    for i, source in enumerate(parents):
        groups[rows[source["file"]]["cell"]].append(i)
    by_cell = defaultdict(list)
    for i, r in enumerate(rows):
        if r["cell"] in groups:
            by_cell[r["cell"]].append((i, r))
    volume = sum(
        r["size"] for pairs in by_cell.values() for _, r in pairs if not cached(raw, r)
    )
    print(
        f"{len(parents)} parents, {len(groups)} tiles, {volume / 1e9:.2f} GB uncached L3",
        flush=True,
    )
    if volume > args.max_l3_gb * 1e9:
        raise ValueError(
            "L3 input volume exceeds --max-l3-gb. No image download started."
        )
    config = {
        "snr": args.snr,
        "max_objects": args.max_objects,
        "selection": "Roman clean L4 Kron",
        "parent_digest": hashlib.sha256(parents.tobytes()).hexdigest(),
    }
    manifest = root / "mosaics.json"
    if manifest.exists() and json.loads(manifest.read_text())["config"] != config:
        raise ValueError("Changed extraction settings. Use a fresh output directory.")
    with stage(manifest) as path:
        path.write_text(json.dumps({"config": config, "rows": rows}))
    with stage(root / "parents.npy") as path:
        np.save(path, parents)
    tasks = [
        (root, raw, cell, i, len(groups), by_cell[cell], np.asarray(groups[cell]))
        for i, cell in enumerate(sorted(groups), 1)
    ]
    with tracking(root, config) as run:
        report = Report(root, run)
        batches = []
        with POOL.Pool(min(args.jobs, len(tasks))) as pool:
            for n, files in enumerate(pool.imap_unordered(process_cell, tasks), 1):
                for rel in files:
                    path = root / rel
                    hp = int(path.parent.name.split("=")[1])
                    seq, total = map(int, path.stem.split("-of-"))
                    batches.append((hp, seq, total))
                    report.consume(path)
                if report.total and (n == 1 or n % 10 == 0 or n == len(tasks)):
                    report.progress(n, len(tasks))
                print(
                    f"Tile {n}/{len(tasks)}, {report.total} usable candidates",
                    flush=True,
                )
        if not report.total:
            raise ValueError("No usable cutouts")
        with (
            stage(root / "index.sqlite") as dbpath,
            closing(sqlite3.connect(dbpath)) as db,
        ):
            db.execute(
                "CREATE TABLE batch(k INTEGER PRIMARY KEY,hp INTEGER,seq INTEGER,total INTEGER)"
            )
            db.executemany(
                "INSERT INTO batch(hp,seq,total) VALUES (?,?,?)", sorted(batches)
            )
            db.commit()
        report.finish(
            {
                "l4_selection_snr": args.snr,
                "selected_objects": len(parents),
                "l3_uncached_bytes": volume,
            }
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["inventory", "count", "cutouts"])
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--jobs", type=int, default=3)
    parser.add_argument("--snr", type=int, choices=CUTS, default=10)
    parser.add_argument("--max-objects", type=int)
    parser.add_argument("--max-l3-gb", type=int)
    parser.add_argument("--max-catalog-gb", type=int, default=25)
    args = parser.parse_args()
    source, root = args.source.resolve(), args.output.resolve()
    if source == root or args.jobs <= 0 or args.max_catalog_gb < 0:
        parser.error(
            "Use a separate output path, positive jobs and a nonnegative transfer budget"
        )
    selection = root / "selection.json"
    rows = (
        json.loads(selection.read_text())
        if selection.is_file() and args.command != "inventory"
        else inventory(source)
    )
    raw = source / "raw"
    if args.command == "inventory":
        print(
            f"Selected {len(rows)} L3 files: {sum(r['size'] for r in rows) / 1e9:.2f} GB"
        )
        print(
            f"Selected L4: {sum((r['catalog'] or {}).get('size', 0) for r in rows) / 1e9:.2f} GB"
        )
        return
    root.mkdir(exist_ok=True, parents=True)
    with FileLock(root / "mosaic.lock", timeout=0):
        if not selection.exists():
            if (root / "mosaics.json").exists() or (root / "mmu").exists():
                raise ValueError("Choose a fresh quality output directory")
            with stage(selection) as path:
                path.write_text(json.dumps(rows))
        if args.command == "count":
            if (root / "census.json").exists():
                print((root / "census.json").read_text())
            else:
                count(raw, root, rows, args.jobs, args.max_catalog_gb)
        else:
            extract(args, root, raw, rows)


if __name__ == "__main__":
    main()
