"""Build and inspect Roman WFI cutouts on a shared Linux filesystem."""

import argparse
import csv
import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from pathlib import Path

from archive import BANDS, PRESETS, fetch, plan
from cutouts import SIDE, write_shard


@contextmanager
def locked(path):
    import fcntl

    with path.open("a") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        yield


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def run(args, rows):
    import roman_datamodels as rdm

    root = args.root
    shards = root / "shards"
    shards.mkdir(exist_ok=True)
    signature = {
        "catalog": digest(args.catalog) if args.catalog else None,
        "bits": args.bits,
        "code": {
            n: digest(Path(__file__).with_name(n))
            for n in ("roman.py", "archive.py", "cutouts.py")
        },
    }
    with locked(root / "settings.lock"):
        settings = root / "settings.json"
        if settings.exists() and json.loads(settings.read_text()) != signature:
            raise ValueError(
                "Catalog, mask or source revision changed. Use a new run root."
            )
        with tempfile.NamedTemporaryFile(mode="w", dir=root, delete=False) as f:
            json.dump(signature, f)
        os.replace(f.name, settings)
    for row in rows:
        out = shards / Path(row["name"]).stem
        with locked(shards / (out.name + ".lock")):
            if out.exists():
                done = json.loads((out / "metadata.json").read_text())
                if done["parent"] != row or done["signature"] != signature:
                    raise ValueError(f"Incompatible existing shard {out}")
                continue
            path = fetch(row, root / "raw")
            with tempfile.TemporaryDirectory(dir=shards) as tmp:
                stage = Path(tmp) / "shard"
                stage.mkdir()
                with rdm.open(str(path)) as model:
                    write_shard(model, row, stage, args.catalog, args.bits, signature)
                os.rename(stage, out)
            print(out, flush=True)


def coverage(root, rows):
    """One row per catalog galaxy, irrespective of which filters it has."""
    settings = json.loads((root / "settings.json").read_text())
    if not settings["catalog"]:
        raise ValueError(
            "Unique galaxy coverage requires a shared galaxy catalog; SEP IDs are per exposure."
        )
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        db = sqlite3.connect(str(Path(tmp) / "objects.sqlite"))
        db.execute(
            "CREATE TABLE galaxy(id TEXT PRIMARY KEY, bands INTEGER, appearances INTEGER)"
        )
        missing = 0
        for row in rows:
            shard = root / "shards" / Path(row["name"]).stem
            if not shard.exists():
                missing += 1
                continue
            bit = 1 << BANDS.index(row["band"])
            with (shard / "index.csv").open(encoding="utf-8") as f:
                db.executemany(
                    """INSERT INTO galaxy VALUES (?,?,1)
                    ON CONFLICT(id) DO UPDATE SET bands=bands|excluded.bands,
                    appearances=appearances+1""",
                    (
                        (r["object_id"], bit)
                        for r in csv.DictReader(f)
                        if int(r["center_valid"])
                    ),
                )
            db.commit()
        name = "galaxy_coverage.partial.csv" if missing else "galaxy_coverage.csv"
        result = Path(tmp) / name
        with result.open("w", newline="", encoding="utf-8") as f:
            out = csv.writer(f)
            out.writerow(["object_id", *BANDS, "n_filters", "n_appearances"])
            for obj, mask, n in db.execute("SELECT * FROM galaxy ORDER BY id"):
                out.writerow(
                    [
                        obj,
                        *[int(bool(mask & (1 << i))) for i in range(len(BANDS))],
                        mask.bit_count(),
                        n,
                    ]
                )
        total, complete = db.execute(
            "SELECT count(*),count(CASE WHEN bands=255 THEN 1 END) FROM galaxy"
        ).fetchone()
        db.close()
        os.replace(result, root / name)
        print(
            f"{total} distinct catalog galaxies with usable center; {complete} with eight filters; {missing} pending shards."
        )


def main():
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["plan", "fetch", "work", "estimate", "coverage"])
    p.add_argument("root", type=Path)
    p.add_argument("--preset", choices=PRESETS, default="galaxy-fields")
    p.add_argument("--pilot", type=int, default=0)
    p.add_argument(
        "--catalog",
        type=Path,
        help="CSV object_id,ra,dec; use a galaxy-selected catalog for galaxy counts",
    )
    p.add_argument("--bits", type=lambda s: int(s, 0), default=3)
    p.add_argument("--index", type=int, default=0)
    p.add_argument("--stride", type=int, default=1)
    p.add_argument("--stamps", type=int, default=10000)
    a = p.parse_args()
    if (
        min(a.stamps, a.pilot, a.index, a.bits) < 0
        or a.stride < 1
        or a.bits > 0xFFFFFFFF
    ):
        p.error("Invalid count, mask or stride")
    if a.command == "plan":
        plan(a.root, a.preset, a.pilot)
        return
    rows = json.loads((a.root / "manifest.json").read_text())
    if a.command == "work":
        run(a, rows[a.index :: a.stride])
    elif a.command == "fetch":
        for row in rows:
            fetch(row, a.root / "raw")
    elif a.command == "coverage":
        coverage(a.root, rows)
    else:
        counts = [
            json.loads(p.read_text())["count"]
            for p in (a.root / "shards").glob("*/metadata.json")
        ]
        print(
            f"{len(rows)} planned L2 files: {sum(r['size'] for r in rows) / 1e9:.3f} GB; {len(counts)} completed"
        )
        print(
            f"{sum(counts):,} extracted appearances; {a.stamps:,} appearances require {a.stamps * SIDE**2 * 12 / 1e9:.3f} GB + metadata"
        )


if __name__ == "__main__":
    main()
