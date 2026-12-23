"""Slurm stages for the catalogue-selected, multiband MMU build."""

import argparse
import hashlib
import itertools
import json
import os
import sqlite3
import tempfile
from collections import Counter, OrderedDict
from contextlib import contextmanager
from pathlib import Path

import h5py
import numpy as np
from astropy.coordinates import Latitude, Longitude
from cdshealpix import lonlat_to_healpix
from coadd import SCALE, SIDE, append, extract
from filelock import FileLock
from galaxies import catalog

BANDS = ("F062", "F087", "F106", "F129", "F146", "F158", "F184", "F213")
CHUNK = 256


@contextmanager
def stage(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=path.parent) as tmp:
        pending = Path(tmp) / path.name
        yield pending
        os.replace(pending, path)


def setup(root, preset, pilot, bits):
    from archive import plan

    if bits < 0 or bits > 0xFFFFFFFF or pilot < 0:
        raise ValueError("Invalid pilot or DQ bits")
    root.mkdir(exist_ok=True, parents=True)
    config = {"preset": preset, "pilot": pilot, "bits": bits, "code": {}}
    for name in ("auto.py", "archive.py", "coadd.py", "galaxies.py"):
        config["code"][name] = hashlib.sha256(
            Path(__file__).with_name(name).read_bytes()
        ).hexdigest()
    with FileLock(root / "auto.lock"):
        path = root / "auto.json"
        if path.exists() and json.loads(path.read_text()) != config:
            raise ValueError("Configuration changed. Use a fresh ROMAN_ROOT.")
        if not path.exists():
            if (root / "manifest.json").exists():
                raise ValueError("Use a separate root for full-auto mode.")
            with stage(path) as pending:
                pending.write_text(json.dumps(config))
        if not (root / "manifest.json").exists():
            plan(root, preset, pilot)
    rows = json.loads((root / "manifest.json").read_text())
    print(
        f"{len(rows)} L2 products, {sum(r['size'] for r in rows) / 1e9:.3f} GB",
        flush=True,
    )


def part(root, row):
    return root / "projected" / (row["name"] + ".h5")


def work(root, rows, bits):
    import roman_datamodels as rdm
    from archive import fetch

    for row in rows:
        path = part(root, row)
        path.parent.mkdir(exist_ok=True)
        with FileLock(path.with_suffix(".lock")):
            if path.exists():
                continue
            with rdm.open(str(fetch(row, root / "raw"))) as model:
                objs = catalog(root, model.meta.wcs, model.data.shape)
                with stage(path) as pending:
                    extract(model, row["band"], objs, pending, bits)
            print(row["name"], flush=True)


def index(root, rows):
    with stage(root / "index.sqlite") as pending:
        db = sqlite3.connect(pending)
        try:
            db.executescript("""
                CREATE TABLE appearance(hp INTEGER,id INTEGER,file INTEGER,pos INTEGER,center INTEGER);
                CREATE TABLE batch(k INTEGER PRIMARY KEY,hp INTEGER,first INTEGER,last INTEGER,
                                   seq INTEGER,total INTEGER);
            """)
            for file, row in enumerate(rows):
                with h5py.File(part(root, row), "r") as h:
                    if h.attrs["band"] != row["band"]:
                        raise ValueError("Mismatched projected exposure")
                    if "id" not in h:
                        continue
                    hp = lonlat_to_healpix(
                        Longitude(h["ra"][:], unit="deg"),
                        Latitude(h["dec"][:], unit="deg"),
                        depth=4,
                    )
                    db.executemany(
                        "INSERT INTO appearance VALUES (?,?,?,?,?)",
                        (
                            (int(p), int(i), file, j, int(c))
                            for j, (p, i, c) in enumerate(
                                zip(hp, h["id"][:], h["center"][:])
                            )
                        ),
                    )
            db.execute("CREATE INDEX loc ON appearance(hp,id)")
            cursor = db.execute(
                "SELECT hp,id FROM appearance GROUP BY hp,id HAVING MAX(center)=1 ORDER BY hp,id"
            )
            k = 0
            count = 0
            for hp, group in itertools.groupby(cursor, lambda r: r[0]):
                ranges = []
                while ids := list(itertools.islice(group, CHUNK)):
                    ranges.append((ids[0][1], ids[-1][1]))
                    count += len(ids)
                for seq, (first, last) in enumerate(ranges, 1):
                    db.execute(
                        "INSERT INTO batch VALUES (?,?,?,?,?,?)",
                        (k, hp, first, last, seq, len(ranges)),
                    )
                    k += 1
            db.commit()
            payload = count * len(BANDS) * SIDE**2 * 9
            print(
                f"{count:,} galaxies; {k:,} output files; {payload / 1e9:.3f} GB "
                "of image, ivar and mask arrays before compression.",
                flush=True,
            )
        finally:
            db.close()


class Readers(OrderedDict):
    def get_file(self, path):
        if path not in self:
            if len(self) >= 24:
                self.popitem(last=False)[1].close()
            self[path] = h5py.File(path, "r")
        self.move_to_end(path)
        return self[path]

    def close(self):
        for h in self.values():
            h.close()


def combine(root, rows, group, files, hp, ident):
    shape = (len(BANDS), SIDE, SIDE)
    numerator, weights = np.zeros(shape), np.zeros(shape)
    exposures = np.zeros(len(BANDS), dtype="i4")
    for _, file, pos in group:
        row = rows[file]
        h = files.get_file(part(root, row))
        ra, dec = h["ra"][pos], h["dec"][pos]
        b = BANDS.index(row["band"])
        w = h["ivar"][pos].astype("f8")
        numerator[b] += w * h["flux"][pos]
        weights[b] += w
        exposures[b] += 1
    present = (weights[:, 79:81, 79:81] > 0).any(axis=(1, 2))
    if not present.any():
        return None
    # Keep valid edge pixels even when the central aperture is masked in a band.
    valid = weights > 0
    flux = np.divide(numerator, weights, out=numerator, where=valid)
    if weights.max() > np.finfo("f4").max:
        raise OverflowError("Coadd inverse variance exceeds float32 range")
    band_mask = valid.any(axis=(1, 2))
    return {
        "object_id": np.array(f"LS-{ident}", dtype="S24"),
        "ra": ra,
        "dec": dec,
        "healpix": hp,
        "image_band": np.array(BANDS, dtype="S4"),
        "image_array": flux.astype("f4"),
        "image_ivar": weights.astype("f4"),
        "image_mask": ~valid,
        "band_present": band_mask,
        "center_covered": present,
        "n_filters": np.uint8(band_mask.sum()),
        "n_exposures": exposures,
        "image_scale": np.full(len(BANDS), SCALE, "f4"),
        "image_zeropoint": np.full(len(BANDS), 31.4, "f4"),
    }


def destination(root, hp, seq, total):
    return root / "mmu" / f"healpix={hp}" / f"{seq:05d}-of-{total:05d}.hdf5"


def reduce(root, rows, task, stride):
    db = sqlite3.connect(root / "index.sqlite")
    files = Readers()
    try:
        for _, hp, first, last, seq, total in db.execute(
            "SELECT * FROM batch WHERE k % ? = ?", (stride, task)
        ):
            path = destination(root, hp, seq, total)
            path.parent.mkdir(parents=True, exist_ok=True)
            with FileLock(path.with_suffix(".lock")):
                if path.exists():
                    continue
                with stage(path) as pending, h5py.File(pending, "w") as out:
                    out.attrs.update(
                        flux_unit="nJy/pixel",
                        ivar_unit="nJy^-2",
                        scale_arcsec=SCALE,
                        zp_ab=31.4,
                        wcs="ICRS TAN",
                        crpix=[80.5, 80.5],
                        cdelt=[-SCALE / 3600, SCALE / 3600],
                        image_mask_true="invalid",
                        catalog="ls_dr10.tractor",
                        background_subtracted=False,
                    )
                    entries = db.execute(
                        """SELECT id,file,pos FROM appearance
                        WHERE hp=? AND id BETWEEN ? AND ? ORDER BY id,file""",
                        (hp, first, last),
                    )
                    for ident, group in itertools.groupby(entries, lambda r: r[0]):
                        record = combine(root, rows, group, files, hp, ident)
                        if record is not None:
                            append(out, record)
                    if "object_id" not in out:
                        out.attrs["empty"] = True
    finally:
        files.close()
        db.close()


def report(root, rows):
    counts, band_counts = Counter(), Counter()
    size = 0
    db = sqlite3.connect(root / "index.sqlite")
    try:
        for hp, seq, total in db.execute("SELECT hp,seq,total FROM batch"):
            path = destination(root, hp, seq, total)
            with h5py.File(path, "r") as h:
                if "n_filters" in h:
                    counts.update(map(int, h["n_filters"][:]))
                    band_counts.update(
                        dict(zip(BANDS, map(int, h["band_present"][:].sum(axis=0))))
                    )
            size += path.stat().st_size
    finally:
        db.close()
    info = {
        "galaxies": sum(counts.values()),
        "by_n_filters": counts,
        "by_band": band_counts,
        "input_bytes": sum(r["size"] for r in rows),
        "mmu_hdf5_bytes": size,
    }
    with stage(root / "summary.json") as pending:
        pending.write_text(json.dumps(info, indent=2))
    print(json.dumps(info, indent=2))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("command", choices=["setup", "work", "index", "reduce", "report"])
    p.add_argument("root", type=Path)
    p.add_argument("--preset", default="all-curated")
    p.add_argument("--pilot", type=int, default=0)
    p.add_argument("--bits", type=lambda s: int(s, 0), default=3)
    p.add_argument("--task", type=int, default=0)
    p.add_argument("--stride", type=int, default=1)
    a = p.parse_args()
    if a.command == "setup":
        setup(a.root, a.preset, a.pilot, a.bits)
        return
    rows = json.loads((a.root / "manifest.json").read_text())
    if a.command == "work":
        bits = json.loads((a.root / "auto.json").read_text())["bits"]
        work(a.root, rows[a.task :: a.stride], bits)
    elif a.command == "index":
        index(a.root, rows)
    elif a.command == "reduce":
        reduce(a.root, rows, a.task, a.stride)
    else:
        report(a.root, rows)


if __name__ == "__main__":
    main()
