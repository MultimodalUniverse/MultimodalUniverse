"""Convert a completed Roman MMU run to a validated MMU HATS collection."""

import argparse
import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import h5py
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from archive import BANDS
from auto import destination, stage
from filelock import FileLock

CATALOG = "roman_wfi"
BATCH = 4
IMAGE_SHAPE = (len(BANDS), 160, 160)
COORDS = ("object_id", "ra", "dec")


def cube(data):
    """Build the nested MMU image arrays directly from contiguous pixels."""
    if data.shape[1:] != IMAGE_SHAPE:
        raise ValueError(f"Unexpected image cube shape {data.shape}")
    values = pa.array(data.reshape(-1))
    for size in reversed(IMAGE_SHAPE):
        offsets = np.arange(len(values) // size + 1, dtype=np.int64) * size
        values = pa.LargeListArray.from_arrays(offsets, values)
    return values


def image_table(h, sl):
    bands = h["image_band"][sl]
    n = len(bands)
    if not np.all(bands == np.asarray(BANDS, dtype="S4")):
        raise ValueError(f"Unexpected Roman filter order in {h.filename}")
    flux, ivar = h["image_array"][sl], h["image_ivar"][sl]
    valid = ~h["image_mask"][sl]
    if (
        h.attrs.get("image_mask_true") != "invalid"
        or not np.array_equal(valid, ivar > 0)
        or not np.isfinite(ivar).all()
        or (ivar < 0).any()
        or not np.isfinite(flux).all()
    ):
        raise ValueError(f"Invalid Roman pixels in {h.filename}")
    covered = valid[:, :, 79:81, 79:81].any(axis=(2, 3))
    if (
        not np.array_equal(covered, h["band_present"][sl])
        or not np.array_equal(covered.sum(axis=1), h["n_filters"][sl])
        or not covered.any(axis=1).all()
    ):
        raise ValueError(f"Invalid filter coverage in {h.filename}")
    image = {
        "band": pa.array([[b.lower() for b in BANDS]] * n, type=pa.list_(pa.string())),
        "flux": cube(flux),
        "ivar": cube(ivar),
        "mask": cube(valid),
        "psf_fwhm": pa.array([[None] * len(BANDS)] * n, type=pa.list_(pa.float32())),
        "scale": pa.array(h["image_scale"][sl].tolist(), type=pa.list_(pa.float32())),
    }
    meta = {
        "flux": {"unit": "nJy/pixel"},
        "ivar": {"unit": "(nJy/pixel)^-2"},
        "mask": {"description": "True marks a valid pixel"},
        "scale": {"unit": "arcsec/pixel"},
        "psf_fwhm": {"unit": "arcsec"},
    }
    fields = [pa.field(k, v.type, metadata=meta.get(k)) for k, v in image.items()]
    columns = {
        "object_id": pa.array(h["object_id"].asstr()[sl], type=pa.string()),
        "ra": pa.array(h["ra"][sl], type=pa.float64()),
        "dec": pa.array(h["dec"][sl], type=pa.float64()),
        "image": pa.StructArray.from_arrays(list(image.values()), fields=fields),
        "detection_band": pa.array(h["detection_band"].asstr()[sl], type=pa.string()),
    }
    for key in (
        "n_filters",
        "detection_file",
        "detection_row",
        "n_extended",
        "image_flags",
    ):
        columns[key] = pa.array(h[key][sl])
    for key in (
        "image_zeropoint",
        "band_present",
        "n_visits",
        "sky_sigma_njy",
        "n_sky_apertures",
    ):
        values = h[key][sl]
        columns[key] = pa.array(
            values.tolist(), type=pa.list_(pa.from_numpy_dtype(values.dtype))
        )
    for key in ("aperture_flux", "snr", "depth_5sigma_ab"):
        values = h[key][sl]
        for j, band in enumerate(BANDS):
            v = values[:, j]
            columns[f"{key}_{band.lower()}"] = pa.array(v, mask=~np.isfinite(v))
    return pa.table(columns)


def convert(pair):
    source, target = pair
    with h5py.File(source, "r") as h:
        n = len(h["object_id"])
        if target.exists():
            if pq.read_metadata(target).num_rows != n:
                raise ValueError(f"Stale HATS input: {target}")
            return
        with stage(target) as tmp:
            write_parquet(tmp, h, n)


def write_parquet(path, h, n):
    first = image_table(h, slice(0, BATCH))
    with pq.ParquetWriter(
        path,
        first.schema,
        compression="zstd",
        compression_level=3,
        use_dictionary=False,
    ) as writer:
        writer.write_table(first)
        for start in range(BATCH, n, BATCH):
            writer.write_table(image_table(h, slice(start, start + BATCH)))


def inventory(root):
    summary = json.loads((root / "summary.json").read_text())
    if not (root / "index.sqlite").is_file() or summary["candidates"] < 1:
        raise ValueError("Expected a complete Roman extraction with usable centers")
    with closing(sqlite3.connect(root / "index.sqlite")) as db:
        paths = [
            destination(root, *row)
            for row in db.execute("SELECT hp,seq,total FROM batch ORDER BY k")
        ]
    if not paths or set(paths) != set((root / "mmu").glob("healpix=*/*.hdf5")):
        raise ValueError(
            "Incomplete or unexpected HDF5 shards relative to the Roman index"
        )
    digest = hashlib.sha256()
    for path in paths:
        st = path.stat()
        digest.update(
            f"{path.relative_to(root)}:{st.st_size}:{st.st_mtime_ns}\n".encode()
        )
    return paths, {
        "candidates": summary["candidates"],
        "source_sha256": digest.hexdigest(),
    }


def source_coordinates(paths, count):
    coords = np.empty(count, [("object_id", "S24"), ("ra", "f8"), ("dec", "f8")])
    offset = 0
    for path in paths:
        with h5py.File(path, "r") as h:
            end = offset + len(h["object_id"])
            for name in COORDS:
                coords[name][offset:end] = h[name][:]
            offset = end
    if offset != count:
        raise ValueError("Roman HDF5 count differs from summary")
    coords.sort(order="object_id")
    if np.any(coords["object_id"][1:] == coords["object_id"][:-1]):
        raise ValueError("Duplicate Roman identifiers")
    return coords


def layout(coords):
    from hats.pixel_math import healpix_shim as hp

    # Keep dense HATS alignment histograms small on pilots. Avoid an
    # impossible row limit in unusually dense commissioning skycells.
    pixels = hp.radec2pix(12, coords["ra"], coords["dec"])
    for order in range(6, 13):
        _, counts = np.unique(pixels >> (2 * (12 - order)), return_counts=True)
        peak = int(counts.max())
        if peak < 512:
            return order, 512
    return 12, peak + 1


def validate(root, expected, info, *, collection=None):
    import lsdb
    from hats import read_hats
    from hats.io.validation import is_valid_collection

    collection = collection if collection is not None else root / "hats" / CATALOG
    if not is_valid_collection(collection, strict=True, fail_fast=True, verbose=False):
        raise ValueError("Invalid Roman HATS collection")
    primary = read_hats(collection / CATALOG)
    n = int(primary.catalog_info.total_rows)
    if n != info["candidates"]:
        raise ValueError(
            f"Roman summary and HATS counts disagree: {info['candidates']} vs {n}"
        )
    actual = np.empty_like(expected)
    offset = 0
    for path in primary.get_pixel_paths():
        coords = pq.ParquetFile(str(path)).read(columns=list(COORDS))
        end = offset + len(coords)
        for name in COORDS:
            actual[name][offset:end] = coords[name].to_numpy()
        offset = end
    actual.sort(order="object_id")
    if offset != n or not np.array_equal(actual, expected):
        raise ValueError("HATS IDs or coordinates differ from the unique Roman input")
    catalog = lsdb.open_catalog(
        str(collection), columns=["object_id", "ra", "dec", "image"]
    )
    if len(catalog.head(1)) != 1:
        raise ValueError("LSDB could not read a Roman image")
    return dict(**info, collection=str(collection), validated=True)


def build(root, jobs, *, debug=False):
    from mmu.hats_import import (
        cleanup_hats_ingest_workspace,
        write_hats_from_parquet_dir,
    )

    root = root.resolve()
    with FileLock(root / "mosaic.lock", timeout=0):
        paths, info = inventory(root)
        expected = source_coordinates(paths, info["candidates"])
        highest_order, threshold = layout(expected)
        info.update(highest_order=highest_order, pixel_threshold=threshold)
        work = root / "hats-work"
        output = root / "hats"
        prepared = work / "parquet"
        manifest = work / "sources.json"
        done = root / "hats-summary.json"
        if manifest.exists() and json.loads(manifest.read_text()) != info:
            raise ValueError("Roman input set changed, refusing to reuse HATS staging")
        if not manifest.exists():
            with stage(manifest) as tmp:
                tmp.write_text(json.dumps(info))
        if done.exists():
            if json.loads(done.read_text()) != validate(root, expected, info):
                raise ValueError("Previous HATS validation belongs to a different run")
            print(f"Verified existing collection {output / CATALOG}")
            return
        pairs = [
            (p, prepared / (p.parent.name + "-" + p.stem + ".parquet")) for p in paths
        ]
        with ThreadPoolExecutor(max_workers=jobs) as pool:
            for i, _ in enumerate(pool.map(convert, pairs), 1):
                if i % 50 == 0 or i == len(pairs):
                    print(f"Prepared {i}/{len(pairs)} Roman shards", flush=True)
        if set(prepared.rglob("*.parquet")) != {p for _, p in pairs}:
            raise ValueError("Unexpected files in Roman HATS inputs")
        scratch = work / "ingest"
        workspace = scratch / f"hats_import_{CATALOG}"
        write_hats_from_parquet_dir(
            str(prepared),
            output_path=str(output),
            catalog_name=CATALOG,
            pixel_threshold=threshold,
            lowest_healpix_order=4,
            highest_healpix_order=highest_order,
            margin_threshold_arcsec=10.0,
            compression_level=5,
            chunksize=BATCH,
            n_workers=jobs,
            debug=debug,
            sparse_mapping=True,
            ingest_scratch_parent=scratch,
            resume=(workspace / "manifest.json").exists(),
            retain_checkpoints=True,
        )
        report = validate(root, expected, info)
        with stage(done) as tmp:
            tmp.write_text(json.dumps(report, indent=2))
        cleanup_hats_ingest_workspace(
            str(output), CATALOG, ingest_scratch_parent=scratch
        )
        print(json.dumps(report, indent=2), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--jobs", type=int, default=4)
    args = parser.parse_args()
    build(args.root, args.jobs)
