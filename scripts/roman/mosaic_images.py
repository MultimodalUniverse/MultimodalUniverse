"""Forced L3 cutouts, visit combination and local aperture statistics."""

import itertools
import sqlite3
from contextlib import closing
from pathlib import Path

import h5py
import numpy as np
from archive import BANDS, fetch
from auto import Readers, destination, part, stage
from coadd import SIDE, XX, YY, append, resample, sky_grid
from scipy.spatial import cKDTree
from skycell import unit_vectors

SCALE = 0.055
ZP = 31.4
RADIUS = 0.4
R = np.hypot(XX - 79.5, YY - 79.5) * SCALE
RAD = np.deg2rad(SCALE / 3600)
FACTOR = 1e15 * RAD**2 / (1 + np.deg2rad(R / 3600) ** 2) ** 1.5
APERTURE = np.nonzero(R <= RADIUS)
ANNULUS = (R >= 2.4) & (R <= 2.8)
# Non-overlapping apertures, separated from the central object's core.
OFFSETS = np.arange(-72, 73, 16)
SHIFTS = [(y, x) for y in OFFSETS for x in OFFSETS if np.hypot(y, x) * SCALE >= 1.6]
SKY = tuple(
    axis[None, :] + np.array(offset)[:, None]
    for axis, offset in zip(APERTURE, zip(*SHIFTS))
)


def photometry(image, ivar):
    """Return aperture flux, S/N, local 5-sigma AB depth, empirical sky sigma and sky sample size."""
    invalid = (np.nan, np.nan, np.nan, np.nan, 0)
    if not np.all(ivar[APERTURE] > 0):
        return invalid
    background = image[ANNULUS & (ivar > 0)]
    if background.size < ANNULUS.sum() / 2:
        return invalid
    flux = image[APERTURE].sum(dtype=float) - len(APERTURE[0]) * float(
        np.median(background)
    )
    usable = (ivar[SKY] > 0).all(axis=1)
    n = int(usable.sum())
    if n < 20:
        return flux, np.nan, np.nan, np.nan, n
    sums = image[SKY][usable].sum(axis=1, dtype=float)
    sigma = 1.4826 * np.median(np.abs(sums - np.median(sums)))
    if not np.isfinite(sigma) or sigma <= 0:
        return flux, np.nan, np.nan, np.nan, n
    # The scatter includes drizzle covariance. Only add the excess formal
    # variance at the source, to avoid counting the sky noise twice.
    source_var = np.sum(1.0 / ivar[APERTURE].astype(float))
    typical_var = np.median((1.0 / ivar[SKY][usable].astype(float)).sum(axis=1))
    snr = flux / np.sqrt(sigma**2 + max(0.0, source_var - typical_var))
    return flux, snr, ZP - 2.5 * np.log10(5 * sigma), sigma, n


def init_sources(path):
    global parents, tree
    parents = np.load(path, mmap_mode="r")
    tree = cKDTree(unit_vectors(parents["ra"], parents["dec"]))


def project(model, row, out):
    """Use calibrated L3 MJy/sr directly. The relative weight only defines support."""
    data, err, weight = (
        np.asarray(getattr(model, k)) for k in ("data", "err", "weight")
    )
    if data.ndim != 2 or data.shape != err.shape or data.shape != weight.shape:
        raise ValueError(f"Inconsistent L3 arrays: {row['name']}")
    wcs = model.meta.wcs
    ny, nx = data.shape
    xmid, ymid = (nx - 1) / 2, (ny - 1) / 2
    center = unit_vectors(*wcs.pixel_to_world_values(xmid, ymid))
    corners = unit_vectors(
        *wcs.pixel_to_world_values(
            np.array([0, 0, nx - 1, nx - 1]), np.array([0, ny - 1, 0, ny - 1])
        )
    )
    radius = np.linalg.norm(corners - center, axis=1).max()
    # Include adjacent skycells intersecting the stamp, even if its center
    # lies just outside this tile. GWCS bounding boxes are handled below.
    ids = np.asarray(
        tree.query_ball_point(center, radius * 1.01 + RAD * SIDE), dtype=int
    )
    out.attrs.update(band=row["band"], visit=row["visit"], cell=row["cell"])
    if not len(ids):
        return
    nearby = parents[ids]
    x, y = world_to_pixel(wcs, nearby["ra"], nearby["dec"])
    intersects = (x >= -SIDE) & (x < nx + SIDE) & (y >= -SIDE) & (y < ny + SIDE)
    bad = (~np.isfinite(weight) | (weight <= 0)).astype("u1")
    for ident in np.sort(ids[intersects]):
        ra, dec = parents[ident]["ra"], parents[ident]["dec"]
        xp, yp = world_to_pixel(wcs, *sky_grid(ra, dec, SCALE))
        flux, ivar = resample(data, err, bad, xp, yp, FACTOR, 1)
        if np.any(ivar):
            append(
                out,
                {
                    "id": ident,
                    "ra": ra,
                    "dec": dec,
                    "flux": flux,
                    "ivar": ivar,
                    "center": bool(np.any(ivar[79:81, 79:81])),
                },
            )


def world_to_pixel(wcs, ra, dec):
    if hasattr(wcs, "invert"):
        return wcs.invert(ra, dec, with_bounding_box=False)
    return wcs.world_to_pixel_values(ra, dec)


def project_file(args):
    import roman_datamodels as rdm

    root, row = args
    path = part(root, row)
    if not path.exists():
        with (
            rdm.open(str(fetch(row, root / "raw"))) as model,
            stage(path) as tmp,
            h5py.File(tmp, "w") as out,
        ):
            project(model, row, out)
    with h5py.File(path) as h:
        return path, len(h["id"]) if "id" in h else 0


def merge_object(root, rows, files, entries, hp, ident, source):
    shape = (len(BANDS), SIDE, SIDE)
    numerator, weights = np.zeros(shape), np.zeros(shape)
    visits = np.zeros(len(BANDS), dtype="i4")

    # Each input is a single-visit prompt product. Adjacent skycells can
    # contain the same exposures. Use at most one sample per visit per pixel.
    def key(entry):
        row = rows[entry[1]]
        return row["band"], row["visit"]

    for (band, _), group in itertools.groupby(sorted(entries, key=key), key):
        b = BANDS.index(band)
        best = np.zeros((SIDE, SIDE))
        signal = np.zeros_like(best)
        for _, file, pos in group:
            h = files.get_file(part(root, rows[file]))
            w = h["ivar"][pos]
            select = w > best
            signal[select] = h["flux"][pos][select]
            best[select] = w[select]
        numerator[b] += signal * best
        weights[b] += best
        visits[b] += 1
    covered = (weights[:, 79:81, 79:81] > 0).any(axis=(1, 2))
    if not covered.any():
        return None
    weights[~covered] = 0
    numerator[~covered] = 0
    visits[~covered] = 0
    if weights.max() > np.finfo("f4").max:
        raise OverflowError("Invalid L3 coadd weight")
    flux = np.divide(numerator, weights, out=numerator, where=weights > 0).astype("f4")
    ivar = weights.astype("f4")
    metrics = np.array([photometry(f, w) for f, w in zip(flux, ivar)], dtype="f4")
    anchor = rows[int(source["file"])]
    return {
        "object_id": np.array(f"Roman-{ident:012d}", dtype="S24"),
        "ra": source["ra"],
        "dec": source["dec"],
        "healpix": hp,
        "detection_file": source["file"],
        "detection_row": source["row"],
        "detection_band": np.bytes_(anchor["band"]),
        "n_extended": source["matches"],
        "image_flags": source["flags"],
        "image_band": np.array(BANDS, dtype="S4"),
        "image_array": flux,
        "image_ivar": ivar,
        "image_mask": ivar <= 0,
        "band_present": covered,
        "n_filters": np.uint8(covered.sum()),
        "n_visits": visits,
        "image_scale": np.full(len(BANDS), SCALE, "f4"),
        "image_zeropoint": np.full(len(BANDS), ZP, "f4"),
        "aperture_flux": metrics[:, 0],
        "snr": metrics[:, 1],
        "depth_5sigma_ab": metrics[:, 2],
        "sky_sigma_njy": metrics[:, 3],
        "n_sky_apertures": metrics[:, 4].astype("u2"),
    }


def write_batch(args):
    root, batch = args
    _, hp, first, last, seq, total = batch
    path = destination(root, hp, seq, total)
    if path.exists():
        return path
    with (
        closing(sqlite3.connect(root / "index.sqlite")) as db,
        closing(Readers()) as files,
    ):
        entries = db.execute(
            """SELECT id,file,pos FROM appearance
            WHERE hp=? AND id BETWEEN ? AND ? ORDER BY id,file""",
            (hp, first, last),
        )
        with stage(path) as tmp, h5py.File(tmp, "w") as out:
            out.attrs.update(
                flux_unit="nJy/pixel",
                ivar_unit="nJy^-2",
                scale_arcsec=SCALE,
                zp_ab=ZP,
                wcs="ICRS TAN",
                crpix=[80.5, 80.5],
                cdelt=[-SCALE / 3600, SCALE / 3600],
                catalog="Roman L4 is_extended",
                image_mask_true="invalid",
                aperture_radius_arcsec=RADIUS,
                depth="5 sigma aperture AB, local MAD",
                background_subtracted=False,
            )
            for ident, group in itertools.groupby(entries, lambda r: r[0]):
                item = merge_object(
                    root, inventory, files, group, hp, ident, records[ident]
                )
                if item is not None:
                    append(out, item)
            if "object_id" not in out:
                raise RuntimeError(f"No valid center for indexed batch {batch}")
    return path


def init_batches(root, rows):
    global inventory, records
    inventory = rows
    records = np.load(Path(root) / "parents.npy", mmap_mode="r")
