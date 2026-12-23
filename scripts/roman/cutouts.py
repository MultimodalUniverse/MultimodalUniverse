"""Native WFI pixels and inverse variance on a fixed 160 x 160 canvas."""

import csv
import json
import math

import astropy.units as u
import numpy as np
from astropy.coordinates import SkyCoord
from astropy.table import Table

SIDE = 160


def geometry(wcs, x0, y0, width, height):
    y, x = np.indices((height + 1, width + 1), dtype=float)
    ra, dec = np.deg2rad(wcs.pixel_to_world_values(x + x0 - 0.5, y + y0 - 0.5))
    v = np.stack(
        (np.cos(dec) * np.cos(ra), np.cos(dec) * np.sin(ra), np.sin(dec)), axis=-1
    )
    a, b, c, d = v[:-1, :-1], v[:-1, 1:], v[1:, 1:], v[1:, :-1]
    area = 0.5 * np.linalg.norm(
        np.cross(b - a, c - a) + np.cross(c - a, d - a), axis=-1
    )
    if not np.all(np.isfinite(area) & (area > 0)):
        raise ValueError("Invalid native WCS pixel area")
    arcsec = u.rad.to(u.arcsec)
    return (
        area,
        np.linalg.norm(b - a, axis=-1) * arcsec,
        np.linalg.norm(d - a, axis=-1) * arcsec,
    )


def calibrate(data, err, dq, factor, bits):
    flux = data.astype("f8") * factor
    sigma = err.astype("f8") * factor
    valid = np.isfinite(flux) & np.isfinite(sigma) & (sigma > 0) & ((dq & bits) == 0)
    ivar = np.zeros_like(flux)
    np.divide(1.0, sigma * sigma, out=ivar, where=valid)
    valid &= (ivar <= np.finfo("f4").max) & (np.abs(flux) <= np.finfo("f4").max)
    return np.where(valid, flux, 0).astype("f4"), np.where(valid, ivar, 0).astype("f4")


def centers(catalog, wcs, data, err, dq, bits):
    if catalog:
        t = Table.read(catalog, format="ascii.csv", converters={"object_id": [str]})
        ids = np.asarray(t["object_id"], dtype=str)
        if len(ids) != len(set(ids)) or np.any(ids == ""):
            raise ValueError("Galaxy catalog needs unique nonempty object_id")
        x, y = wcs.world_to_pixel(SkyCoord(t["ra"] * u.deg, t["dec"] * u.deg))
    else:
        import sep

        bad = ~np.isfinite(data) | ~np.isfinite(err) | (err <= 0) | ((dq & bits) != 0)
        img = np.ascontiguousarray(np.where(bad, 0, data), dtype="f4")
        bg = sep.Background(img, mask=bad)
        objects = sep.extract(
            img - bg.back(),
            5.0,
            err=np.where(bad, 1, err).astype("f4"),
            mask=bad,
            minarea=5,
        )
        x, y = objects["x"], objects["y"]
        ids = np.arange(len(x)).astype(str)
    ny, nx = data.shape
    keep = (x >= 0) & (x <= nx - 1) & (y >= 0) & (y <= ny - 1)
    return list(zip(ids[keep], x[keep], y[keep]))


def write_shard(model, row, dest, catalog, bits, signature):
    import asdf

    meta = model.meta
    if (
        str(meta.exposure.type).upper() != "WFI_IMAGE"
        or str(meta.cal_step.photom).upper() != "COMPLETE"
    ):
        raise ValueError("Expected photometrically calibrated WFI imaging")
    conv = float(meta.photometry.conversion_megajanskys)
    band = str(meta.instrument.optical_element).upper()
    if band != row["band"] or not math.isfinite(conv) or conv <= 0:
        raise ValueError("Inconsistent filter or calibration metadata")
    data, err, dq = (np.asarray(getattr(model, k)) for k in ("data", "err", "dq"))
    if data.ndim != 2 or data.shape != err.shape or data.shape != dq.shape:
        raise ValueError("Incompatible L2 arrays")
    ny, nx = data.shape
    wcs = meta.wcs
    targets = centers(catalog, wcs, data, err, dq, bits)
    shape = (len(targets), SIDE, SIDE)
    arrays = []
    for key, dtype in (("flux", "<f4"), ("ivar", "<f4"), ("dq", "<u4")):
        path = dest / (key + ".npy")
        if targets:
            arrays.append(
                np.lib.format.open_memmap(path, mode="w+", dtype=dtype, shape=shape)
            )
        else:
            np.save(path, np.empty(shape, dtype=dtype))
    with (dest / "index.csv").open("w", newline="", encoding="utf-8") as f:
        out = csv.writer(f)
        out.writerow(
            [
                "row",
                "object_id",
                "ra_deg",
                "dec_deg",
                "x_parent",
                "y_parent",
                "x0",
                "y0",
                "scale_x_arcsec",
                "scale_y_arcsec",
                "area_sr_center",
                "zp_ab_native_center",
                "valid_fraction",
                "center_valid",
            ]
        )
        for i, (obj, x, y) in enumerate(targets):
            x0, y0 = math.floor(x) - 79, math.floor(y) - 79
            left, right = max(0, x0), min(nx, x0 + SIDE)
            bottom, top = max(0, y0), min(ny, y0 + SIDE)
            src = np.s_[bottom:top, left:right]
            dst = np.s_[bottom - y0 : top - y0, left - x0 : right - x0]
            area, sx, sy = geometry(wcs, left, bottom, right - left, top - bottom)
            factor = conv * 1e15 * area
            flux, ivar = calibrate(data[src], err[src], dq[src], factor, bits)
            # Outside detector: no weight and DO_NOT_USE. Inside: preserve original DQ.
            arrays[0][i].fill(0)
            arrays[1][i].fill(0)
            arrays[2][i].fill(1)
            arrays[0][i][dst], arrays[1][i][dst], arrays[2][i][dst] = (
                flux,
                ivar,
                dq[src],
            )
            cy, cx = round(y) - bottom, round(x) - left
            ra, dec = wcs.pixel_to_world_values(x, y)
            out.writerow(
                [
                    i,
                    obj,
                    float(ra),
                    float(dec),
                    x,
                    y,
                    x0,
                    y0,
                    sx[cy, cx],
                    sy[cy, cx],
                    area[cy, cx],
                    31.4 - 2.5 * np.log10(factor[cy, cx]),
                    np.count_nonzero(ivar) / (SIDE * SIDE),
                    int(ivar[cy, cx] > 0),
                ]
            )
    for arr in arrays:
        arr.flush()
    with asdf.AsdfFile({"wcs": wcs}) as out:
        out.write_to(dest / "parent_wcs.asdf")
    with asdf.open(dest / "parent_wcs.asdf") as saved:
        pt = (nx // 2, ny // 2)
        np.testing.assert_allclose(
            saved["wcs"].pixel_to_world_values(*pt),
            wcs.pixel_to_world_values(*pt),
            rtol=0,
            atol=1e-8,
        )
    info = {
        "signature": signature,
        "parent": row,
        "count": len(targets),
        "filter": band,
        "side": SIDE,
        "detector": str(meta.instrument.detector),
        "exposure_s": float(meta.exposure.exposure_time),
        "native_unit": "DN/s",
        "flux_unit": "nJy/pixel",
        "ivar_unit": "nJy^-2",
        "ab_zeropoint": 31.4,
        "conversion_MJy_sr_per_DN_s": conv,
        "dq_mask_bits": bits,
        "background_subtracted": False,
    }
    for k in ("start_time", "mid_time", "end_time", "effective_exposure_time"):
        if hasattr(meta.exposure, k):
            info[k] = str(getattr(meta.exposure, k))
    (dest / "metadata.json").write_text(json.dumps(info, indent=2))
