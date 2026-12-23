"""Rectify Roman L2 surface brightness and propagate independent pixel errors."""

import numpy as np
from astropy.wcs import WCS

SIDE = 160
SCALE = 0.11
YY, XX = np.indices((SIDE, SIDE), dtype=float)
# TAN pixel solid angle varies as (1 + xi^2 + eta^2)^(-3/2).
RAD = np.deg2rad(SCALE / 3600)
AREA = RAD**2 / (1 + RAD**2 * ((XX - 79.5) ** 2 + (YY - 79.5) ** 2)) ** 1.5


def sky_grid(ra, dec, scale=SCALE):
    w = WCS(naxis=2)
    w.wcs.crval = [ra, dec]
    w.wcs.crpix = [80.5, 80.5]
    w.wcs.cdelt = [-scale / 3600, scale / 3600]
    w.wcs.ctype = ["RA---TAN", "DEC--TAN"]
    return w.pixel_to_world_values(XX, YY)


def resample(data, err, dq, x, y, factor, bits):
    ny, nx = data.shape
    valid = (
        np.isfinite(x)
        & np.isfinite(y)
        & (x >= 0)
        & (x <= nx - 1)
        & (y >= 0)
        & (y <= ny - 1)
    )
    x, y = np.where(valid, x, 0.0), np.where(valid, y, 0.0)
    i, j = np.floor(x).astype(int), np.floor(y).astype(int)
    dx, dy = x - i, y - j
    flux, var = np.zeros_like(x), np.zeros_like(y)
    for di, wx in ((0, 1 - dx), (1, dx)):
        for dj, wy in ((0, 1 - dy), (1, dy)):
            idx = (np.minimum(j + dj, ny - 1), np.minimum(i + di, nx - 1))
            signal, sigma = data[idx], err[idx]
            weight = wx * wy
            ok = (
                np.isfinite(signal)
                & np.isfinite(sigma)
                & (sigma > 0)
                & ((dq[idx] & bits) == 0)
            )
            valid &= ok | (weight == 0)
            flux += weight * np.where(ok, signal, 0)
            var += (weight * np.where(ok, sigma, 0)) ** 2
    flux *= factor
    var *= factor**2
    weight = np.divide(1.0, var, out=np.zeros_like(var), where=valid & (var > 0))
    lim = np.finfo("f4").max
    valid &= np.isfinite(weight) & (weight > 0) & (weight <= lim) & (abs(flux) <= lim)
    return np.where(valid, flux, 0).astype("f4"), np.where(valid, weight, 0).astype(
        "f4"
    )


def append(h, row):
    for name, value in row.items():
        value = np.asarray(value)
        if name not in h:
            shape = value.shape
            chunks = (1,) * (len(shape) - 1) + (SIDE, SIDE) if len(shape) >= 2 else True
            h.create_dataset(
                name,
                shape=(0, *shape),
                maxshape=(None, *shape),
                dtype=value.dtype,
                chunks=chunks,
                compression="lzf" if value.ndim >= 2 else None,
            )
        ds = h[name]
        ds.resize(len(ds) + 1, axis=0)
        ds[-1] = value


def extract(model, band, sources, output, bits):
    import h5py

    meta = model.meta
    conv = float(meta.photometry.conversion_megajanskys)
    if (
        str(meta.exposure.type).upper() != "WFI_IMAGE"
        or str(meta.cal_step.photom).upper() != "COMPLETE"
        or str(meta.instrument.optical_element).upper() != band
        or not np.isfinite(conv)
        or conv <= 0
    ):
        raise ValueError("Invalid L2 imaging calibration or band")
    w = meta.wcs
    data, err, dq = (np.asarray(getattr(model, k)) for k in ("data", "err", "dq"))
    if data.ndim != 2 or data.shape != err.shape or data.shape != dq.shape:
        raise ValueError("Incompatible L2 array shapes")
    ny, nx = data.shape
    with h5py.File(output, "w") as h:
        h.attrs.update(band=band, conversion_MJy_sr_per_DN_s=conv, dq_bits=bits)
        if not len(sources):
            return
        x, y = w.world_to_pixel_values(sources["ra"], sources["dec"])
        inside = (x >= 0) & (x <= nx - 1) & (y >= 0) & (y <= ny - 1)
        for obj in sources[inside]:
            ra, dec = obj["ra"], obj["dec"]
            x, y = w.world_to_pixel_values(*sky_grid(ra, dec))
            f, iv = resample(data, err, dq, x, y, AREA * (1e15 * conv), bits)
            if np.any(iv):
                append(
                    h,
                    {
                        "id": obj["id"],
                        "ra": ra,
                        "dec": dec,
                        "flux": f,
                        "ivar": iv,
                        "center": bool(np.any(iv[79:81, 79:81])),
                    },
                )
