"""Resolve stable Legacy Surveys galaxy IDs in a cached cone around the SCA."""

import csv
import math
import os
import tempfile
import time
from pathlib import Path

import numpy as np
from astropy import units as u
from astropy.coordinates import SkyCoord

TAP_URL = "https://datalab.noirlab.edu/tap"
PAGE = 2000


def cone(wcs, shape):
    ny, nx = shape
    axis = np.linspace(0, 1, 17)
    x = np.concatenate([axis, axis, axis * 0, axis * 0 + 1]) * (nx - 1)
    y = np.concatenate([axis * 0, axis * 0 + 1, axis, axis]) * (ny - 1)
    ra, dec = wcs.pixel_to_world_values((nx - 1) / 2, (ny - 1) / 2)
    ra, dec = round(float(ra), 1) % 360, round(float(dec), 1)
    a, d = wcs.pixel_to_world_values(x, y)
    dist = SkyCoord(ra * u.deg, dec * u.deg).separation(SkyCoord(a * u.deg, d * u.deg))
    radius = math.ceil((dist.deg.max() + 0.005) * 20) / 20
    return ra, dec, radius


def pages(service, ra, dec, radius):
    last = -1
    while True:
        query = f"""SELECT TOP {PAGE} ls_id, ra, dec FROM ls_dr10.tractor
            WHERE 1=CONTAINS(POINT('ICRS',ra,dec),CIRCLE('ICRS',{ra},{dec},{radius}))
            AND type IN ('REX','EXP','DEV','SER') AND ls_id > {last}
            ORDER BY ls_id"""
        for attempt in range(4):
            try:
                table = service.run_sync(query, maxrec=PAGE).to_table()
                break
            except Exception:
                if attempt == 3:
                    raise
                time.sleep(2 ** (attempt + 1))
        if not len(table):
            return
        for row in table:
            ident = int(row["ls_id"])
            if ident <= last:
                raise ValueError("Non-increasing Legacy Survey source ID")
            last = ident
            yield ident, float(row["ra"]), float(row["dec"])


def catalog(root, wcs, shape):
    from filelock import FileLock
    from pyvo.dal import TAPService

    ra, dec, radius = cone(wcs, shape)
    directory = root / "cones"
    directory.mkdir(exist_ok=True)
    path = directory / f"{ra:.1f}_{dec:.1f}_{radius:.2f}.csv"
    with FileLock(path.with_suffix(".lock")):
        if not path.exists():
            with tempfile.TemporaryDirectory(dir=directory) as tmp:
                stage = Path(tmp) / path.name
                with stage.open("w", newline="") as stream:
                    writer = csv.writer(stream)
                    writer.writerow(["id", "ra", "dec"])
                    writer.writerows(pages(TAPService(TAP_URL), ra, dec, radius))
                os.replace(stage, path)
    return np.atleast_1d(
        np.genfromtxt(
            path,
            delimiter=",",
            names=True,
            dtype=[("id", "i8"), ("ra", "f8"), ("dec", "f8")],
        )
    )
