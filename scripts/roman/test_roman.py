import csv
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace as Node

import numpy as np
from astropy.wcs import WCS
from cutouts import calibrate, geometry, write_shard
from roman import coverage


class RomanTest(unittest.TestCase):
    def test_geometry_and_variance(self):
        w = WCS(naxis=2)
        w.wcs.crpix = [80, 80]
        w.wcs.crval = [359.9999, 20]
        w.wcs.cdelt = [-0.11 / 3600, 0.11 / 3600]
        w.wcs.ctype = ["RA---TAN", "DEC--TAN"]
        area, sx, sy = geometry(w, 0, 0, 160, 160)
        np.testing.assert_allclose(area, np.deg2rad(0.11 / 3600) ** 2, rtol=1e-6)
        np.testing.assert_allclose([sx, sy], 0.11, rtol=1e-6)
        flux, ivar = calibrate(
            np.array([3.0, 4.0, 5.0]),
            np.array([2.0, 0.0, 1.0]),
            np.array([0, 0, 2]),
            2.0,
            3,
        )
        np.testing.assert_equal(flux, [6, 0, 0])
        np.testing.assert_equal(ivar, [1 / 16, 0, 0])

    def test_padded_edge_shard(self):
        w = WCS(naxis=2)
        w.wcs.crpix = [120, 120]
        w.wcs.crval = [359.9999, 20]
        w.wcs.cdelt = [-0.11 / 3600, 0.11 / 3600]
        w.wcs.ctype = ["RA---TAN", "DEC--TAN"]
        data = np.ones((240, 240), dtype="f4")
        meta = Node(
            wcs=w,
            exposure=Node(type="WFI_IMAGE", exposure_time=60),
            instrument=Node(detector="WFI01", optical_element="F158"),
            cal_step=Node(photom="COMPLETE"),
            photometry=Node(conversion_megajanskys=2),
        )
        model = Node(meta=meta, data=data, err=data, dq=np.zeros_like(data, dtype="u4"))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cat = root / "sources.csv"
            ra, dec = w.pixel_to_world_values(3.25, 4.75)
            cat.write_text(f"object_id,ra,dec\n001,{ra},{dec}\n")
            write_shard(model, {"band": "F158"}, root, cat, 3, {})
            ivar = np.load(root / "ivar.npy")
            self.assertEqual(ivar.shape, (1, 160, 160))
            self.assertEqual(ivar[0, 0, 0], 0)
            self.assertGreater(ivar[0, 80, 79], 0)
            with (root / "index.csv").open() as stream:
                (row,) = csv.DictReader(stream)
            self.assertEqual(row["object_id"], "001")
            self.assertEqual(row["center_valid"], "1")

    def test_union_coverage(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "settings.json").write_text('{"catalog":"sha"}')
            rows = []
            for name, band, ids in [
                ("p1", "F062", ["g1", "g2"]),
                ("p2", "F158", ["g2"]),
                ("p3", "F158", ["g2"]),
            ]:
                shard = root / "shards" / name
                shard.mkdir(parents=True)
                (shard / "index.csv").write_text(
                    "object_id,center_valid\n"
                    + "".join(i + ",1\n" for i in ids)
                    + "bad,0\n"
                )
                rows.append({"name": name + ".asdf", "band": band})
            coverage(root, rows)
            with (root / "galaxy_coverage.csv").open() as f:
                first, second = csv.DictReader(f)
            self.assertEqual(
                (first["n_filters"], second["n_filters"], second["n_appearances"]),
                ("1", "2", "3"),
            )
