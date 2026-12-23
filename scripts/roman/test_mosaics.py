"""Offline checks for the Roman prompt mosaic workflow."""

import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace

import h5py
import mosaic_images as images
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from astropy.wcs import WCS
from auto import index, part
from mosaic_qa import DEPTH, SNR, Report, thresholds
from skycell import match, pair_products, read_catalog


class Mosaics(unittest.TestCase):
    def test_inventory(self):
        names = [
            "r01008_p_v01001001001001_082m68x58y32_f213",
            "r01008_p_v01001001001001_082m68x58y32_f062",
            "r01008_p_v01001001001001_082m68x58y33_f213",
            "r01008_p_v01001001001002_082m68x58y32_f158",
            "r0100801001001001001_0001_wfi01_f213",
        ]
        items = [
            {"filename": name + "_" + suffix, "uri": name, "size": 500}
            for name in names
            for suffix in ["coadd.asdf", "cat.parquet", "cal.asdf"]
        ]
        rows = pair_products(items, {"0100801001001001001": ("A", "")}, 1)
        self.assertEqual([r["band"] for r in rows], ["F062", "F213"])
        self.assertTrue(
            all(r["catalog"]["name"].endswith("_cat.parquet") for r in rows)
        )

    def test_catalog(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "test.parquet"
            pq.write_table(
                pa.table(
                    {
                        "ra": [359.99999, 0.00001, 0.1, 0.2],
                        "dec": [0.0] * 4,
                        "is_extended_f158": [True, True, False, None],
                        "kron_flux": [8.0, 5.0, 4.0, 3.0],
                        "kron_flux_err": [1.0] * 4,
                    }
                ),
                path,
            )
            a = read_catalog(path, "F158", 0)
            b = read_catalog(path, "F158", 1)[:1]
            b["ra"] = 0.0
            b["snr"] = 12.0
            merged = match(np.concatenate([a, b]))
            self.assertEqual(len(merged), 2)
            self.assertEqual(merged["matches"].sum(), 3)
            self.assertEqual(merged["file"][0], 1)

    def test_same_band_thresholds(self):
        snr = np.zeros((3, 8))
        depth = np.full((3, 8), np.nan)
        snr[:, :2] = [[50, 3], [20, 10], [10, 10]]
        depth[:, :2] = [[22, 29], [26, 27], [26, 26]]
        grid = thresholds(snr, depth)
        j, k = list(SNR).index(10), list(DEPTH).index(26)
        self.assertEqual(grid[-1, j, k], 2)
        self.assertEqual(grid[0, j, k], 2)
        self.assertEqual(grid[1, j, k], 2)

    def test_aperture(self):
        rng = np.random.default_rng(746)
        flux = rng.normal(3, 1, (160, 160))
        flux[images.APERTURE] += 5
        w = np.ones_like(flux)
        f, s, d, sigma, n = images.photometry(flux, w)
        self.assertGreater(n, 60)
        self.assertAlmostEqual(d, 31.4 - 2.5 * np.log10(5 * sigma))
        self.assertAlmostEqual(s, f / sigma)
        self.assertLess(abs(f - 5 * len(images.APERTURE[0])), 60)
        self.assertAlmostEqual(
            images.photometry(2 * flux, w / 4)[2], d - 2.5 * np.log10(2)
        )
        w[80, 80] = 0
        self.assertTrue(np.isnan(images.photometry(flux, w)[1]))

    def test_mmu(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "projected").mkdir()
            cat = root / "sources.parquet"
            pq.write_table(
                pa.table(
                    {
                        "ra_centroid": [30.0],
                        "dec_centroid": [5.0],
                        "image_flags": [0],
                        "is_extended": [True],
                    }
                ),
                cat,
            )
            parents = match(read_catalog(cat, "F062", 0))
            np.save(root / "parents.npy", parents)
            images.init_sources(root / "parents.npy")
            # Close the test memmap before removing the Windows temp directory.
            images.parents = images.parents.copy()
            wcs = WCS(naxis=2)
            wcs.wcs.crval = [30, 5]
            wcs.wcs.crpix = [120.5, 120.5]
            wcs.wcs.cdelt = [-images.SCALE / 3600, images.SCALE / 3600]
            wcs.wcs.ctype = ["RA---TAN", "DEC--TAN"]
            rng = np.random.default_rng(15)
            data = rng.normal(size=(240, 240))
            data[117:123, 117:123] += 9
            rows = []
            for n, (band, visit) in enumerate(
                [("F062", "a"), ("F062", "a"), ("F062", "b"), ("F158", "c")]
            ):
                row = {
                    "name": f"{n}.asdf",
                    "band": band,
                    "visit": visit,
                    "cell": str(n),
                }
                rows.append(row)
                model = SimpleNamespace(
                    meta=SimpleNamespace(wcs=wcs),
                    data=data,
                    weight=np.full_like(data, 73.0),
                    err=np.full_like(data, 2.0),
                )
                with h5py.File(part(root, row), "w") as out:
                    images.project(model, row, out)
            index(root, rows)
            with closing(sqlite3.connect(root / "index.sqlite")) as db:
                (batch,) = db.execute("SELECT * FROM batch")
            images.init_batches(root, rows)
            images.records = images.records.copy()
            path = images.write_batch((root, batch))
            with h5py.File(path) as h:
                self.assertEqual(h["image_array"].shape, (1, 8, 160, 160))
                np.testing.assert_array_equal(
                    h["n_visits"][0], [2, 0, 0, 0, 0, 1, 0, 0]
                )
                self.assertEqual(h["n_filters"][0], 2)
                np.testing.assert_allclose(
                    h["image_ivar"][0, 0], 2 / (2 * images.FACTOR) ** 2, rtol=1e-5
                )
                np.testing.assert_allclose(
                    h["image_array"][0, 5],
                    data[40:200, 40:200] * images.FACTOR,
                    atol=0.0001,
                )
                self.assertTrue(h["image_mask"][0, 1].all())
                self.assertTrue(np.isnan(h["snr"][0, 1]))
                self.assertGreater(h["snr"][0, 5], 5)
            report = Report(root, None)
            report.consume(path)
            report.finish({})
            self.assertEqual(
                json.loads((root / "summary.json").read_text())["candidates"], 1
            )
            self.assertEqual(len(list((root / "gallery").glob("*.png"))), 1)


if __name__ == "__main__":
    unittest.main()
