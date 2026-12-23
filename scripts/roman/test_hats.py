"""Roman HDF5 to nested MMU HATS, including a real LSDB read."""

import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

import h5py
import numpy as np
import pyarrow.parquet as pq
from archive import BANDS
from auto import destination
from build_parent_sample_hats import CATALOG, build
from coadd import append


class RomanHats(unittest.TestCase):
    def test_roundtrip(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            with closing(sqlite3.connect(root / "index.sqlite")) as db:
                db.execute("CREATE TABLE batch(k,hp,seq,total)")
                db.execute("INSERT INTO batch VALUES (0,10,1,1)")
                db.commit()
            path = destination(root, 10, 1, 1)
            path.parent.mkdir(parents=True)
            with h5py.File(path, "w") as h:
                h.attrs["image_mask_true"] = "invalid"
                for i, ra in enumerate([0.0001, 359.9999, 30.0, 30.0002, 30.0003]):
                    valid = np.zeros((8, 160, 160), bool)
                    valid[0] = True
                    valid[0, 0, 0] = False
                    valid[5] = i > 0
                    bands = valid[:, 79, 79].copy()
                    stats = np.where(bands, 4, np.nan).astype("f4")
                    append(
                        h,
                        {
                            "object_id": np.array(f"Roman-{i:012d}", dtype="S24"),
                            "ra": ra,
                            "dec": 0.0,
                            "image_band": np.array(BANDS, "S4"),
                            "detection_band": np.bytes_("F062"),
                            "detection_file": 0,
                            "detection_row": i,
                            "image_flags": 0,
                            "n_extended": 1,
                            "band_present": bands,
                            "n_filters": bands.sum(),
                            "image_array": valid.astype("f4") * 7,
                            "image_ivar": valid.astype("f4") * 3,
                            "image_mask": ~valid,
                            "image_scale": np.full(8, 0.055, "f4"),
                            "image_zeropoint": np.full(8, 31.4, "f4"),
                            "snr": stats,
                            "depth_5sigma_ab": stats,
                            "aperture_flux": stats,
                            "sky_sigma_njy": stats,
                            "n_visits": bands.astype("i4"),
                            "n_sky_apertures": bands.astype("u2") * 70,
                        },
                    )
            (root / "summary.json").write_text(json.dumps({"candidates": 5}))
            build(root, 1, debug=True)
            build(root, 1, debug=True)
            report = json.loads((root / "hats-summary.json").read_text())
            self.assertTrue(report["validated"])
            self.assertEqual(report["candidates"], 5)
            from hats import read_hats

            catalog = read_hats(root / "hats" / CATALOG / CATALOG)
            for pixel in catalog.get_pixel_paths():
                table = pq.ParquetFile(str(pixel)).read()
                image = table["image"][0]
                self.assertEqual(image["band"][0].as_py(), "f062")
                self.assertFalse(image["mask"][0][0][0].as_py())
                self.assertTrue(image["mask"][0][79][79].as_py())
                self.assertEqual(image["flux"][0][79][79].as_py(), 7)
                self.assertEqual(image["ivar"][0][79][79].as_py(), 3)
                self.assertIsNone(table["snr_f087"][0].as_py())
                self.assertIsNone(image["psf_fwhm"][0].as_py())
                self.assertEqual(table["aperture_flux_f062"][0].as_py(), 4)
                self.assertAlmostEqual(
                    table["image_zeropoint"][0][0].as_py(), 31.4, places=4
                )


if __name__ == "__main__":
    unittest.main()
