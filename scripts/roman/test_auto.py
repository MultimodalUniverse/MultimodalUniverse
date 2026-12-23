import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock

import auto
import h5py
import numpy as np
from astropy.wcs import WCS
from coadd import AREA, SCALE, extract, resample, sky_grid
from galaxies import cone, pages


class Pipeline(unittest.TestCase):
    def test_interpolation(self):
        data = np.array([[0.0, 2.0], [4.0, 6.0]])
        err = np.full((2, 2), 2.0)
        dq = np.zeros((2, 2), dtype="u4")

        def sample(x, y):
            return resample(data, err, dq, np.array([x]), np.array([y]), 2.0, 3)

        f, iv = sample(0.5, 0.5)
        self.assertAlmostEqual(float(f[0]), 6)
        self.assertAlmostEqual(float(iv[0]), 0.25)
        dq[0, 0] = 2
        for x, y in ((0.5, 0.5), (-1.0, 0.0), (np.nan, 1.0)):
            np.testing.assert_equal(sample(x, y), [[0.0], [0.0]])
        np.testing.assert_allclose(sample(1.0, 1.0), [[12.0], [1 / 16]])

    def test_pagination(self):
        service = Mock()
        service.run_sync.side_effect = [
            NS(to_table=lambda: [{"ls_id": 2, "ra": 0, "dec": 3}]),
            NS(to_table=list),
        ]
        self.assertEqual(list(pages(service, 0, 3, 0.2)), [(2, 0.0, 3.0)])
        self.assertIn("ls_id > 2", service.run_sync.call_args.args[0])

    def test_registered_source(self):
        # A compact source offset from CRVAL must land on the same output
        # pixel through a rotated and translated detector WCS.
        target = sky_grid(359.9999, 5.0)
        point = tuple(a[85, 93] for a in target)
        for pc, crpix in (
            ([[1, 0], [0, 1]], [128.5, 121.5]),
            ([[0, -1], [1, 0]], [119.5, 130.5]),
        ):
            w = WCS(naxis=2)
            w.wcs.crval = [359.9999, 5.0]
            w.wcs.crpix, w.wcs.pc = crpix, pc
            w.wcs.cdelt, w.wcs.ctype = (
                [-SCALE / 3600, SCALE / 3600],
                ["RA---TAN", "DEC--TAN"],
            )
            x, y = w.world_to_pixel_values(*point)
            data = np.zeros((256, 256))
            data[round(float(y)), round(float(x))] = 9.0
            f, _ = resample(
                data,
                np.ones_like(data),
                np.zeros(data.shape, "u4"),
                *w.world_to_pixel_values(*target),
                1.0,
                3,
            )
            self.assertEqual(np.unravel_index(f.argmax(), f.shape), (85, 93))
            self.assertAlmostEqual(f.sum(), 9.0, places=4)

    def test_export(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "projected").mkdir()
            rows = []
            for n, (band, signal, angle) in enumerate(
                [("F062", 2.0, 0), ("F062", 4.0, 90), ("F158", 8.0, 0)]
            ):
                w = WCS(naxis=2)
                w.wcs.crval = [30, 5]
                w.wcs.crpix = [120.5, 120.5]
                w.wcs.cdelt = [-SCALE / 3600, SCALE / 3600]
                w.wcs.ctype = ["RA---TAN", "DEC--TAN"]
                if angle:
                    w.wcs.pc = [[0, -1], [1, 0]]
                shape = (240, 240)
                self.assertGreater(cone(w, shape)[2], 0)
                data = np.full(shape, signal)
                meta = NS(
                    wcs=w,
                    photometry=NS(conversion_megajanskys=1.0),
                    cal_step=NS(photom="COMPLETE"),
                    exposure=NS(type="WFI_IMAGE"),
                    instrument=NS(optical_element=band),
                )
                model = NS(
                    meta=meta, data=data, err=np.ones(shape), dq=np.zeros(shape, "u4")
                )
                # The second source has one observed band. Third is outside.
                objs = [(123, 30.0, 5.0), (456, 30.001, 5.0), (789, 90.0, 10.0)]
                if band == "F158":
                    objs = objs[:1]
                sources = np.array(
                    objs, dtype=[("id", "i8"), ("ra", "f8"), ("dec", "f8")]
                )
                row = {"name": f"{n}.asdf", "band": band, "size": 1234}
                rows.append(row)
                extract(model, band, sources, auto.part(root, row), 3)
            auto.index(root, rows)
            for task in range(2):
                auto.reduce(root, rows, task, 2)
            auto.reduce(root, rows, 0, 1)
            auto.report(root, rows)
            report = json.loads((root / "summary.json").read_text())
            self.assertEqual(report["by_n_filters"], {"1": 1, "2": 1})
            self.assertEqual(report["galaxies"], 2)
            for path in (root / "mmu").glob("*/*.hdf5"):
                with h5py.File(path) as h:
                    for j, ident in enumerate(h["object_id"][:]):
                        np.testing.assert_equal(
                            h["image_mask"][j], h["image_ivar"][j] == 0
                        )
                        if ident == b"LS-123":
                            np.testing.assert_allclose(
                                h["image_array"][j, 0], 3 * AREA * 1e15, rtol=1e-5
                            )
                            np.testing.assert_allclose(
                                h["image_ivar"][j, 0], 2 / (AREA * 1e15) ** 2, rtol=1e-5
                            )
                            self.assertEqual(h["n_exposures"][j, 0], 2)
                            np.testing.assert_equal(h["image_array"][j, 1], 0)
                            self.assertAlmostEqual(h["image_scale"][j, 0], 0.11)
                            self.assertAlmostEqual(
                                h["image_zeropoint"][j, 0], 31.4, places=5
                            )
                        else:
                            self.assertEqual(ident, b"LS-456")


if __name__ == "__main__":
    unittest.main()
