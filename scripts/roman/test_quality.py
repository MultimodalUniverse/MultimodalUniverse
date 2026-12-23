"""Exercise the low-storage path without a connection to MAST."""

import json
import os
import sys
import tempfile
import unittest
from contextlib import nullcontext
from multiprocessing.pool import ThreadPool
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import h5py
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import quality
from astropy.wcs import WCS


class QualityTest(unittest.TestCase):
    def test_quality_epochs(self):
        examples = [
            ("M", "010180"),
            ("I", "010890"),
            ("H", "010891"),
            ("H", "010892"),
            ("O", "010840"),
            ("O", "010841"),
            ("F", "010590"),
            ("G", "010490"),
        ]
        dates = {
            "010891": ("H", "2026-11-05"),
            "010892": ("H", "2026-11-16"),
            "010840": ("O", "2026-10-01"),
            "010841": ("O", "2026-12-01"),
        }
        with patch.object(quality, "visit_lists", return_value=dates):
            rows = quality.select_fields(
                [{"dataset": g, "visit": v} for g, v in examples]
            )
        self.assertEqual([r["visit"] for r in rows], ["010892", "010841", "010490"])

    def test_inventory_and_count(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp)
            raw = source / "raw"
            raw.mkdir()
            rows = []
            for n, pid in enumerate(["01018", "01061", "01061"]):
                name = f"test{n}.parquet"
                pq.write_table(
                    pa.table(
                        {
                            "ra": [5.0, 6.0, 7.0, 8.0],
                            "dec": [2.0] * 4,
                            "image_flags": [0, 0, 1, 0],
                            "is_extended": [True, True, True, False],
                            "kron_flux": [8.0 * n, 5.0, 88.0, 99.0],
                            "kron_flux_err": [1.0] * 4,
                        }
                    ),
                    raw / name,
                )
                rows.append(
                    {
                        "name": f"{n}.asdf",
                        "size": 500,
                        "visit": pid + "00",
                        "cell": "a",
                        "dataset": "F",
                        "band": "F158",
                        "catalog": {"name": name, "size": (raw / name).stat().st_size},
                    }
                )
            (source / "mosaics.json").write_text(json.dumps({"rows": rows}))
            selected = quality.inventory(source)
            self.assertEqual(len(selected), 2)
            quality.count(raw, source, selected, 1, 0)
            report = json.loads((source / "census.json").read_text())
            self.assertEqual(report["counts"]["5"]["unique"], 2)
            self.assertEqual(report["counts"]["10"]["unique"], 1)
            self.assertEqual(report["counts"]["20"]["unique"], 0)
            self.assertEqual(report["l4_bytes_uncached"], 0)
            self.assertFalse(any(raw.glob("*.asdf")))
            with self.assertRaises(ValueError):
                quality.count(source / "empty", source, selected, 1, 0)

    def test_single_owner_tile(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            raw = root / "raw"
            raw.mkdir()
            wcs = WCS(naxis=2)
            wcs.wcs.crval = [30, 5]
            wcs.wcs.crpix = [120.5, 120.5]
            wcs.wcs.cdelt = [-0.055 / 3600, 0.055 / 3600]
            wcs.wcs.ctype = ["RA---TAN", "DEC--TAN"]
            model = SimpleNamespace(
                meta=SimpleNamespace(wcs=wcs),
                data=np.ones((240, 240)),
                err=np.ones((240, 240)),
                weight=np.ones((240, 240)),
            )
            parents = np.array(
                [(30.0, 5.0, 0, 0, 7, 2, 15.0)],
                dtype=[
                    ("ra", "f8"),
                    ("dec", "f8"),
                    ("flags", "i8"),
                    ("file", "i8"),
                    ("row", "i8"),
                    ("matches", "i4"),
                    ("snr", "f8"),
                ],
            )
            np.save(root / "quality-parents.npy", parents)
            (root / "census.json").write_text("{}")
            pairs = [
                (
                    0,
                    {
                        "name": "a.asdf",
                        "band": "F062",
                        "cell": "test",
                        "visit": "a",
                        "size": 8,
                    },
                ),
                (
                    1,
                    {
                        "name": "b.asdf",
                        "band": "F158",
                        "cell": "test",
                        "visit": "b",
                        "size": 8,
                    },
                ),
            ]

            def fake_fetch(row, temp):
                path = temp / row["name"]
                path.write_bytes(b"test")
                return path

            with (
                patch.dict(
                    sys.modules,
                    {
                        "roman_datamodels": SimpleNamespace(
                            open=lambda path: nullcontext(model)
                        )
                    },
                ),
                patch.dict(os.environ, {"SLURM_TMPDIR": tmp, "WANDB_MODE": "disabled"}),
                patch.object(quality, "POOL", SimpleNamespace(Pool=ThreadPool)),
                patch.object(quality, "fetch", side_effect=fake_fetch) as mock,
            ):
                args = SimpleNamespace(snr=10, max_objects=1, max_l3_gb=1, jobs=1)
                rows = [r for _, r in pairs]
                quality.extract(args, root, raw, rows)
                quality.extract(args, root, raw, rows)
                self.assertEqual(mock.call_count, 2)
            self.assertFalse(list(root.rglob("*.asdf")))
            from build_parent_sample_hats import inventory

            files, report = inventory(root)
            self.assertEqual(report["candidates"], 1)
            with h5py.File(files[0]) as h:
                self.assertEqual(h["n_filters"][0], 2)
                self.assertEqual(h["image_array"].shape, (1, 8, 160, 160))
            self.assertTrue((root / "tiles" / "test.json").exists())
