"""End-to-end synthetic FITS -> Parquet -> HATS -> LSDB/HF datasets tests for LoTSS-DR3."""

from __future__ import annotations

import importlib.util
import sys
import tarfile
from pathlib import Path

import datasets
import numpy as np
import pyarrow.parquet as pq
import pytest
from astropy.io import fits
from astropy.wcs import WCS

SCRIPT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPT_DIR))

from download_catalogs import build_tile_catalogs  # noqa: E402
from extract_tile import extract_tile  # noqa: E402
from lotss_dr3 import HIGHRES_SIZE, LOWRES_SIZE, MASK_TRUE_IS_USABLE, LoTSSDR3  # noqa: E402

HAS_HATS_STACK = (
    importlib.util.find_spec("hats_import") is not None
    and importlib.util.find_spec("lsdb") is not None
)


def _make_sin_header(ra0: float, dec0: float, n: int, scale_arcsec: float, beam_arcsec: float, hp: int) -> fits.Header:
    hdr = fits.Header()
    hdr["SIMPLE"] = True
    hdr["BITPIX"] = -32
    hdr["NAXIS"] = 2
    hdr["NAXIS1"] = n
    hdr["NAXIS2"] = n
    hdr["CTYPE1"] = "RA---SIN"
    hdr["CTYPE2"] = "DEC--SIN"
    hdr["CUNIT1"] = "deg"
    hdr["CUNIT2"] = "deg"
    hdr["CRPIX1"] = n / 2.0
    hdr["CRPIX2"] = n / 2.0
    hdr["CRVAL1"] = ra0
    hdr["CRVAL2"] = dec0
    hdr["CDELT1"] = -scale_arcsec / 3600.0
    hdr["CDELT2"] = scale_arcsec / 3600.0
    hdr["RADESYS"] = "ICRS"
    hdr["EQUINOX"] = 2000.0
    hdr["BMAJ"] = beam_arcsec / 3600.0
    hdr["BMIN"] = beam_arcsec / 3600.0
    hdr["BPA"] = 90.0
    hdr["BUNIT"] = "JY/BEAM"
    hdr["OBJECT"] = f"HP-{hp}"
    return hdr


def _inject_gaussian(img: np.ndarray, x0: float, y0: float, amp_jy: float, sigma_pix: float) -> None:
    ny, nx = img.shape
    y, x = np.ogrid[max(0, int(y0) - 15) : min(ny, int(y0) + 16), max(0, int(x0) - 15) : min(nx, int(x0) + 16)]
    r2 = (x - x0) ** 2 + (y - y0) ** 2
    img[max(0, int(y0) - 15) : min(ny, int(y0) + 16), max(0, int(x0) - 15) : min(nx, int(x0) + 16)] += (
        amp_jy * np.exp(-0.5 * r2 / sigma_pix**2)
    )


def _create_synthetic_dataset(tmp_path: Path):
    """Build 2 synthetic HEALPIX tiles (6\" at Dec=+17 and 9\" at Dec=+7) with .srl + .gaul FITS."""
    rng = np.random.default_rng(42)
    mosaic_root = tmp_path / "mosaics"

    tiles = [
        {"hp": 1056, "ra0": 180.0, "dec0": 17.0, "beam": 6.0},
        {"hp": 1312, "ra0": 180.0, "dec0": 7.0, "beam": 9.0},
    ]

    srl_rows: list[dict] = []
    gaul_rows: list[dict] = []
    gaus_counter = 1

    for t in tiles:
        hp = t["hp"]
        tdir = mosaic_root / str(hp)
        tdir.mkdir(parents=True, exist_ok=True)
        n_hi, n_lo = 384, 160
        hdr_hi = _make_sin_header(t["ra0"], t["dec0"], n_hi, 1.5, t["beam"], hp)
        hdr_lo = _make_sin_header(t["ra0"], t["dec0"], n_lo, 4.5, 20.0, hp)
        wcs_hi = WCS(hdr_hi)
        wcs_lo = WCS(hdr_lo)

        img_hi = rng.normal(0.0, 9.2e-5, size=(n_hi, n_hi)).astype(np.float32)
        img_lo = rng.normal(0.0, 1.5e-4, size=(n_lo, n_lo)).astype(np.float32)
        # Inject a blanked NaN corner patch to test mask polarity (True = usable) and NaN zero-fill.
        img_hi[:30, :30] = np.nan
        img_lo[:10, :10] = np.nan

        # 6 sources per tile: 4 compact interior S, 1 multi-Gaussian M, 1 near-edge/blanked S.
        specs = [
            (192.0, 192.0, "S", 1, 5.0),
            (140.0, 210.0, "S", 1, 8.0),
            (240.0, 160.0, "S", 1, 12.0),
            (220.0, 250.0, "C" if hp == 1312 else "S", 1, 6.0),
            (170.0, 150.0, "M", 3, 15.0),
            (40.0, 40.0, "S", 1, 7.0),  # overlaps NaN corner + partial mosaic edge
        ]
        for idx, (x_px, y_px, s_code, n_g, peak_mjy) in enumerate(specs):
            ra, dec = wcs_hi.all_pix2world(x_px, y_px, 0)
            ra, dec = float(ra), float(dec)
            name = f"ILTJ{hp:04d}{idx:02d}+000000.0"

            _inject_gaussian(img_hi, x_px, y_px, peak_mjy * 1e-3, sigma_pix=t["beam"] / (2.355 * 1.5))
            lx, ly = wcs_lo.all_world2pix(ra, dec, 0)
            _inject_gaussian(img_lo, float(lx), float(ly), peak_mjy * 1.1e-3, sigma_pix=20.0 / (2.355 * 4.5))

            srl_rows.append({
                "Source_Name": name,
                "RA": ra, "E_RA": 0.25, "DEC": dec, "E_DEC": 0.25,
                "Total_flux": peak_mjy * (1.5 if n_g > 1 else 1.05), "E_Total_flux": 0.2,
                "Peak_flux": peak_mjy, "E_Peak_flux": 0.1,
                "Maj": t["beam"] * 1.1, "E_Maj": 0.2, "Min": t["beam"], "E_Min": 0.2,
                "PA": 45.0, "E_PA": 5.0,
                "DC_Maj": 2.0, "E_DC_Maj": 0.2, "DC_Min": 1.0, "E_DC_Min": 0.2,
                "DC_PA": 45.0, "E_DC_PA": 5.0,
                "Isl_Total_flux": peak_mjy * 1.6, "E_Isl_Total_flux": 0.25,
                "Isl_rms": 0.092, "S_Code": s_code, "HEALPIX": hp, "Resolution": t["beam"],
            })
            for g in range(n_g):
                # Mirror real LoTSS-DR3: S_Code=='M' Gaussians carry distinct component Source_Names
                # linked via exact (Isl_Total_flux, Isl_rms) rather than parent Source_Name.
                g_name = name if s_code != "M" else f"ILTJ{hp:04d}{idx:02d}+00000{g}.1"
                gaul_rows.append({
                    "Source_Name": g_name, "Gaus_id": gaus_counter, "Wave_id": 0,
                    "RA": ra + g * 1e-4, "E_RA": 0.25, "DEC": dec - g * 1e-4, "E_DEC": 0.25,
                    "Total_flux": peak_mjy / n_g, "E_Total_flux": 0.1,
                    "Peak_flux": peak_mjy / n_g, "E_Peak_flux": 0.08,
                    "Xposn": x_px, "E_Xposn": 0.1, "Yposn": y_px, "E_Yposn": 0.1,
                    "Maj": t["beam"], "E_Maj": 0.2, "Min": t["beam"], "E_Min": 0.2,
                    "PA": 45.0, "E_PA": 5.0, "DC_Maj": 1.0, "E_DC_Maj": 0.2,
                    "DC_Min": 0.5, "E_DC_Min": 0.2, "DC_PA": 45.0, "E_DC_PA": 5.0,
                    "Isl_Total_flux": peak_mjy * 1.6, "E_Isl_Total_flux": 0.25,
                    "Isl_rms": 0.092, "Wave_Isl_rms": 9.2e-5, "Wave_Isl_mean": 0.0,
                    "S_Code": s_code, "HEALPIX": hp, "Resolution": t["beam"],
                })
                gaus_counter += 1

        fits.PrimaryHDU(data=img_hi, header=hdr_hi).writeto(tdir / "mosaic.fits", overwrite=True)
        fits.PrimaryHDU(data=img_lo, header=hdr_lo).writeto(tdir / "low-mosaic.fits", overwrite=True)

    # Package tile 1312 also as a SURF-style tarball to test --surf-tar extraction path.
    tar_path = tmp_path / "HP-1312.tar"
    with tarfile.open(tar_path, "w") as tf:
        tf.add(mosaic_root / "1312" / "mosaic.fits", arcname="high-mosaic.fits")
        tf.add(mosaic_root / "1312" / "low-mosaic.fits", arcname="low-mosaic.fits")

    def _write_bintable(rows: list[dict], path: Path):
        cols = []
        for k in rows[0]:
            vals = [r[k] for r in rows]
            if isinstance(vals[0], str):
                fmt = f"{max(1, max(len(v) for v in vals))}A"
            elif k == "HEALPIX":
                fmt = "K"
            elif isinstance(vals[0], int):
                fmt = "J"
            else:
                fmt = "D"
            cols.append(fits.Column(name=k, format=fmt, array=vals))
        fits.HDUList([fits.PrimaryHDU(), fits.BinTableHDU.from_columns(cols)]).writeto(path, overwrite=True)

    srl_path = tmp_path / "LoTSS_DR3_v1.0.srl.fits"
    gaul_path = tmp_path / "LoTSS_DR3_v1.0.gaul.fits"
    _write_bintable(srl_rows, srl_path)
    _write_bintable(gaul_rows, gaul_path)
    return srl_path, gaul_path, mosaic_root, tar_path, len(srl_rows), len(gaul_rows)


def test_stage0_stage1_and_mmu_metadata(tmp_path: Path):
    """Runs in both Python 3.10 MMU CI and Python >= 3.11 HATS environments."""
    srl_path, gaul_path, mosaic_root, tar_1312, n_srl, n_gaul = _create_synthetic_dataset(tmp_path)

    # Stage 0: Join .gaul onto .srl and shard by HEALPIX tile.
    stage0_dir = tmp_path / "stage0"
    manifest, pilot = build_tile_catalogs(srl_path, gaul_path, stage0_dir, pilot=True, pilot_count=2)
    assert manifest.exists() and pilot is not None and pilot.exists()

    # Stage 1: Extract cutouts (1056 from local dir; 1312 from SURF tar) + verify idempotent skip.
    stage1_dir = tmp_path / "stage1"
    pq_1056 = extract_tile(
        1056, stage0_dir / "catalog_by_tile" / "HP-1056.parquet", stage1_dir,
        local_mosaic_dir=mosaic_root, batch_size=4,
    )
    pq_1312 = extract_tile(
        1312, stage0_dir / "catalog_by_tile" / "HP-1312.parquet", stage1_dir,
        surf_tar=tar_1312, batch_size=4,
    )
    assert pq_1056.exists() and pq_1312.exists()
    mtime = pq_1056.stat().st_mtime
    extract_tile(1056, stage0_dir / "catalog_by_tile" / "HP-1056.parquet", stage1_dir, local_mosaic_dir=mosaic_root)
    assert pq_1056.stat().st_mtime == mtime, "Idempotent .done skip failed"

    # Verify Stage 1 Parquet row/Gaussian counts, mask polarity (True = usable), and NaN zero-fill.
    t1056 = pq.read_table(pq_1056)
    t1312 = pq.read_table(pq_1312)
    assert t1056.num_rows + t1312.num_rows == n_srl
    assert sum(t1056["n_gaussians"].to_pylist() + t1312["n_gaussians"].to_pylist()) == n_gaul
    assert any(v < 1.0 for v in t1056["valid_frac_high"].to_pylist())
    assert MASK_TRUE_IS_USABLE is True

    # Verify MMU info.py metadata contract & native HF Parquet load.
    info = LoTSSDR3()._info()
    assert info.license == "cc-by-sa-4.0"
    assert info.homepage.startswith("https://lofar-surveys.org/")
    assert info.citation.startswith("% ACKNOWLEDGEMENTS") and "% CITATION" in info.citation

    ds = datasets.load_dataset("parquet", data_files={"train": [str(pq_1056), str(pq_1312)]}, split="train")
    assert len(ds) == n_srl
    assert np.asarray(ds[0]["image"]["flux"]).shape == (1, HIGHRES_SIZE, HIGHRES_SIZE)
    assert np.asarray(ds[0]["image_lowres"]["flux"]).shape == (1, LOWRES_SIZE, LOWRES_SIZE)


@pytest.mark.skipif(not HAS_HATS_STACK, reason="Requires hats-import>=0.12 and lsdb>=0.12 (Python>=3.11)")
def test_stage2_stage3_hats_and_lsdb(tmp_path: Path):
    import lsdb
    from build_hats import build_hats_collection
    from validate_hats import validate_hats_collection

    srl_path, gaul_path, mosaic_root, tar_1312, n_srl, n_gaul = _create_synthetic_dataset(tmp_path)
    stage0_dir = tmp_path / "stage0"
    build_tile_catalogs(srl_path, gaul_path, stage0_dir)
    stage1_dir = tmp_path / "stage1"
    extract_tile(1056, stage0_dir / "catalog_by_tile" / "HP-1056.parquet", stage1_dir, local_mosaic_dir=mosaic_root, batch_size=4)
    extract_tile(1312, stage0_dir / "catalog_by_tile" / "HP-1312.parquet", stage1_dir, surf_tar=tar_1312, batch_size=4)

    # Stage 2: Build HATS collection + 10" margin catalog.
    collection_dir = build_hats_collection(
        input_dir=stage1_dir,
        output_dir=tmp_path / "hats_out",
        collection_name="mmu_lotss_dr3_test",
        catalog_name="lotss_dr3",
        pixel_threshold=100,
        lowest_order=4,
        highest_order=6,
        margin_threshold=10.0,
        row_group_size=4,
        tmp_dir=tmp_path / "hats_tmp",
        n_workers=2,
    )

    # Stage 3: Full QC suite + LSDB full read + 10" margin crossmatch + HF Parquet read.
    summary = validate_hats_collection(
        collection_dir,
        catalog_name="lotss_dr3",
        expected_rows=n_srl,
        expected_gaussians=n_gaul,
    )
    assert summary["n_rows"] == n_srl
    assert summary["n_gaussians"] == n_gaul

    cat_full = lsdb.open_catalog(collection_dir)
    assert len(cat_full.compute()) == n_srl
    assert len(cat_full.crossmatch(cat_full, radius_arcsec=2.0, n_neighbors=1).compute()) == n_srl

    ds = datasets.load_dataset(
        "parquet",
        data_files={"train": [str(p) for p in sorted((collection_dir / "lotss_dr3" / "dataset").rglob("*.parquet"))]},
        split="train",
    )
    assert len(ds) == n_srl
    assert any(r["valid_frac_high"] < 1.0 for r in ds)
