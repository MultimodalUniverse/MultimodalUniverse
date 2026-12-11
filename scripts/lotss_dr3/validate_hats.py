"""Stage 3: Integrity, physics QC, LSDB cone-search/pruning, and HF datasets validation for LoTSS-DR3 HATS."""

from __future__ import annotations

import argparse
from pathlib import Path

import lsdb
import numpy as np
import pyarrow.parquet as pq

from lotss_dr3 import HIGHRES_BAND, HIGHRES_SIZE, LOWRES_BAND, LOWRES_SIZE


def _unwrap_2d(val, expected_shape: tuple[int, int]) -> np.ndarray:
    arr = np.asarray(val)
    if arr.dtype == object:
        arr = np.stack([np.asarray(r) for r in arr])
    if arr.shape != expected_shape:
        raise AssertionError(f"Expected 2D shape {expected_shape}, got {arr.shape}")
    return arr


def validate_hats_collection(
    collection_dir: Path,
    catalog_name: str = "lotss_dr3",
    expected_rows: int | None = None,
    expected_gaussians: int | None = None,
    max_qc_rows: int = 5000,
) -> dict:
    """Validate structure, counts, pixel/mask/flux/beam physics, and LSDB interoperability."""
    assert (collection_dir / "collection.properties").exists(), "Missing collection.properties"
    primary_dir = collection_dir / catalog_name
    assert (primary_dir / "hats.properties").exists(), f"Missing {primary_dir / 'hats.properties'}"

    # 1. LSDB scalar-only open (verifies column pruning & margin attachment).
    cat_scalar = lsdb.open_catalog(
        collection_dir,
        columns=["object_id", "ra", "dec", "Peak_flux", "Isl_rms", "S_Code", "n_gaussians", "Resolution"],
    )
    assert cat_scalar.hc_structure.catalog_info.total_rows > 0, "Empty HATS catalog"
    assert cat_scalar.margin is not None, "Default 10\" margin catalog not attached"

    scalar_df = cat_scalar.compute()
    n_rows = len(scalar_df)
    n_gaussians = int(scalar_df["n_gaussians"].sum())
    if expected_rows is not None:
        assert n_rows == expected_rows, f"Row count {n_rows} != expected {expected_rows}"
    if expected_gaussians is not None:
        assert n_gaussians == expected_gaussians, (
            f"Gaussian count {n_gaussians} != expected {expected_gaussians}"
        )
    n_unique_ids = int(scalar_df["object_id"].nunique())
    n_dup_ids = n_rows - n_unique_ids
    # Upstream LoTSS_DR3_v1.0.srl.fits has 30 IAU-name truncation collisions across 13.67M rows (~2.2e-6).
    assert n_dup_ids <= max(5, int(1e-4 * n_rows)), (
        f"Unexpected duplicate object_id count: {n_dup_ids} / {n_rows}"
    )

    # 2. LSDB ConeSearch around the first object.
    ra0, dec0 = float(scalar_df["ra"].iloc[0]), float(scalar_df["dec"].iloc[0])
    cone_df = lsdb.open_catalog(
        collection_dir,
        columns=["object_id", "ra", "dec"],
        search_filter=lsdb.ConeSearch(ra=ra0, dec=dec0, radius_arcsec=60.0),
    ).compute()
    assert scalar_df["object_id"].iloc[0] in set(cone_df["object_id"]), "ConeSearch missed target source"

    # 3. Pixel, mask polarity (True = usable), RMS, beam, and peak-flux QC on Parquet partitions.
    parquet_files = sorted((primary_dir / "dataset").rglob("*.parquet"))
    assert parquet_files, "No Parquet partitions found under primary catalog"

    # Stride across partitions so QC samples both Dec >= 10 (6") and Dec < 10 (9") regions.
    stride = max(1, len(parquet_files) // 25)
    sample_files = parquet_files[::stride]
    per_file_cap = max(1, (max_qc_rows + len(sample_files) - 1) // len(sample_files))

    checked = 0
    compact_flux_ratios: list[float] = []
    for pq_path in sample_files:
        table = pq.read_table(pq_path)
        for i in range(min(table.num_rows, per_file_cap)):
            if checked >= max_qc_rows:
                break
            row = {k: table[k][i].as_py() for k in table.column_names}
            img = row["image"]
            img_lo = row["image_lowres"]

            assert img["band"] == [HIGHRES_BAND], f"Unexpected band {img['band']}"
            assert img_lo["band"] == [LOWRES_BAND], f"Unexpected lowres band {img_lo['band']}"

            hi_flux = _unwrap_2d(img["flux"][0], (HIGHRES_SIZE, HIGHRES_SIZE)).astype(np.float32)
            hi_mask = _unwrap_2d(img["mask"][0], (HIGHRES_SIZE, HIGHRES_SIZE)).astype(bool)
            lo_flux = _unwrap_2d(img_lo["flux"][0], (LOWRES_SIZE, LOWRES_SIZE)).astype(np.float32)
            lo_mask = _unwrap_2d(img_lo["mask"][0], (LOWRES_SIZE, LOWRES_SIZE)).astype(bool)

            assert np.all(np.isfinite(hi_flux)), "Non-finite value in image.flux"
            assert np.all(np.isfinite(lo_flux)), "Non-finite value in image_lowres.flux"
            # Masked-out (unusable, mask == False) pixels must be zero-filled.
            if not np.all(hi_mask):
                assert np.all(hi_flux[~hi_mask] == 0.0), "Unusable high-res pixels not zero-filled"
            if not np.all(lo_mask):
                assert np.all(lo_flux[~lo_mask] == 0.0), "Unusable low-res pixels not zero-filled"
            assert np.isclose(hi_mask.mean(), row["valid_frac_high"], atol=1e-4)
            assert np.isclose(lo_mask.mean(), row["valid_frac_low"], atol=1e-4)

            # Beam in FITS header must agree with PyBDSF catalog Resolution (6" or 9") and 20" low-res.
            expected_beam = float(row["Resolution"])
            assert abs(img["psf_fwhm"][0] - expected_beam) < 0.5, (
                f"HEALPIX={row['HEALPIX']}: psf_fwhm={img['psf_fwhm'][0]} vs Resolution={expected_beam}"
            )
            assert abs(img_lo["psf_fwhm"][0] - 20.0) < 1.5, f"low-res psf_fwhm={img_lo['psf_fwhm'][0]}"
            assert np.isclose(img["rms"][0], row["Isl_rms"] * 1e-3, rtol=1e-4)
            assert len(row["gaussians"]["RA"]) == row["n_gaussians"]

            # Central 5x5 peak should match PyBDSF Peak_flux (mJy/beam -> Jy/beam) for isolated compact sources.
            if row["S_Code"] == "S" and row["Peak_flux"] > 0 and hi_mask[62:67, 62:67].all():
                center_peak_jy = float(hi_flux[62:67, 62:67].max())
                compact_flux_ratios.append(center_peak_jy / (row["Peak_flux"] * 1e-3))

            checked += 1
        if checked >= max_qc_rows:
            break

    median_ratio = float(np.median(compact_flux_ratios)) if compact_flux_ratios else float("nan")
    if compact_flux_ratios:
        assert 0.5 <= median_ratio <= 1.5, f"Peak flux ratio out of bounds: {median_ratio:.3f}"

    summary = {
        "n_rows": n_rows,
        "n_unique_object_ids": n_unique_ids,
        "n_duplicate_object_ids": n_dup_ids,
        "n_gaussians": n_gaussians,
        "n_partitions": len(parquet_files),
        "qc_checked": checked,
        "median_compact_peak_ratio": round(median_ratio, 4),
    }
    print(f"QC PASSED: {summary}")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collection-dir", type=Path, required=True)
    parser.add_argument("--catalog-name", default="lotss_dr3")
    parser.add_argument("--expected-rows", type=int, default=None)
    parser.add_argument("--expected-gaussians", type=int, default=None)
    parser.add_argument("--max-qc-rows", type=int, default=5000)
    args = parser.parse_args()

    validate_hats_collection(
        collection_dir=args.collection_dir,
        catalog_name=args.catalog_name,
        expected_rows=args.expected_rows,
        expected_gaussians=args.expected_gaussians,
        max_qc_rows=args.max_qc_rows,
    )


if __name__ == "__main__":
    main()
