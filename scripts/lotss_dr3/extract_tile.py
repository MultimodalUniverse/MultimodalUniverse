"""Stage 1: Extract 6\" (128x128) + 20\" (64x64) cutouts for one LoTSS-DR3 HEALPIX tile into Parquet."""

from __future__ import annotations

import argparse
import csv
import shutil
import tarfile
import tempfile
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from astropy.coordinates import SkyCoord
from astropy.io import fits
from astropy.nddata import Cutout2D
from astropy.wcs import WCS
from astropy.wcs.utils import proj_plane_pixel_scales

from download_catalogs import BASE_URL, download_file, make_session
from lotss_dr3 import (
    FLUX_PARQUET_LEAF_PATHS,
    HIGHRES_BAND,
    HIGHRES_SIZE,
    LOWRES_BAND,
    LOWRES_SIZE,
    SRL_FLOAT_COLUMNS,
    build_arrow_schema,
    numpy_4d_to_nested_list,
)


def _robust_mad_rms(cutout: np.ndarray, valid_mask: np.ndarray) -> float:
    """Sigma-clipped MAD noise estimate (Jy/beam) over usable pixels of a 20\" cutout."""
    vals = cutout[valid_mask]
    if vals.size < 16:
        return 0.0
    for _ in range(2):
        med = float(np.median(vals))
        mad = float(np.median(np.abs(vals - med)))
        sigma = 1.4826 * mad
        if sigma <= 0.0:
            break
        keep = np.abs(vals - med) < 3.0 * sigma
        if keep.sum() < 16:
            break
        vals = vals[keep]
    med = float(np.median(vals))
    return float(1.4826 * np.median(np.abs(vals - med)))


def _compute_cutout_pa_deg(wcs: WCS, ra_deg: np.ndarray, dec_deg: np.ndarray) -> np.ndarray:
    """Position angle (deg, E of N) of mosaic +y axis at each source position."""
    delta = 1e-3  # deg (~3.6")
    dec_north = np.clip(dec_deg + delta, -90.0, 90.0)
    x0, y0 = wcs.all_world2pix(ra_deg, dec_deg, 0)
    x1, y1 = wcs.all_world2pix(ra_deg, dec_north, 0)
    return np.degrees(np.arctan2(-(x1 - x0), y1 - y0)).astype(np.float32)


def _load_mosaic(fits_path: Path, default_beam_arcsec: float) -> tuple[np.ndarray, WCS, float, float, float, float]:
    with fits.open(fits_path, memmap=True) as hdul:
        hdu = hdul[0]
        data = np.squeeze(hdu.data).astype(np.float32, copy=False)
        hdr = hdu.header
        wcs = WCS(hdr).celestial
        bmaj = float(hdr.get("BMAJ", default_beam_arcsec / 3600.0)) * 3600.0
        bmin = float(hdr.get("BMIN", bmaj / 3600.0)) * 3600.0
        bpa = float(hdr.get("BPA", 0.0))
        scale = float(np.mean(proj_plane_pixel_scales(wcs)) * 3600.0)
    return data, wcs, bmaj, bmin, bpa, scale


def _resolve_mosaic_paths(
    healpix: int,
    tmp_dir: Path,
    local_mosaic_dir: Path | None,
    surf_tar: Path | None,
    highres_url: str | None,
    lowres_url: str | None,
) -> tuple[Path, Path]:
    if local_mosaic_dir is not None:
        # Accept either <dir>/<healpix>/mosaic.fits or <dir>/HP-<healpix>/mosaic.fits.
        for sub in (local_mosaic_dir / str(healpix), local_mosaic_dir / f"HP-{healpix}"):
            hi = sub / "mosaic.fits"
            lo = sub / "low-mosaic.fits"
            if hi.exists() and lo.exists():
                return hi, lo
        raise FileNotFoundError(
            f"Could not find mosaic.fits and low-mosaic.fits for tile {healpix} under {local_mosaic_dir}"
        )

    if surf_tar is not None:
        with tarfile.open(surf_tar, "r:*") as tf:
            hi_member = lo_member = None
            for m in tf.getmembers():
                name = Path(m.name).name.lower()
                if not name.endswith(".fits"):
                    continue
                if "low" in name and "weight" not in name:
                    lo_member = m
                elif ("high" in name or name == "mosaic.fits") and not any(
                    k in name for k in ("rms", "resid", "mask", "model", "weight")
                ):
                    hi_member = m
            if hi_member is None or lo_member is None:
                raise FileNotFoundError(f"Missing high/low mosaic FITS inside {surf_tar}")
            hi_out = tmp_dir / "mosaic.fits"
            lo_out = tmp_dir / "low-mosaic.fits"
            with tf.extractfile(hi_member) as src, open(hi_out, "wb") as dst:
                shutil.copyfileobj(src, dst)
            with tf.extractfile(lo_member) as src, open(lo_out, "wb") as dst:
                shutil.copyfileobj(src, dst)
            return hi_out, lo_out

    session = make_session()
    hi_url = highres_url or f"{BASE_URL}/healpix_mosaics/{healpix}/mosaic.fits"
    lo_url = lowres_url or f"{BASE_URL}/healpix_mosaics/{healpix}/low-mosaic.fits"
    return (
        download_file(hi_url, tmp_dir / "mosaic.fits", session),
        download_file(lo_url, tmp_dir / "low-mosaic.fits", session),
    )


def extract_tile(
    healpix: int,
    catalog_parquet: Path,
    output_dir: Path,
    tmp_base: Path | None = None,
    local_mosaic_dir: Path | None = None,
    surf_tar: Path | None = None,
    highres_url: str | None = None,
    lowres_url: str | None = None,
    batch_size: int = 2048,
    overwrite: bool = False,
) -> Path:
    """Extract cutouts for one HEALPIX tile and write an Arrow/Parquet shard atomically."""
    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / f"HP-{healpix}.parquet"
    done_marker = output_dir / f"HP-{healpix}.done"
    if done_marker.exists() and out_path.exists() and not overwrite:
        return out_path

    tmp_work = Path(tempfile.mkdtemp(prefix=f"lotss_hp{healpix}_", dir=tmp_base))
    try:
        hi_path, lo_path = _resolve_mosaic_paths(
            healpix, tmp_work, local_mosaic_dir, surf_tar, highres_url, lowres_url
        )
        cat = pq.read_table(catalog_parquet)
        n_total = cat.num_rows
        default_res = float(np.median(cat["Resolution"].to_numpy(zero_copy_only=False)))
        data_hi, wcs_hi, bmaj_hi, bmin_hi, bpa_hi, scale_hi = _load_mosaic(hi_path, default_res)
        data_lo, wcs_lo, bmaj_lo, _, _, scale_lo = _load_mosaic(lo_path, 20.0)

        schema = build_arrow_schema(include_healpix_29=False)

        tmp_pq = out_path.with_suffix(".parquet.tmp")
        writer = pq.ParquetWriter(
            tmp_pq,
            schema,
            compression="ZSTD",
            compression_level=6,
            use_byte_stream_split=FLUX_PARQUET_LEAF_PATHS,
            use_compliant_nested_type=True,
        )
        try:
            for start in range(0, n_total, batch_size):
                sub = cat.slice(start, min(batch_size, n_total - start))
                n = sub.num_rows
                ra = sub["ra"].to_numpy(zero_copy_only=False)
                dec = sub["dec"].to_numpy(zero_copy_only=False)
                isl_rms_jy = sub["Isl_rms"].to_numpy(zero_copy_only=False).astype(np.float32) * 1e-3
                coords = SkyCoord(ra=ra, dec=dec, unit="deg", frame="icrs")
                pa_deg = _compute_cutout_pa_deg(wcs_hi, ra, dec)

                hi_flux = np.zeros((n, 1, HIGHRES_SIZE, HIGHRES_SIZE), dtype=np.float32)
                hi_mask = np.zeros((n, 1, HIGHRES_SIZE, HIGHRES_SIZE), dtype=bool)
                lo_flux = np.zeros((n, 1, LOWRES_SIZE, LOWRES_SIZE), dtype=np.float32)
                lo_mask = np.zeros((n, 1, LOWRES_SIZE, LOWRES_SIZE), dtype=bool)
                lo_rms_jy = np.zeros(n, dtype=np.float32)
                valid_hi = np.zeros(n, dtype=np.float32)
                valid_lo = np.zeros(n, dtype=np.float32)

                for i in range(n):
                    c_hi = Cutout2D(
                        data_hi, coords[i], (HIGHRES_SIZE, HIGHRES_SIZE),
                        wcs=wcs_hi, mode="partial", fill_value=np.nan,
                    ).data
                    m_hi = np.isfinite(c_hi)  # True = usable
                    hi_mask[i, 0] = m_hi
                    hi_flux[i, 0] = np.where(m_hi, c_hi, 0.0)
                    valid_hi[i] = float(m_hi.mean())

                    c_lo = Cutout2D(
                        data_lo, coords[i], (LOWRES_SIZE, LOWRES_SIZE),
                        wcs=wcs_lo, mode="partial", fill_value=np.nan,
                    ).data
                    m_lo = np.isfinite(c_lo)  # True = usable
                    lo_mask[i, 0] = m_lo
                    lo_flux[i, 0] = np.where(m_lo, c_lo, 0.0)
                    valid_lo[i] = float(m_lo.mean())
                    lo_rms_jy[i] = _robust_mad_rms(c_lo, m_lo)

                hi_band_arr = pa.array([[HIGHRES_BAND]] * n, type=pa.list_(pa.string()))
                lo_band_arr = pa.array([[LOWRES_BAND]] * n, type=pa.list_(pa.string()))
                hi_psf_arr = pa.array([[bmaj_hi]] * n, type=pa.list_(pa.float32()))
                lo_psf_arr = pa.array([[bmaj_lo]] * n, type=pa.list_(pa.float32()))
                hi_scale_arr = pa.array([[scale_hi]] * n, type=pa.list_(pa.float32()))
                lo_scale_arr = pa.array([[scale_lo]] * n, type=pa.list_(pa.float32()))
                hi_rms_arr = pa.ListArray.from_arrays(
                    pa.array(np.arange(n + 1, dtype=np.int32)),
                    pa.array(isl_rms_jy, type=pa.float32()),
                )
                lo_rms_arr = pa.ListArray.from_arrays(
                    pa.array(np.arange(n + 1, dtype=np.int32)),
                    pa.array(lo_rms_jy, type=pa.float32()),
                )

                image_col = pa.StructArray.from_arrays(
                    [
                        hi_band_arr,
                        numpy_4d_to_nested_list(hi_flux),
                        numpy_4d_to_nested_list(hi_mask),
                        hi_psf_arr,
                        hi_scale_arr,
                        hi_rms_arr,
                    ],
                    names=["band", "flux", "mask", "psf_fwhm", "scale", "rms"],
                )
                image_lo_col = pa.StructArray.from_arrays(
                    [
                        lo_band_arr,
                        numpy_4d_to_nested_list(lo_flux),
                        numpy_4d_to_nested_list(lo_mask),
                        lo_psf_arr,
                        lo_scale_arr,
                        lo_rms_arr,
                    ],
                    names=["band", "flux", "mask", "psf_fwhm", "scale", "rms"],
                )

                cols: dict[str, pa.Array] = {
                    "object_id": sub["object_id"].combine_chunks(),
                    "ra": sub["ra"].combine_chunks(),
                    "dec": sub["dec"].combine_chunks(),
                    "image": image_col,
                    "image_lowres": image_lo_col,
                    "mosaic_id": pa.array([f"HP-{healpix}"] * n, type=pa.string()),
                    "cutout_pa_deg": pa.array(pa_deg, type=pa.float32()),
                    "beam_maj_arcsec": pa.array(np.full(n, bmaj_hi, dtype=np.float32)),
                    "beam_min_arcsec": pa.array(np.full(n, bmin_hi, dtype=np.float32)),
                    "beam_pa_deg": pa.array(np.full(n, bpa_hi, dtype=np.float32)),
                    "valid_frac_high": pa.array(valid_hi, type=pa.float32()),
                    "valid_frac_low": pa.array(valid_lo, type=pa.float32()),
                }
                for c in SRL_FLOAT_COLUMNS:
                    cols[c] = sub[c].combine_chunks()
                cols["S_Code"] = sub["S_Code"].combine_chunks()
                cols["HEALPIX"] = sub["HEALPIX"].combine_chunks()
                cols["n_gaussians"] = sub["n_gaussians"].combine_chunks()
                cols["gaussians"] = sub["gaussians"].combine_chunks()

                writer.write_table(pa.table(cols, schema=schema))
        finally:
            writer.close()

        tmp_pq.replace(out_path)
        done_marker.write_text(f"{n_total}\n")
        return out_path
    finally:
        shutil.rmtree(tmp_work, ignore_errors=True)


def _lookup_manifest_row(manifest: Path, tile_index: int) -> dict:
    with open(manifest, newline="") as f:
        for idx, row in enumerate(csv.DictReader(f), start=1):
            if idx == tile_index:
                return row
    raise IndexError(f"tile_index={tile_index} out of range for {manifest}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--healpix", type=int, help="HEALPIX tile ID (e.g. 1056)")
    group.add_argument("--tile-index", type=int, help="1-based row index into --manifest (for Slurm arrays)")
    parser.add_argument("--manifest", type=Path, default=None, help="tiles_manifest.csv or pilot_tiles.csv")
    parser.add_argument("--catalog-dir", type=Path, required=True, help="Stage 0 catalog_by_tile directory")
    parser.add_argument("--output-dir", type=Path, required=True, help="Output directory for Parquet shards")
    parser.add_argument("--tmp-dir", type=Path, default=None, help="Fast node-local scratch ($TMPDIR)")
    parser.add_argument("--local-mosaic-dir", type=Path, default=None, help="Pre-staged FITS directory")
    parser.add_argument("--surf-tar", type=Path, default=None, help="Pre-staged SURF HP-<id>.tar file")
    parser.add_argument("--batch-size", type=int, default=2048)
    parser.add_argument("--overwrite", action="store_true")
    args = parser.parse_args()

    hi_url = lo_url = None
    if args.tile_index is not None:
        if args.manifest is None:
            parser.error("--manifest is required when using --tile-index")
        row = _lookup_manifest_row(args.manifest, args.tile_index)
        healpix = int(row["healpix"])
        hi_url = row.get("highres_url")
        lo_url = row.get("lowres_url")
    else:
        healpix = args.healpix

    cat_pq = args.catalog_dir / f"HP-{healpix}.parquet"
    out = extract_tile(
        healpix=healpix,
        catalog_parquet=cat_pq,
        output_dir=args.output_dir,
        tmp_base=args.tmp_dir,
        local_mosaic_dir=args.local_mosaic_dir,
        surf_tar=args.surf_tar,
        highres_url=hi_url,
        lowres_url=lo_url,
        batch_size=args.batch_size,
        overwrite=args.overwrite,
    )
    print(f"Wrote {out}")


if __name__ == "__main__":
    main()
