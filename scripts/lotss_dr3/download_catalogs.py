"""Stage 0: Download LoTSS-DR3 PyBDSF v1.0 .srl/.gaul FITS catalogs, join Gaussians, and shard by HEALPIX tile."""

from __future__ import annotations

import argparse
import csv
import time
from collections import defaultdict
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from astropy.io import fits
from requests.adapters import HTTPAdapter
from tqdm import tqdm
from urllib3.util.retry import Retry

from lotss_dr3 import (
    GAUL_DOUBLE_COLUMNS,
    GAUL_FLOAT_COLUMNS,
    GAUL_INT_COLUMNS,
    SRL_FLOAT_COLUMNS,
    build_gaussians_struct_type,
)

BASE_URL = "https://lofar-surveys.org/public/DR3"
SRL_URL = f"{BASE_URL}/catalogues/LoTSS_DR3_v1.0.srl.fits"
GAUL_URL = f"{BASE_URL}/catalogues/LoTSS_DR3_v1.0.gaul.fits"


def make_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(total=5, backoff_factor=2.0, status_forcelist=[429, 500, 502, 503, 504])
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def download_file(url: str, dest: Path, session: requests.Session, max_attempts: int = 4) -> Path:
    if dest.exists() and dest.stat().st_size > 0:
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, max_attempts + 1):
        try:
            written = 0
            with session.get(url, stream=True, timeout=(30, 120)) as resp:
                resp.raise_for_status()
                total = int(resp.headers.get("content-length", 0))
                with open(tmp, "wb") as f, tqdm(
                    total=total, unit="B", unit_scale=True, desc=dest.name
                ) as bar:
                    for chunk in resp.iter_content(chunk_size=4 * 1024 * 1024):
                        if chunk:
                            f.write(chunk)
                            written += len(chunk)
                            bar.update(len(chunk))
            if total > 0 and written != total:
                raise IOError(f"Truncated download for {url}: {written} != {total} bytes")
            tmp.replace(dest)
            return dest
        except (requests.RequestException, IOError) as exc:
            tmp.unlink(missing_ok=True)
            if attempt == max_attempts:
                raise
            time.sleep(2.0 * (2 ** (attempt - 1)))
    raise RuntimeError(f"Unreachable download retry failure for {url}")


def _decode_str_col(arr: np.ndarray) -> np.ndarray:
    if arr.dtype.kind == "S":
        return np.char.strip(np.char.decode(arr, "ascii"))
    return np.char.strip(arr.astype(str))


def _match_tile_gaussians(s_slice, g_slice) -> list[list[int]]:
    """Map each .gaul row to its parent .srl row index within one HEALPIX tile.

    LoTSS-DR3 .gaul drops PyBDSF Source_id/Isl_id and regenerates Source_Name per Gaussian
    for S_Code=='M', so we match in 3 tiers:
      1. Exact Source_Name (covers 100% of S_Code S/C).
      2. Exact 64-bit (Isl_Total_flux, Isl_rms) among unique M islands (~98% of M).
      3. Wavelet (Wave_id>0) group exact sum(Total_flux) + proximity, then nearest M fallback (<0.1%).
    """
    n_s = len(s_slice)
    s_names = _decode_str_col(np.asarray(s_slice["Source_Name"]))
    g_names = _decode_str_col(np.asarray(g_slice["Source_Name"]))
    s_codes = _decode_str_col(np.asarray(s_slice["S_Code"]))

    s_idx_by_name = {name: i for i, name in enumerate(s_names)}
    assigned: list[list[int]] = [[] for _ in range(n_s)]
    rem_g: list[int] = []

    # Tier 1: exact Source_Name (S and C sources; also handles synthetic tests where M shares name).
    for gi, name in enumerate(g_names):
        si = s_idx_by_name.get(name)
        if si is not None and (s_codes[si] != "M" or name == s_names[si]):
            assigned[si].append(gi)
        else:
            rem_g.append(gi)

    if not rem_g:
        return assigned

    # Tier 2: unique (Isl_Total_flux, Isl_rms) fingerprint for Wave_id==0 multi-Gaussian sources.
    s_isl_flux = np.asarray(s_slice["Isl_Total_flux"], dtype=np.float64)
    s_isl_rms = np.asarray(s_slice["Isl_rms"], dtype=np.float64)
    g_isl_flux = np.asarray(g_slice["Isl_Total_flux"], dtype=np.float64)
    g_isl_rms = np.asarray(g_slice["Isl_rms"], dtype=np.float64)

    s_m_by_key: dict[tuple[float, float], list[int]] = defaultdict(list)
    for si in range(n_s):
        if not assigned[si]:
            s_m_by_key[(float(s_isl_flux[si]), float(s_isl_rms[si]))].append(si)

    g_m_by_key: dict[tuple[float, float], list[int]] = defaultdict(list)
    for gi in rem_g:
        g_m_by_key[(float(g_isl_flux[gi]), float(g_isl_rms[gi]))].append(gi)

    unmatched_s: set[int] = set()
    rem_g_groups: list[list[int]] = []
    for k, s_list in s_m_by_key.items():
        if len(s_list) == 1 and k in g_m_by_key:
            assigned[s_list[0]].extend(g_m_by_key.pop(k))
        else:
            unmatched_s.update(s_list)
    rem_g_groups.extend(g_m_by_key.values())

    # Tier 3: match wavelet groups (Wave_id > 0) by exact sum(Total_flux) within 300".
    s_ra = np.asarray(s_slice["RA"], dtype=np.float64)
    s_dec = np.asarray(s_slice["DEC"], dtype=np.float64)
    s_flux = np.asarray(s_slice["Total_flux"], dtype=np.float64)
    g_ra = np.asarray(g_slice["RA"], dtype=np.float64)
    g_dec = np.asarray(g_slice["DEC"], dtype=np.float64)
    g_flux = np.asarray(g_slice["Total_flux"], dtype=np.float64)

    still_rem_g: list[int] = []
    for g_list in rem_g_groups:
        grp_flux = float(g_flux[g_list].sum())
        grp_ra = float(g_ra[g_list].mean())
        grp_dec = float(g_dec[g_list].mean())
        cos_d = float(np.cos(np.radians(grp_dec)))
        best_si = None
        best_dist = 300.0
        for si in unmatched_s:
            sf = float(s_flux[si])
            if abs(grp_flux - sf) <= 1e-4 * max(abs(sf), 1e-6):
                dra = ((float(s_ra[si]) - grp_ra + 180.0) % 360.0 - 180.0) * cos_d
                dist = float(np.hypot(dra, float(s_dec[si]) - grp_dec) * 3600.0)
                if dist < best_dist:
                    best_dist = dist
                    best_si = si
        if best_si is not None:
            assigned[best_si].extend(g_list)
            unmatched_s.remove(best_si)
        else:
            still_rem_g.extend(g_list)

    # shortcut: <0.1% multi-M-per-island or cross-wavelet Gaussians fall back to nearest M source in tile;
    # upgrade if LoTSS-DR3 v1.1 restores PyBDSF Source_id to .gaul.
    if still_rem_g:
        cand = np.array([si for si in range(n_s) if s_codes[si] == "M"] or list(range(n_s)), dtype=np.int64)
        c_ra, c_dec = s_ra[cand], s_dec[cand]
        for gi in still_rem_g:
            dra = ((c_ra - float(g_ra[gi]) + 180.0) % 360.0 - 180.0) * np.cos(np.radians(float(g_dec[gi])))
            d = np.hypot(dra, c_dec - float(g_dec[gi]))
            assigned[int(cand[int(np.argmin(d))])].append(gi)

    return assigned


def build_tile_catalogs(
    srl_path: Path,
    gaul_path: Path,
    out_dir: Path,
    pilot: bool = False,
    pilot_count: int = 16,
) -> tuple[Path, Path | None]:
    """Join .gaul onto .srl grouped by HEALPIX tile and write per-tile Parquet catalogs + manifests."""
    tile_dir = out_dir / "catalog_by_tile"
    tile_dir.mkdir(parents=True, exist_ok=True)

    with fits.open(srl_path, memmap=True) as hdul:
        srl = hdul[1].data
        n_srl_total = len(srl)
        srl_hp = np.asarray(srl["HEALPIX"], dtype=np.int64)
        srl_order = np.argsort(srl_hp, kind="stable")
        srl_hp_sorted = srl_hp[srl_order]
        unique_hps, srl_starts, srl_counts = np.unique(
            srl_hp_sorted, return_index=True, return_counts=True
        )

        with fits.open(gaul_path, memmap=True) as ghdul:
            gaul = ghdul[1].data
            n_gaul_total = len(gaul)
            gaul_hp = np.asarray(gaul["HEALPIX"], dtype=np.int64)
            gaul_order = np.argsort(gaul_hp, kind="stable")
            gaul_hp_sorted = gaul_hp[gaul_order]
            g_unique, g_starts, g_counts = np.unique(
                gaul_hp_sorted, return_index=True, return_counts=True
            )
            gaul_bounds = {
                int(hp): (int(st), int(st + ct))
                for hp, st, ct in zip(g_unique, g_starts, g_counts)
            }

            gaul_struct_type = build_gaussians_struct_type()
            manifest_rows: list[dict] = []
            matched_gaul_total = 0
            empty_sources_total = 0

            for hp, st, ct in tqdm(
                zip(unique_hps, srl_starts, srl_counts),
                total=len(unique_hps),
                desc="Sharding tiles",
            ):
                hp_int = int(hp)
                s_idx = srl_order[st : st + ct]
                s_slice = srl[s_idx]
                s_names = _decode_str_col(np.asarray(s_slice["Source_Name"]))

                if hp_int not in gaul_bounds:
                    raise ValueError(f"HEALPIX tile {hp_int} has {ct} .srl rows but 0 .gaul rows.")
                gst, gend = gaul_bounds[hp_int]
                g_idx = gaul_order[gst:gend]
                g_slice = gaul[g_idx]

                assigned = _match_tile_gaussians(s_slice, g_slice)
                counts_per_src = np.array([len(a) for a in assigned], dtype=np.int16)
                empty_sources_total += int((counts_per_src == 0).sum())
                n_g_tile = int(counts_per_src.sum())
                if n_g_tile != len(g_slice):
                    raise ValueError(
                        f"Tile HP-{hp_int}: Gaussian count mismatch ({n_g_tile} vs {len(g_slice)})"
                    )
                matched_gaul_total += n_g_tile

                flat_g_pos = np.fromiter(
                    (gi for grp in assigned for gi in grp), dtype=np.int64, count=n_g_tile
                )
                offsets = np.empty(len(s_names) + 1, dtype=np.int32)
                offsets[0] = 0
                np.cumsum(counts_per_src, out=offsets[1:])

                pa_offsets = pa.array(offsets, type=pa.int32())
                g_arrays = []
                for col in GAUL_INT_COLUMNS:
                    vals = pa.array(np.asarray(g_slice[col], dtype=np.int32)[flat_g_pos])
                    g_arrays.append(pa.ListArray.from_arrays(pa_offsets, vals))
                for col in GAUL_DOUBLE_COLUMNS:
                    vals = pa.array(np.asarray(g_slice[col], dtype=np.float64)[flat_g_pos])
                    g_arrays.append(pa.ListArray.from_arrays(pa_offsets, vals))
                for col in GAUL_FLOAT_COLUMNS:
                    vals = pa.array(np.asarray(g_slice[col], dtype=np.float32)[flat_g_pos])
                    g_arrays.append(pa.ListArray.from_arrays(pa_offsets, vals))

                ra_vals = np.asarray(s_slice["RA"], dtype=np.float64)
                dec_vals = np.asarray(s_slice["DEC"], dtype=np.float64)
                res_vals = np.asarray(s_slice["Resolution"], dtype=np.float32)

                columns: dict[str, pa.Array] = {
                    "object_id": pa.array(s_names.tolist(), type=pa.string()),
                    "ra": pa.array(ra_vals, type=pa.float64()),
                    "dec": pa.array(dec_vals, type=pa.float64()),
                }
                for col in SRL_FLOAT_COLUMNS:
                    columns[col] = pa.array(np.asarray(s_slice[col], dtype=np.float32))
                columns["S_Code"] = pa.array(
                    _decode_str_col(np.asarray(s_slice["S_Code"])).tolist(), type=pa.string()
                )
                columns["HEALPIX"] = pa.array(
                    np.full(len(s_names), hp_int, dtype=np.int64), type=pa.int64()
                )
                columns["n_gaussians"] = pa.array(counts_per_src, type=pa.int16())
                columns["gaussians"] = pa.StructArray.from_arrays(
                    g_arrays, fields=list(gaul_struct_type)
                )

                tile_pq = tile_dir / f"HP-{hp_int}.parquet"
                pq.write_table(pa.table(columns), tile_pq, compression="ZSTD")

                manifest_rows.append({
                    "healpix": hp_int,
                    "ra_mean": round(float(np.mean(ra_vals)), 4),
                    "dec_mean": round(float(np.mean(dec_vals)), 4),
                    "resolution_arcsec": round(float(np.median(res_vals)), 2),
                    "n_sources": int(ct),
                    "n_gaussians": n_g_tile,
                    "highres_url": f"{BASE_URL}/healpix_mosaics/{hp_int}/mosaic.fits",
                    "lowres_url": f"{BASE_URL}/healpix_mosaics/{hp_int}/low-mosaic.fits",
                })

            if matched_gaul_total != n_gaul_total:
                raise ValueError(
                    f"Total Gaussian mismatch across tiles: {matched_gaul_total} vs {n_gaul_total}"
                )

    manifest_path = out_dir / "tiles_manifest.csv"
    fieldnames = [
        "healpix",
        "ra_mean",
        "dec_mean",
        "resolution_arcsec",
        "n_sources",
        "n_gaussians",
        "highres_url",
        "lowres_url",
    ]
    with open(manifest_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(manifest_rows)

    pilot_path = None
    if pilot:
        pilot_rows = select_pilot_tiles(manifest_rows, target_count=pilot_count)
        pilot_path = out_dir / "pilot_tiles.csv"
        with open(pilot_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(pilot_rows)

    print(
        f"Prepared {len(manifest_rows)} tiles: {n_srl_total:,} sources, "
        f"{n_gaul_total:,} Gaussians (empty_sources={empty_sources_total}) -> {manifest_path}"
    )
    return manifest_path, pilot_path


def select_pilot_tiles(rows: list[dict], target_count: int = 16) -> list[dict]:
    """Select stratified pilot tiles: high-Dec optical overlap, Dec<10 9\" beam, densest, and edge."""
    if len(rows) <= target_count:
        return list(rows)
    per_bucket = max(1, target_count // 4)
    chosen: dict[int, dict] = {}

    def _take(candidates: list[dict], k: int):
        for r in candidates:
            if len(chosen) >= target_count or k <= 0:
                break
            if r["healpix"] not in chosen:
                chosen[r["healpix"]] = r
                k -= 1

    # 1. High-Dec extragalactic tiles overlapping Legacy Survey / DESI (RA 120-240, Dec >= 15).
    extragal = [
        r for r in rows if r["dec_mean"] >= 15.0 and 120.0 <= r["ra_mean"] <= 240.0
    ]
    _take(sorted(extragal, key=lambda r: -r["n_sources"]), per_bucket)
    # 2. Low-Dec tiles (< 10 deg, 9" beam regime).
    low_dec = [r for r in rows if r["dec_mean"] < 10.0]
    _take(sorted(low_dec, key=lambda r: -r["n_sources"]), per_bucket)
    # 3. Densest / complex regions.
    _take(sorted(rows, key=lambda r: -r["n_sources"]), per_bucket)
    # 4. Sparse / footprint-boundary tiles.
    _take(sorted(rows, key=lambda r: r["n_sources"]), target_count - len(chosen))
    return sorted(chosen.values(), key=lambda r: r["healpix"])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--srl-path", type=Path, default=None, help="Existing .srl.fits (skips download)")
    parser.add_argument("--gaul-path", type=Path, default=None, help="Existing .gaul.fits (skips download)")
    parser.add_argument("--pilot", action="store_true", help="Also emit stratified pilot_tiles.csv")
    parser.add_argument("--pilot-count", type=int, default=16)
    args = parser.parse_args()

    args.output_dir.mkdir(parents=True, exist_ok=True)
    session = make_session()
    srl_path = args.srl_path or download_file(SRL_URL, args.output_dir / "LoTSS_DR3_v1.0.srl.fits", session)
    gaul_path = args.gaul_path or download_file(GAUL_URL, args.output_dir / "LoTSS_DR3_v1.0.gaul.fits", session)
    build_tile_catalogs(srl_path, gaul_path, args.output_dir, pilot=args.pilot, pilot_count=args.pilot_count)


if __name__ == "__main__":
    main()
