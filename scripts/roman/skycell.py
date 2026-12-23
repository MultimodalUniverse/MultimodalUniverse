"""Discover prompt L3 mosaics and build a Roman-selected L4 parent sample."""

import re
from collections import defaultdict

import numpy as np
import pyarrow.parquet as pq
from archive import BANDS, fetch, visit_lists
from scipy.spatial import cKDTree

PRODUCT = re.compile(
    r"r(\d{5})_p_v(\d{14})_(\d+[mp]\d+x\d+y\d+)_(f\d{3})_(coadd\.asdf|cat\.parquet)",
    re.IGNORECASE,
)
MATCH_ARCSEC = 0.15
CANDIDATE = np.dtype(
    [
        ("ra", "f8"),
        ("dec", "f8"),
        ("flags", "i8"),
        ("snr", "f8"),
        ("file", "i8"),
        ("row", "i8"),
    ]
)


def products(api, visits):
    """Select skycells explicitly. MAST excludes commissioning by default."""
    key = api.get_dataset_kwd()
    for pid in sorted({v[:5] for v in visits}):
        offset = 0
        while True:
            sky = api.query_criteria(
                program=int(pid),
                program_category="COM",
                dataset_category="skycell",
                sort_by=key,
                limit=500,
                offset=offset,
            )
            if not len(sky):
                break
            yield from api.get_product_list(sky, batch_size=100)
            offset += len(sky)
            if len(sky) < 500:
                break


def pair_products(items, visits, pilot):
    pairs = defaultdict(dict)
    for p in items:
        name = str(p["filename"])
        m = PRODUCT.fullmatch(name)
        if not m:
            continue
        pid, suffix, cell, band, kind = m.groups()
        visit = pid + suffix
        if visit not in visits or band.upper() not in BANDS:
            continue
        size = int(p["size"])
        if size <= 0:
            raise ValueError(f"Unknown byte count for {name}")
        pair = pairs[(visit, cell.lower(), band.upper())]
        role = "catalog" if kind.lower().endswith("parquet") else "image"
        product = {"name": name, "size": size, "uri": str(p["uri"])}
        if role in pair and pair[role] != product:
            raise ValueError(f"Conflicting versions of {name}")
        pair[role] = product
    rows = []
    for (visit, cell, band), pair in sorted(pairs.items()):
        if "image" in pair:
            rows.append(
                dict(
                    **pair["image"],
                    visit=visit,
                    cell=cell,
                    band=band,
                    dataset=visits[visit][0],
                    catalog=pair.get("catalog"),
                )
            )
    if not any(row["catalog"] for row in rows):
        raise RuntimeError(
            "No matching prompt L3/L4 pairs. Check RDox visits and MAST inventory."
        )
    if pilot:
        # Keep whole tiles across filters and visits, favoring broad coverage.
        bands = defaultdict(set)
        for row in rows:
            if row["catalog"]:
                bands[row["cell"]].add(row["band"])
        chosen = set(sorted(bands, key=lambda x: (-len(bands[x]), x))[:pilot])
        rows = [r for r in rows if r["cell"] in chosen]
    return rows


def discover(preset, pilot):
    from astroquery.mast import MastMissions

    visits = visit_lists(preset)
    api = MastMissions(mission="roman_wfi")
    rows = pair_products(products(api, visits), visits, pilot)
    missing = sorted(set(visits) - {r["visit"] for r in rows})
    return rows, missing


def read_catalog(path, band, file_index):
    schema = pq.read_schema(path)
    columns = {name.lower(): name for name in schema.names}

    def column(*names):
        return next((columns[k] for k in names if k in columns), None)

    suffix = band.lower()
    extended = column("is_extended", f"is_extended_{suffix}")
    if not extended:
        raise ValueError(f"{path}: missing is_extended in {schema.names}")
    coords = [
        (columns[a], columns[d])
        for a, d in [("ra_centroid", "dec_centroid"), ("ra", "dec")]
        if a in columns and d in columns
    ]
    if not coords:
        raise ValueError(f"Missing ICRS coordinates in {path}")
    flags = column("image_flags")
    flux = column("kron_flux", f"kron_{suffix}_flux")
    error = column("kron_flux_err", f"kron_{suffix}_flux_err")
    wanted = {extended, flags, flux, error} | {k for pair in coords for k in pair}
    table = pq.ParquetFile(path).read(columns=sorted(wanted - {None}))

    def floats(name):
        return np.asarray(table[name].to_numpy(), dtype=float)

    ra, dec = map(floats, coords[0])
    if len(coords) > 1:
        bad = ~np.isfinite(ra) | ~np.isfinite(dec)
        ra, dec = (np.where(bad, floats(k), v) for k, v in zip(coords[1], (ra, dec)))
    keep = (floats(extended) == 1) & np.isfinite(ra) & (np.abs(dec) <= 90)
    out = np.empty(int(keep.sum()), dtype=CANDIDATE)
    out["ra"], out["dec"] = ra[keep] % 360, dec[keep]
    out["row"], out["file"] = np.flatnonzero(keep), file_index
    out["flags"] = np.nan_to_num(floats(flags)[keep], nan=-1) if flags else -1
    out["snr"] = -np.inf
    if flux and error:
        f, e = floats(flux)[keep], floats(error)[keep]
        np.divide(f, e, out=out["snr"], where=np.isfinite(f) & np.isfinite(e) & (e > 0))
    return out


def unit_vectors(ra, dec):
    a, d = np.deg2rad(ra), np.deg2rad(dec)
    return np.stack((np.cos(d) * np.cos(a), np.cos(d) * np.sin(a), np.sin(d)), axis=-1)


def match(detections):
    """Greedy spherical match to a fixed detection, never a friends-of-friends chain."""
    if not len(detections):
        raise RuntimeError("No extended L4 candidates in selected skycells")
    order = np.lexsort(
        (
            detections["row"],
            detections["file"],
            -detections["snr"],
            detections["flags"] != 0,
        )
    )
    data = detections[order]
    xyz = unit_vectors(data["ra"], data["dec"])
    tree = cKDTree(xyz)
    radius = 2 * np.sin(np.deg2rad(MATCH_ARCSEC / 3600) / 2)
    assigned = np.zeros(len(data), dtype=bool)
    nmatch = np.zeros(len(data), dtype="i4")
    for i, point in enumerate(xyz):
        if assigned[i]:
            continue
        used = {data["file"][i]}
        assigned[i] = True
        neighbors = tree.query_ball_point(point, radius)
        for j in sorted(neighbors, key=lambda j: (np.linalg.norm(point - xyz[j]), j)):
            file = data["file"][j]
            if not assigned[j] and file not in used:
                assigned[j] = True
                used.add(file)
        nmatch[i] = len(used)
    selected = nmatch > 0
    parents = np.empty(selected.sum(), dtype=CANDIDATE.descr + [("matches", "i4")])
    for name in CANDIDATE.names:
        parents[name] = data[name][selected]
    parents["matches"] = nmatch[selected]
    return parents


def candidates(args):
    root, i, row = args
    path = fetch(row["catalog"], root / "raw")
    return read_catalog(path, row["band"], i)
