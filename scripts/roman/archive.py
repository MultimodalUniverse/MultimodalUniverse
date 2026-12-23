"""Discover curated commissioning visits and retrieve L2 imaging from MAST."""

import csv
import io
import json
import os
import re
import tempfile
import time
from collections import Counter
from pathlib import Path
from urllib.parse import urljoin

import requests

RDOX = "https://roman-docs.stsci.edu/roman-news-hub/roman-commissioning-datasets"
BANDS = ("F062", "F087", "F106", "F129", "F146", "F158", "F184", "F213")
PRESETS = {
    "galaxy-fields": "ADFGHIO",
    "all-curated": "ABCDEFGHIJKLMNOPQR",
    "cosmos": "G",
    "abell3128": "F",
}
FILE = re.compile(r"r(\d{19})_\d+_wfi\d+_(f\d{3})_cal\.asdf", re.IGNORECASE)


def get_text(url):
    reply = requests.get(url, timeout=90)
    reply.raise_for_status()
    return reply.content.decode("utf-8-sig")


def visit_lists(preset):
    from bs4 import BeautifulSoup

    page = BeautifulSoup(get_text(RDOX), "html.parser")
    visits = {}
    for code in PRESETS[preset]:
        name = f"visits_{code}.csv"
        link = next(
            (
                a
                for a in page.select("a[href]")
                if name in a["href"] or name in a.get_text(strip=True)
            ),
            None,
        )
        if link is None:
            raise ValueError(f"Missing {name} in RDox")
        rows = csv.DictReader(io.StringIO(get_text(urljoin(RDOX, link["href"]))))
        for row in rows:
            visit = row["visit_id"].strip()
            if not re.fullmatch(r"\d{19}", visit):
                raise ValueError(f"Invalid visit identifier in {name}: {visit}")
            if row["exposure_type"].strip() != "WFI_IMAGE":
                continue
            if preset == "abell3128" and not visit.startswith("01061"):
                continue
            if preset == "galaxy-fields" and code == "F" and visit.startswith("01059"):
                continue  # Gum 31 is a Galactic nebula.
            visits[visit] = (code, row["start_utc"][:10])
    return visits


def plan(root, preset, pilot=0):
    from astroquery.mast import MastMissions

    visits = visit_lists(preset)
    api = MastMissions(mission="roman_wfi")
    names = set(map(str, api.get_column_list()["name"]))
    normalized = {n.lower().replace("_", ""): n for n in names}
    field = next(
        (
            normalized[f]
            for f in (
                "program",
                "programid",
                "programnumber",
                "proposalid",
                "proposalnumber",
            )
            if f in normalized
        ),
        None,
    )
    if field is None:
        raise RuntimeError(f"No program identifier in MAST schema: {sorted(names)}")
    found = {}
    for pid in sorted({v[:5] for v in visits}):
        key = api.get_dataset_kwd()
        offset = 0
        while True:
            obs = api.query_criteria(
                **{field: [pid, str(int(pid))]}, limit=500, sort_by=key, offset=offset
            )
            if not len(obs):
                break
            for p in api.get_product_list(obs):
                name = str(p["filename"])
                match = FILE.fullmatch(name)
                if not match or match[1] not in visits:
                    continue
                band = match[2].upper()
                if band not in BANDS:
                    continue
                size = int(p["size"])
                if size <= 0:
                    raise ValueError(f"Missing archive byte count: {name}")
                group, date = visits[match[1]]
                found[name] = {
                    "name": name,
                    "uri": str(p["uri"]),
                    "band": band,
                    "size": size,
                    "dataset": group,
                    "date": date,
                    "visit": match[1],
                }
            offset += len(obs)
            if len(obs) < 500:
                break
    rows = [found[n] for n in sorted(found)]
    if not rows:
        raise RuntimeError("MAST returned no matching L2 files")
    if pilot:
        groups = {}
        for row in sorted(rows, key=lambda r: r["date"], reverse=True):
            groups.setdefault(row["band"], []).append(row)
        rows = [
            g[i]
            for i in range(max(map(len, groups.values())))
            for g in groups.values()
            if i < len(g)
        ][:pilot]
    print("Detector files per filter:", dict(Counter(r["band"] for r in rows)))
    print(f"{len(rows)} files; {sum(r['size'] for r in rows) / 1e9:.3f} GB to fetch")
    print(
        "Visits with no selected product:",
        len(set(visits) - {r["visit"] for r in rows}),
    )
    root.mkdir(exist_ok=True, parents=True)
    payload = json.dumps(rows, indent=2)
    path = root / "manifest.json"
    with tempfile.NamedTemporaryFile(mode="w", dir=root, delete=False) as tmp:
        tmp.write(payload)
    try:
        try:
            os.link(tmp.name, path)
        except FileExistsError:
            if path.read_text() != payload:
                raise RuntimeError("Inventory changed. Use a fresh run directory.")
    finally:
        Path(tmp.name).unlink()


def fetch(row, raw):
    raw.mkdir(exist_ok=True, parents=True)
    dest = raw / row["name"]
    if dest.is_file() and dest.stat().st_size == row["size"]:
        return dest
    from astroquery.mast import MastMissions

    api = MastMissions(mission="roman_wfi")
    for attempt in range(3):
        try:
            with tempfile.TemporaryDirectory(dir=raw) as tmp:
                path = Path(tmp) / dest.name
                status, _, _ = api.download_file(row["uri"], local_path=str(path))
                if status != "COMPLETE" or path.stat().st_size != row["size"]:
                    raise OSError(f"Incomplete product: {dest.name}")
                magic = b"PAR1" if dest.suffix.lower() == ".parquet" else b"#ASDF"
                with path.open("rb") as f:
                    if f.read(len(magic)) != magic:
                        raise ValueError(f"Invalid product header: {dest.name}")
                os.replace(path, dest)
            return dest
        except Exception:
            if attempt == 2:
                raise
            time.sleep(2 ** (attempt + 1))
