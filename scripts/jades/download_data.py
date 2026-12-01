"""Download the version-pinned JADES DR5 input manifest, resumably.

The manifest is deliberately explicit: the temporary UCSC directory structure
must not silently change which FITS products a scientific build consumes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import Request, urlopen


def input_path(raw_root: Path, value: str) -> Path:
    part = Path(value)
    if part.is_absolute() or part.anchor or ".." in part.parts:
        raise ValueError(f"Manifest paths must be relative to raw root: {value}")
    path = raw_root / part
    if not path.resolve().is_relative_to(raw_root.resolve()):
        raise ValueError(f"Manifest path escapes raw root: {value}")
    return path


def download_file(
    url: str, destination: Path, sha256: str | None = None, size: int | None = None
) -> Path:
    destination.parent.mkdir(parents=True, exist_ok=True)
    if destination.is_file():
        if (
            destination.stat().st_size > 0
            and (size is None or destination.stat().st_size == size)
            and (sha256 is None or file_hash(destination) == sha256)
        ):
            return destination
        raise ValueError(f"Existing file failed integrity checks: {destination}")
    temporary = destination.with_name(destination.name + ".part")
    offset = temporary.stat().st_size if temporary.exists() else 0
    if not offset or size != offset:
        headers = {"User-Agent": "MMU-JADES-DR5/1.0"}
        if offset:
            headers["Range"] = f"bytes={offset}-"
        with urlopen(Request(url, headers=headers), timeout=120) as response:
            partial = response.status == 206
            if partial and not response.headers.get("Content-Range", "").startswith(
                f"bytes {offset}-"
            ):
                raise ValueError(f"Server returned an unexpected byte range for {url}")
            length = response.headers.get("Content-Length")
            expected = (
                (offset if partial else 0) + int(length) if length is not None else None
            )
            with temporary.open("ab" if partial else "wb") as out:
                while block := response.read(8 * 1024 * 1024):
                    out.write(block)
            if expected is not None and temporary.stat().st_size != expected:
                raise OSError(f"Incomplete transfer for {destination}; rerun to resume")
    if size is not None and temporary.stat().st_size != size:
        raise ValueError(f"Size mismatch for {temporary}")
    if sha256 is not None and file_hash(temporary) != sha256:
        raise ValueError(f"SHA256 mismatch for {temporary}")
    os.replace(temporary, destination)
    return destination


def file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while block := stream.read(8 * 1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def fetch_manifest(manifest_path: Path, raw_root: Path, *, jobs: int = 1) -> None:
    manifest = json.loads(manifest_path.read_text())
    if manifest.get("release") != "JADES_DR5":
        raise ValueError("Only a pinned JADES_DR5 manifest is supported")
    files = manifest.get("files", [])
    if not files:
        raise ValueError("Manifest has no files; inspect DR5 URLs before downloading")
    targets = [input_path(raw_root, entry["path"]) for entry in files]
    if len(set(targets)) != len(targets):
        raise ValueError("Manifest contains duplicate download paths")

    def fetch(item):
        entry, target = item
        download_file(entry["url"], target, entry.get("sha256"), entry.get("size"))
        print(f"OK {target}", flush=True)

    with ThreadPoolExecutor(max_workers=jobs) as pool:
        for _ in pool.map(fetch, zip(files, targets)):
            pass


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--raw-root", type=Path, required=True)
    parser.add_argument(
        "--jobs", type=int, default=1, help="Number of parallel downloads"
    )
    arguments = parser.parse_args()
    if arguments.jobs < 1:
        parser.error("--jobs must be positive")
    fetch_manifest(arguments.manifest, arguments.raw_root, jobs=arguments.jobs)


if __name__ == "__main__":
    main()
