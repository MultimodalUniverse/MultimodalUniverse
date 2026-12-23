"""Read-only monitor for submit_quality.sh cutouts and its dependent HATS job.

Run with the extraction environment (NumPy and h5py) and the quality output
directory as argument. Leave it running to estimate the recent processing rate.
"""

import argparse
import json
import os
import re
import subprocess
import sys
import time
from collections import Counter, deque
from pathlib import Path

import h5py
import numpy as np


def read(path, limit=65536):
    try:
        with path.open("rb") as f:
            f.seek(max(0, f.seek(0, 2) - limit))
            return f.read().decode(errors="replace").strip()
    except FileNotFoundError:
        return ""


def progress(n, total):
    f = n / total if total else 0
    return f"[{'#' * int(f * 20):20}] {100 * f:6.2f}%  {n:,} / {total:,}"


def command(*args):
    try:
        return subprocess.check_output(
            args, text=True, timeout=6, stderr=subprocess.DEVNULL
        ).splitlines()
    except (OSError, subprocess.SubprocessError):
        return []


def seconds(clock):
    match = re.fullmatch(r"(?:(\d+)-)?(?:(\d+):)?(\d+):(\d+)", clock)
    if match:
        d, h, m, s = map(int, match.groups("0"))
        return d * 86400 + h * 3600 + m * 60 + s


class Jobs:
    def __init__(self):
        self.finished = {}
        self.dependent = {}

    def show(self, root):
        # Match jobs by this run's log IDs, even if several Roman runs coexist.
        ids = {}
        for stage in ("cutouts", "hats"):
            logs = (root / "logs").glob(f"{stage}-*.log")
            ids[stage] = max(
                (
                    int(p.stem.split("-")[-1])
                    for p in logs
                    if p.stem.split("-")[-1].isdigit()
                ),
                default=0,
            )

        active = {}
        for line in command(
            "squeue",
            "--me",
            "-h",
            "-n",
            "roman-cutouts,roman-quality-hats",
            "-o",
            "%i|%j|%T|%M|%L|%R|%E",
        ):
            parts = [s.strip() for s in line.split("|")]
            if len(parts) != 7 or not parts[0].isdigit():
                continue
            job, name, state, elapsed, left, reason, deps = parts
            active[int(job)] = (
                f"{state}  elapsed {elapsed}  left {left}  {reason}",
                left,
            )
            if name == "roman-quality-hats" and re.search(
                rf"\bafterok:{ids['cutouts']}\b", deps
            ):
                self.dependent[ids["cutouts"]] = int(job)
        # A pending dependency has no log yet. Ignore HATS logs of older attempts.
        if ids["cutouts"] and ids["hats"] < ids["cutouts"]:
            ids["hats"] = self.dependent.get(ids["cutouts"], 0)

        missing = [
            str(i)
            for i in ids.values()
            if i and i not in active and i not in self.finished
        ]
        if missing:
            for line in command(
                "sacct",
                "-n",
                "-X",
                "-P",
                "-j",
                ",".join(missing),
                "--format=JobIDRaw,State,Elapsed,ExitCode",
            ):
                fields = line.strip().split("|")
                if len(fields) == 4 and fields[0] in missing:
                    job, state, elapsed, code = fields
                    if state.partition(" ")[0] in {
                        "COMPLETED",
                        "FAILED",
                        "CANCELLED",
                        "TIMEOUT",
                        "NODE_FAIL",
                        "OUT_OF_MEMORY",
                        "PREEMPTED",
                    }:
                        self.finished[int(job)] = (
                            f"{state}  elapsed {elapsed}  exit {code}"
                        )

        for stage, job in ids.items():
            if not job:
                print(f"{stage:8} awaiting log / job ID")
                continue
            status = (
                active[job][0]
                if job in active
                else self.finished.get(job, "Slurm unavailable")
            )
            print(f"{stage:8} {job}  {status}")
            path = root / "logs" / f"{stage}-{job}.log"
            log = read(path)
            if stage == "hats":
                lines = [s.strip() for s in log.splitlines() if s.strip()]
                if lines:
                    print("  ", lines[-1][:115])
            else:
                matches = re.findall(r"Tile \d+/\d+, \d+ usable candidates", log)
                if matches:
                    print("  ", matches[-1])
            errors = re.findall(
                r"(?im)^.*(?:Error:|slurmstepd: error|TIME LIMIT|Traceback).*", log
            )
            if errors:
                print("   Check log:", errors[-1][-130:])
        return seconds(active.get(ids["cutouts"], ("", ""))[1])


def plan(root):
    # Reproduce quality.extract's group sizes once, without loading the entire parent table.
    manifest = json.loads((root / "mosaics.json").read_text())
    parents = np.load(root / "parents.npy", mmap_mode="r")
    counts = Counter()
    for i, n in enumerate(np.bincount(parents["file"])):
        if n:
            counts[manifest["rows"][i]["cell"]] += int(n)
    return manifest["config"]["snr"], counts


def measure(root, marker):
    # The producer atomically publishes the marker only after closing all its shards.
    bands = Counter()
    size = 0
    for name in json.loads(marker.read_text()):
        path = root / name
        with h5py.File(path, "r") as f:
            bands.update(
                {i: int(n) for i, n in enumerate(np.bincount(f["n_filters"][:])) if n}
            )
        size += path.stat().st_size
    return bands, size


class Monitor:
    def __init__(self, root):
        self.root = root
        self.jobs = Jobs()
        self.counts = None
        self.completed = set()
        self.examined = self.size = 0
        self.bands = Counter()
        self.history = deque()

    def update(self, left):
        root = self.root
        if not (root / "parents.npy").exists():
            print("Waiting for extraction plan (parents.npy)")
            return
        if self.counts is None:
            self.snr, self.counts = plan(root)
        for marker in (root / "tiles").glob("*.json"):
            cell = marker.stem
            if cell in self.completed or cell not in self.counts:
                continue
            try:
                bands, size = measure(root, marker)
            except (OSError, KeyError, ValueError) as exc:
                print(f"Retrying {cell} on next refresh: {exc}")
                continue
            self.bands.update(bands)
            self.size += size
            self.examined += self.counts[cell]
            self.completed.add(cell)

        total = sum(self.counts.values())
        saved = sum(self.bands.values())
        print(f"\nRoman L4  S/N >= {self.snr}")
        print("Tiles      ", progress(len(self.completed), len(self.counts)))
        print("Examined   ", progress(self.examined, total))
        if self.examined:
            print(
                f"Saved       {saved:,} cutouts  ({saved / self.examined:.1%} retained)"
                f"  |  HDF5 {self.size / 1e9:,.2f} GB"
            )
            print(
                "Bands       ",
                "  ".join(f"{k}: {v:,}" for k, v in sorted(self.bands.items())),
            )
        if self.examined == total:
            print("All tiles accounted for. Waiting for summary.json.")
            return

        now = time.monotonic()
        self.history.append((now, self.examined, len(self.completed)))
        while len(self.history) > 2 and self.history[1][0] < now - 1800:
            self.history.popleft()
        start, first, tiles = self.history[0]
        if now - start >= 60 and len(self.completed) - tiles >= 3:
            rate = (self.examined - first) / (now - start)
            eta = (total - self.examined) / rate
            print(
                f"Recent      {rate:,.1f} candidates/s  |  cutouts ETA ~{eta / 3600:.2f} h"
                " (variable tile density)"
            )
            if left is not None and eta > left:
                print(
                    "WARNING: projected extraction time exceeds remaining Slurm time."
                )
        else:
            print("ETA         waiting for >= 60 s and 3 new tiles in the last 30 min")

    def refresh(self):
        print(time.strftime("%Y-%m-%d %H:%M:%S"), " | ", self.root)
        left = self.jobs.show(self.root)
        summary = json.loads(read(self.root / "summary.json", 2**20) or "{}")
        hats = json.loads(read(self.root / "hats-summary.json") or "{}")
        if summary:
            print(
                f"\nMMU complete: {summary['candidates']:,} cutouts"
                f"  |  HDF5 {summary['mmu_hdf5_bytes'] / 1e9:,.2f} GB"
            )
            print("Bands:", summary["by_n_filters"])
        else:
            self.update(left)
        tracking = read(self.root / "tracking.txt")
        if tracking:
            print("W&B:", tracking)
        if (
            hats.get("validated")
            and summary
            and hats["candidates"] == summary["candidates"]
        ):
            print(
                f"HATS validated: {hats['candidates']:,} rows  |  {hats['collection']}"
            )
            return True
        print("HATS validation pending")
        return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "root", nargs="?", type=Path, default=os.getenv("ROMAN_QUALITY_ROOT")
    )
    parser.add_argument(
        "--interval", type=int, default=30, help="seconds between refreshes"
    )
    parser.add_argument("--once", action="store_true", help="print a single snapshot")
    args = parser.parse_args()
    if not args.root or not args.root.is_dir():
        parser.error("Pass the existing quality directory or set ROMAN_QUALITY_ROOT")
    if args.interval < 5:
        parser.error("Use an interval of at least 5 seconds")
    monitor = Monitor(args.root)
    while True:
        if sys.stdout.isatty() and not args.once:
            print("\033[2J\033[H", end="")
        try:
            if monitor.refresh():
                break
        except (OSError, ValueError, KeyError) as exc:
            print("Unable to read run:", exc)
            if args.once:
                raise SystemExit(1) from exc
        if args.once:
            break
        print(
            f"\nRefresh {args.interval}s  |  Ctrl+C stops monitoring only", flush=True
        )
        time.sleep(args.interval)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
