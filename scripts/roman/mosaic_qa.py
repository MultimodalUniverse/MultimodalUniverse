"""Streaming counts and a bounded gallery for local QA and W&B."""

import csv
import hashlib
import json
from collections import Counter

import h5py
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from archive import BANDS
from auto import stage
from mosaic_images import SCALE
from PIL import Image, ImageDraw, ImageFont

SNR = np.array([3, 5, 10, 20, 30, 50, 100])
DEPTH = np.arange(20.0, 31.0, 0.5)
SCOPES = (*BANDS, "any")
GALLERY_BINS = [5, 10, 20, 50, 100]


def preview_tile(run, path, previewed):
    """Show the first usable single-visit stamps before all tiles are ready."""
    import wandb

    with h5py.File(path) as h:
        band = h.attrs["band"]
        if band in previewed:
            return
        indices = np.flatnonzero(h["center"][:])[:6]
        if not len(indices):
            return
        images = []
        for i in indices:
            f = h["flux"][i]
            use = h["ivar"][i] > 0
            sky = np.median(f[use])
            sigma = max(1e-12, 1.4826 * np.median(np.abs(f[use] - sky)))
            gray = np.arcsinh(np.maximum((f - sky) / sigma, 0) / 3)
            norm = max(1.0, np.percentile(gray[use], 99.95))
            pixels = np.flipud(
                np.where(use, 255 * np.clip(gray / norm, 0, 1), 0)
            ).astype("u1")
            images.append(
                wandb.Image(
                    Image.fromarray(pixels), caption=f"{band} · Roman-{h['id'][i]:012d}"
                )
            )
        run.log({f"first_visit/{band}": images})
        previewed.add(band)


def thresholds(snr, depth):
    """Count once per object in 'any', requiring both tests in the same band."""
    grid = np.zeros((len(SCOPES), len(SNR), len(DEPTH)), dtype="i8")
    for j, s in enumerate(SNR):
        quality = np.where(snr >= s, depth, -np.inf)
        quality = np.where(np.isfinite(quality), quality, -np.inf)
        values = np.column_stack((quality, quality.max(axis=1)))
        grid[:, j, :] = (values[:, :, None] >= DEPTH).sum(axis=0)
    return grid


def image_panel(h, i):
    """RGB uses the reddest, middle and bluest available measured channels."""
    from matplotlib import font_manager

    path = font_manager.findfont("DejaVu Sans")
    label = ImageFont.truetype(path, 16)
    title = ImageFont.truetype(path, 19)
    flux, valid = h["image_array"][i], ~h["image_mask"][i]
    snr = h["snr"][i]
    bands = np.flatnonzero(h["band_present"][i])
    panel = Image.new("RGB", (1072, 460), "#09111d")
    draw = ImageDraw.Draw(panel)
    draw.text((16, 12), h["object_id"][i].decode(), font=title, fill="#f3f6fa")
    planes = np.zeros_like(flux)
    noise = []
    for b in bands:
        pixels = flux[b][valid[b]]
        median = np.median(pixels)
        planes[b] = np.where(valid[b], flux[b] - median, 0)
        noise.append(1.4826 * np.median(np.abs(pixels - median)))

    def stretch(rgb, soft):
        # Shared intensity stretch keeps color ratios in the bright core.
        rgb = np.maximum(0, rgb.astype(float))
        intensity = rgb.mean(axis=-1, keepdims=True)
        soft = max(float(soft), 1e-12)
        top = max(soft * 8, float(np.percentile(intensity, 99.93)))
        factor = np.arcsinh(intensity / soft) / np.arcsinh(top / soft)
        mapped = rgb * factor / np.maximum(intensity, 1e-12)
        mapped /= np.maximum(1, mapped.max(axis=-1, keepdims=True))
        return Image.fromarray((255 * np.flipud(mapped)).astype("u1"))

    red, blue = bands[-1], bands[0]
    green = bands[len(bands) // 2]
    if len(bands) == 2:
        mid = (planes[red] + planes[blue]) / 2
        channels = f"{BANDS[red]} / mean / {BANDS[blue]}"
    else:
        mid = planes[green]
        channels = " / ".join(BANDS[b] for b in (red, green, blue))
    if len(bands) == 1:
        channels = BANDS[blue] + " monochrome"
    rgb = np.stack((planes[red], mid, planes[blue]), axis=-1)
    panel.paste(
        stretch(rgb, np.median(noise) * 3).resize((368, 368), Image.Resampling.LANCZOS),
        (16, 47),
    )
    draw.text((16, 425), channels, font=label, fill="#b5cbe5")
    draw.line((28, 399, 28 + round(368 / 160 / SCALE), 399), fill="white", width=3)
    draw.text((28, 373), '1"', font=label, fill="white")
    for b, band in enumerate(BANDS):
        x, y = 404 + 166 * (b % 4), 47 + 201 * (b // 4)
        if b in bands:
            single = np.repeat(planes[b, :, :, None], 3, axis=-1)
            panel.paste(stretch(single, 3 * noise[list(bands).index(b)]), (x, y))
            caption = f"{band}  {snr[b]:.1f}" if np.isfinite(snr[b]) else f"{band}  n/a"
        else:
            draw.rectangle((x, y, x + 159, y + 159), fill="#121f31")
            caption = band + "  —"
        draw.text(
            (x + 1, y + 165),
            caption,
            font=label,
            fill="#ddeafe" if b in bands else "#8190a7",
        )
    draw.text(
        (404, 12),
        "Roman WFI    /    aperture S/N by filter",
        font=title,
        fill="#b5cbe5",
    )
    return panel


def plot_counts(grid, path):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import MaxNLocator

    fig, axes = plt.subplots(1, 2, figsize=(14, 5.6), layout="constrained")
    step = np.where(SNR == 5)[0][0]
    for b, band in enumerate(SCOPES):
        axes[0].plot(
            DEPTH,
            grid[b, step],
            label=band if band != "any" else "Any band",
            color="#142438" if band == "any" else None,
            lw=3 if band == "any" else 1.8,
        )
    axes[0].set(
        xlabel="Minimum local 5σ depth (AB mag)",
        ylabel="Candidate galaxies",
        title="Aperture S/N ≥ 5",
    )
    axes[0].yaxis.set_major_locator(MaxNLocator(integer=True))
    axes[0].legend(ncol=3, fontsize=8, frameon=False)
    axes[0].grid(alpha=0.15)
    values = grid[-1, :, ::2]
    axes[1].imshow(np.log10(1 + values), cmap="magma", aspect="auto", vmin=0)
    axes[1].set_xticks(range(values.shape[1]), DEPTH[::2].astype(int))
    axes[1].set_yticks(range(len(SNR)), SNR)
    axes[1].set(
        xlabel="Minimum local 5σ depth (AB mag)",
        ylabel="Minimum aperture S/N",
        title="Unique candidates meeting both cuts in one band",
    )
    for (j, k), v in np.ndenumerate(values):
        axes[1].text(
            k,
            j,
            f"{v:,}",
            ha="center",
            va="center",
            fontsize=7,
            color="black"
            if np.log10(1 + v) > 0.65 * np.log10(1 + values.max())
            else "white",
        )
    fig.savefig(path, dpi=145)
    plt.close(fig)


class Report:
    def __init__(self, root, run):
        self.root, self.run = root, run
        (root / "gallery").mkdir(exist_ok=True)
        self.grid = np.zeros((len(SCOPES), len(SNR), len(DEPTH)), dtype="i8")
        self.hist = Counter()
        self.by_band = np.zeros(len(BANDS), dtype="i8")
        self.measured = np.zeros_like(self.by_band)
        self.snr_counts = np.zeros((len(SCOPES), len(SNR)), dtype="i8")
        self.depth_counts = np.zeros((len(SCOPES), len(DEPTH)), dtype="i8")
        self.samples = {}
        self.total = self.size = self.no_metric = 0

    def consume(self, path):
        self.size += path.stat().st_size
        with h5py.File(path) as h:
            snr, depth = h["snr"][:], h["depth_5sigma_ab"][:]
            self.total += len(snr)
            self.hist.update(map(int, h["n_filters"][:]))
            self.by_band += h["band_present"][:].sum(axis=0)
            self.measured += np.isfinite(snr).sum(axis=0)
            self.no_metric += int((~np.isfinite(snr)).all(axis=1).sum())
            self.grid += thresholds(snr, depth)
            for vals, cuts, counts in (
                (snr, SNR, self.snr_counts),
                (depth, DEPTH, self.depth_counts),
            ):
                ok = vals[:, :, None] >= cuts
                counts[:-1] += ok.sum(axis=0)
                counts[-1] += ok.any(axis=1).sum(axis=0)
            best = np.where(np.isfinite(snr), snr, -np.inf).max(axis=1)
            bins = np.searchsorted(GALLERY_BINS, best, side="right")
            # Keep one high-coverage example and three unselected examples per S/N bin.
            clean = h["image_flags"][:] == 0
            n_detected = (snr >= 5).sum(axis=1)
            for i, ident in enumerate(h["object_id"][:]):
                if not np.isfinite(best[i]):
                    continue
                rank = hashlib.blake2b(ident, digest_size=8).digest()
                bucket = self.samples.setdefault(int(bins[i]), [])
                bucket.append(((int(n_detected[i]), bool(clean[i]), rank), path, i))
                first = max(bucket)
                bucket.remove(first)
                bucket.sort(key=lambda item: item[0][-1])
                bucket[:] = [first, *bucket[:3]]
            if not self.samples and not hasattr(self, "fallback"):
                self.fallback = (b"", path, 0)
            with stage(
                self.root
                / "metrics"
                / (path.parent.name + "-" + path.stem + ".parquet")
            ) as dest:
                table = {
                    k: h[k][:]
                    for k in ("ra", "dec", "n_filters", "n_extended", "image_flags")
                }
                table["object_id"] = [s.decode() for s in h["object_id"][:]]
                for k in (
                    "band_present",
                    "snr",
                    "depth_5sigma_ab",
                    "aperture_flux",
                    "n_visits",
                ):
                    array = h[k][:]
                    for b, name in enumerate(BANDS):
                        table[f"{name}_{k}"] = array[:, b]
                pq.write_table(pa.table(table), dest)

    def progress(self, step, total):
        if not self.run:
            return
        import wandb

        payload = {
            "progress/shards": step,
            "progress/fraction_written": step / total,
            "counts/candidates": self.total,
            "storage/mmu_GB": self.size / 1e9,
        }
        for j, s in enumerate(SNR):
            payload[f"counts/any_snr_ge_{s}"] = int(self.snr_counts[-1, j])
        for b, band in enumerate(BANDS):
            payload[f"coverage/{band}"] = int(self.by_band[b])
            payload[f"snr_ge_10/{band}"] = int(self.snr_counts[b, list(SNR).index(10)])
        for k, d in enumerate(DEPTH):
            if d.is_integer() and 23 <= d <= 29:
                payload[f"counts/any_depth_ge_{int(d)}"] = int(self.depth_counts[-1, k])
        if step == 1 or step % 100 == 0:
            samples = [
                self.samples[k][0] for k in sorted(self.samples, reverse=True)[:3]
            ]
            if not samples:
                samples = [self.fallback]
            images = []
            for _, path, i in samples:
                with h5py.File(path) as h:
                    images.append(
                        wandb.Image(
                            image_panel(h, i), caption=h["object_id"][i].decode()
                        )
                    )
            payload["gallery/preview"] = images
        self.run.log(payload)

    def finish(self, info):
        info.update(
            candidates=self.total,
            candidates_without_snr=self.no_metric,
            by_n_filters={str(k): v for k, v in sorted(self.hist.items())},
            mmu_hdf5_bytes=self.size,
            by_band=dict(zip(BANDS, map(int, self.by_band))),
            measured_by_band=dict(zip(BANDS, map(int, self.measured))),
        )
        rows = []
        for b, scope in enumerate(SCOPES):
            for j, s in enumerate(SNR):
                rows.append([scope, int(s), None, int(self.snr_counts[b, j])])
                for k, d in enumerate(DEPTH):
                    rows.append([scope, int(s), float(d), int(self.grid[b, j, k])])
            for k, d in enumerate(DEPTH):
                rows.append([scope, None, float(d), int(self.depth_counts[b, k])])
        cols = ["band", "min_snr", "min_depth_5sigma_ab", "candidates"]
        with (
            stage(self.root / "counts.csv") as dest,
            dest.open("w", newline="") as stream,
        ):
            writer = csv.writer(stream)
            writer.writerow(cols)
            writer.writerows(rows)
        plot = self.root / "counts.png"
        plot_counts(self.grid, plot)
        samples = [
            sample
            for k in sorted(self.samples, reverse=True)
            for sample in self.samples[k]
        ]
        gallery = []
        for _, path, i in samples or [self.fallback]:
            with h5py.File(path) as h:
                ident = h["object_id"][i].decode()
                panel = image_panel(h, i)
                panel.save(self.root / "gallery" / (ident + ".png"))
                if self.run:
                    import wandb

                    gallery.append(
                        [
                            ident,
                            int(h["n_filters"][i]),
                            wandb.Image(panel),
                            *[
                                float(x) if np.isfinite(x) else None
                                for x in h["snr"][i]
                            ],
                        ]
                    )
        with stage(self.root / "summary.json") as dest:
            dest.write_text(json.dumps(info, indent=2))
        if self.run:
            import wandb

            self.run.log(
                {
                    "quality/selection": wandb.Image(str(plot)),
                    "quality/counts": wandb.Table(columns=cols, data=rows),
                    "gallery/cutouts": wandb.Table(
                        columns=["object_id", "bands", "image", *BANDS], data=gallery
                    ),
                }
            )
            self.run.summary.update(info)
        print(json.dumps(info, indent=2), flush=True)
