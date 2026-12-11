---
pretty_name: LOFAR LoTSS-DR3 — Multimodal Universe (HATS)
license: cc-by-sa-4.0
size_categories:
- 10M<n<100M
tags:
- astronomy
- radio
- lofar
- lotss
- multimodal-universe
- image
- tabular
- hats
configs:
- config_name: default
  data_files:
  - split: train
    path: lotss_dr3/dataset/Norder=*/Dir=*/Npix=*.parquet
---

<div align="center">
<img src="example_figure.png" width="760">
</div>

# LOFAR LoTSS-DR3 — Multimodal Universe (HATS)

Full-footprint **144 MHz (120–168 MHz)** multi-scale radio imaging cutouts and PyBDSF v1.0 source + Gaussian catalogues from the **LOFAR Two-metre Sky Survey Data Release 3 (LoTSS-DR3; Shimwell et al. 2026)** covering **88% of the northern sky (19,035 deg²)** in **HATS/Parquet** format for the [Multimodal Universe](https://github.com/MultimodalUniverse/MultimodalUniverse).

| Metric | Value |
| :--- | ---: |
| **Sky coverage** | 19,035 deg² (88% of northern sky; all 1,580 `NSIDE=16` HEALPix mosaics) |
| **Primary sources (`LoTSS_DR3_v1.0.srl.fits`)** | **13,667,877** (`13,667,847` unique `Source_Name`s) |
| **Nested Gaussians (`LoTSS_DR3_v1.0.gaul.fits`)** | **16,943,656** |
| **Primary HATS catalog (`lotss_dr3/`)** | **680 GiB** across 18,849 HEALPix partitions (`~52 KiB/row` compressed) |
| **Default `10″` margin (`lotss_dr3_10arcs/`)** | **26 GiB** across 18,821 partitions |
| **Compact-source peak flux QC ratio** | **1.0061** (9,906 strided sources across `6″` & `9″` tiles) |

<div align="center">
<img src="skymap.png" width="600">
</div>

Each row pairs:
- `image`: high-resolution `128×128` cutout (`1.5″/pix`, `3.2′×3.2′` FOV, `6″` beam for Dec ≥ 10° and `9″` for Dec < 10°)
- `image_lowres`: low-resolution `64×64` cutout (`4.5″/pix`, `4.8′×4.8′` FOV, `20″` beam)
- `gaussians`: nested PyBDSF v1.0 Gaussian component table (`LoTSS_DR3_v1.0.gaul.fits`)

## Getting Started with LSDB

```python
import lsdb

cone = lsdb.ConeSearch(ra=161.35, dec=54.33, radius_arcsec=600)

# Stream scalar metadata lazily without downloading image arrays
cat = lsdb.open_catalog(
    "hf://datasets/UniverseTBD/mmu_lotss_dr3",
    columns=["object_id", "ra", "dec", "Total_flux", "Peak_flux", "S_Code", "n_gaussians"],
    search_filter=cone,
)
df = cat.compute()
print(df.head())

# Crossmatch with Legacy Survey North on Hugging Face directly from a laptop
ls_cat = lsdb.open_catalog(
    "hf://datasets/UniverseTBD/mmu_ssl_legacysurvey_north",
    columns=["object_id", "ra", "dec"],
    search_filter=cone,
)
xmatch = cat.crossmatch(ls_cat, radius_arcsec=2.0, n_neighbors=1).compute()
```

The `lotss_dr3/` directory holds the primary catalogue; `lotss_dr3_10arcs/` holds duplicate `10″` margin rows for boundary-complete spatial crossmatching and is excluded from the Hugging Face `configs` pattern above.

## Mask, Unit, and Orientation Conventions

- **`image.mask` / `image_lowres.mask`:** `True` means **usable** (finite, in-bounds pixel); `False` pixels are zero-filled in `flux` (matching `hugging-science/mmu_euclid_q1`).
- **Units:** `image.flux`, `image_lowres.flux`, `image.rms`, and `image_lowres.rms` are in **Jy/beam** (`image.rms = Isl_rms * 1e-3`). Native PyBDSF columns preserve their original `.srl`/`.gaul` units (`mJy`, `mJy beam-1`, `arcsec`, `deg`). See [docs/fields.md](docs/fields.md).
- **Orientation:** Direct pixel slices from the native `RA---SIN` / `DEC--SIN` mosaics (`cutout_pa_deg` records the local north angle).
- **Caveats:**
  - No DR3 optical value-added catalog exists yet (PyBDSF splits ~20–25% of extended/double-lobed radio galaxies into separate lobe entries rather than centering on the optical host).
  - Upstream `LoTSS_DR3_v1.0.srl.fits` contains 30 IAU-name truncation collisions across 13,667,877 rows (pairs separated by <0.1″ that round to the same `ILTJ...` string); use `_healpix_29` + `(ra, dec)` when strict row uniqueness is required.
  - Because `LoTSS_DR3_v1.0.gaul.fits` omits PyBDSF `Source_id`/`Isl_id` and regenerates `Source_Name` per Gaussian for `S_Code == "M"`, multi-Gaussian components were joined by exact 64-bit `(Isl_Total_flux, Isl_rms)` + wavelet flux-sum matching (99.9998% exact; 27 sources out of 13.67M have `n_gaussians == 0`).

## Citation & License

Licensed under **CC BY-SA 4.0**, matching SURF Data Repository DOI [`10.25606/SURF.LoTSS-DR3`](https://doi.org/10.25606/SURF.LoTSS-DR3). Please cite Shimwell et al. (2026, A&A, DOI `10.1051/0004-6361/202557749`), the Multimodal Universe paper (Parker et al. 2024, `arXiv:2412.02527`), and include the LOFAR acknowledgements in [docs/references.bib](docs/references.bib).
