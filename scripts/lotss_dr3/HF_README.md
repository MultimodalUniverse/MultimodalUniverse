---
pretty_name: LOFAR LoTSS-DR3 — Multimodal Universe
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

# LOFAR LoTSS-DR3 — Multimodal Universe (HATS)

Multi-scale 144 MHz (120–168 MHz) radio imaging cutouts and PyBDSF v1.0 source + Gaussian catalogues from the **LOFAR Two-metre Sky Survey Data Release 3 (LoTSS-DR3)** covering 88% of the northern sky (19,035 deg²; **13,667,877** sources and **16,943,656** nested Gaussian components).

Each row pairs:
- `image`: high-resolution `128×128` cutout (`1.5″/pix`, `3.2′×3.2′` FOV, `6″` beam for Dec ≥ 10° and `9″` for Dec < 10°)
- `image_lowres`: low-resolution `64×64` cutout (`4.5″/pix`, `4.8′×4.8′` FOV, `20″` beam)
- `gaussians`: nested PyBDSF Gaussian component table (`LoTSS_DR3_v1.0.gaul.fits`)

## Getting Started with LSDB

```python
import lsdb

# Load scalar metadata lazily (skips downloading pixel columns)
cat = lsdb.open_catalog(
    "hf://datasets/<org>/mmu_lotss_dr3",
    columns=["object_id", "ra", "dec", "Total_flux", "Peak_flux", "S_Code", "n_gaussians"],
    search_filter=lsdb.ConeSearch(ra=161.35, dec=54.33, radius_arcsec=600),
)
df = cat.compute()

# Crossmatch with Legacy Survey North on a laptop
ls_cat = lsdb.open_catalog(
    "hf://datasets/UniverseTBD/mmu_ssl_legacysurvey_north",
    columns=["object_id", "ra", "dec"],
    search_filter=lsdb.ConeSearch(ra=161.35, dec=54.33, radius_arcsec=600),
)
xmatch = cat.crossmatch(ls_cat, radius_arcsec=2.0).compute()
```

The `lotss_dr3/` directory holds the primary catalogue; `lotss_dr3_10arcs/` holds duplicate `10″` margin rows for boundary-complete spatial crossmatching and is excluded from the Hugging Face `configs` pattern above.

## Mask, Unit, and Orientation Conventions

- **`image.mask` / `image_lowres.mask`:** `True` means **usable** (finite, in-bounds pixel); `False` pixels are zero-filled in `flux` (matching `hugging-science/mmu_euclid_q1`).
- **Units:** `image.flux`, `image_lowres.flux`, `image.rms`, and `image_lowres.rms` are in **Jy/beam**. Native PyBDSF columns preserve their original `.srl`/`.gaul` units (`mJy`, `mJy beam-1`, `arcsec`, `deg`). See `docs/fields.md`.
- **Orientation:** Direct pixel slices from the native `RA---SIN` / `DEC--SIN` HEALPix mosaics (`cutout_pa_deg` records the local north angle).

## Citation & License

Licensed under **CC BY-SA 4.0**, matching SURF Data Repository DOI [`10.25606/SURF.LoTSS-DR3`](https://doi.org/10.25606/SURF.LoTSS-DR3). Please cite Shimwell et al. (2026, A&A, DOI `10.1051/0004-6361/202557749`), the Multimodal Universe paper (Parker et al. 2024, `arXiv:2412.02527`), and include the LOFAR acknowledgements in `docs/references.bib`.
