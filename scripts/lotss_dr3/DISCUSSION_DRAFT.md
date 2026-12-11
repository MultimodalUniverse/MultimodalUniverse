# Proposal: Add LOFAR LoTSS-DR3 (HATS-Native Multi-Scale Radio Imaging) to Multimodal Universe

Hi MMU maintainers!

We would like to contribute **LOFAR LoTSS-DR3** (Shimwell et al. 2026, DOI `10.1051/0004-6361/202557749`, CC-BY-SA-4.0) as the first wide-area radio imaging survey in the Multimodal Universe:
- **Coverage & catalog:** 19,035 deg² (88% of northern sky) at 144 MHz; **13,667,877** PyBDSF v1.0 sources with **16,943,656** Gaussian components embedded as a nested `gaussians` column.
- **Multi-scale imagery:** Direct FITS cutouts from all 1,580 `NSIDE=16` HEALPix mosaics pairing:
  - `image`: `128×128` high-res (`6″` for Dec ≥ 10°, `9″` for Dec < 10°; `1.5″/pix`, `3.2′` FOV)
  - `image_lowres`: `64×64` low-res (`20″`; `4.5″/pix`, `4.8′` FOV)
- **Footprint & live dataset:** **706 GiB** final HATS collection (`680 GiB` primary across `18,849` partitions + `26 GiB` `10″` margin across `18,821` partitions; `~52 KiB/row` compressed), already built, QC-verified (`median_compact_peak_ratio = 1.0061` across `9,906` strided sources), and uploaded to [`UniverseTBD/mmu_lotss_dr3`](https://huggingface.co/datasets/UniverseTBD/mmu_lotss_dr3) (pilot: [`Smith42/mmu_lotss_dr3_pilot`](https://huggingface.co/datasets/Smith42/mmu_lotss_dr3_pilot)). Storing scalar `image.rms` (`Isl_rms * 1e-3`) and `image_lowres.rms` (sigma-clipped MAD) avoids ~7.3 TB of 2D RMS tars.

Before opening the PR under `scripts/lotss_dr3/`, could we align on three quick questions?

1. **HATS-native ingestion vs. HDF5:** Our pipeline converts FITS → Parquet → HATS directly via `hats-import` (avoiding 2× HDF5 intermediate storage) while still exposing a `datasets.ArrowBasedBuilder` in `scripts/lotss_dr3/lotss_dr3.py` so `python scripts/info.py --missing` and `datasets.load_dataset()` work out of the box. Is HATS-native acceptable for new PRs to `MultimodalUniverse`?
2. **Schema details:** We use two `Array2DExtensionType` structs (`image` `1×128×128` and `image_lowres` `1×64×64`) for clean fixed shapes and LSDB column pruning, with `mask: True = usable` (matching `hugging-science/mmu_euclid_q1`). Any objections?
3. **Hugging Face hosting:** We plan to stage a 16-tile pilot (~11 GB) first and then upload the full ~1.05 TB HATS collection. Would you prefer it hosted under `hugging-science/mmu_lotss_dr3` or `UniverseTBD/mmu_lotss_dr3` (and added to the `multimodal-universe-hats` collection)?

We already have the Stage 0–3 scripts, Slurm templates, field docs, and an end-to-end smoke test (`test.sh`) ready to open as a PR once these points are confirmed.
