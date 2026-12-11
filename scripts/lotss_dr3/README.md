# LoTSS-DR3 (Multimodal Universe HATS)

Direct FITS-to-HATS pipeline for the **LOFAR Two-metre Sky Survey Data Release 3 (LoTSS-DR3; Shimwell et al. 2026)**, producing a spatially partitioned Parquet/HATS collection (`lotss_dr3/` + `lotss_dr3_10arcs/` margin) compatible with `lsdb` and the Multimodal Universe.

## Dataset Summary

- **Coverage:** 19,035 deg² (88% of northern sky), 120–168 MHz (central 144 MHz), 1,580 HEALPix (`NSIDE=16`) mosaics.
- **Catalog:** 13,667,877 PyBDSF v1.0 sources + 16,943,656 nested Gaussian components.
- **Multi-scale imagery:**
  - `image`: high-res `6″` (`9″` for Dec < 10°), `1.5″/pix`, **`128×128`** (`3.2′×3.2′` FOV), `float32` Jy/beam.
  - `image_lowres`: low-res `20″`, `4.5″/pix`, **`64×64`** (`4.8′×4.8′` FOV), `float32` Jy/beam.
- **Mask convention:** `True = usable` (finite, in-bounds pixel; unusable pixels are zero-filled in `flux`).
- **Final footprint:** ~1.7 TB direct FITS download from `lofar-surveys.org` (streamed tile-by-tile into `$TMPDIR`) → **706 GiB** final HATS collection (`680 GiB` primary across `18,849` partitions + `26 GiB` `10″` margin across `18,821` partitions; `~52 KiB/row` compressed). Hosted at [`UniverseTBD/mmu_lotss_dr3`](https://huggingface.co/datasets/UniverseTBD/mmu_lotss_dr3).

## Quickstart (Pilot → Full HPC Build)

```bash
# Install HATS/LSDB dependencies (Python >= 3.11; kept separate from root Python 3.10 dset-requirements.txt)
uv venv .venv --python 3.13 && uv pip install --python .venv/bin/python -r scripts/lotss_dr3/requirements.txt

# 0. Smoke test locally on synthetic FITS + HATS fixture (<20s)
(cd scripts/lotss_dr3 && bash test.sh)

# 1. Stage 0: download LoTSS_DR3_v1.0.{srl,gaul}.fits and shard by HEALPIX tile + 16-tile pilot manifest
export WORKDIR=/scratch/$USER/lotss_dr3
.venv/bin/python scripts/lotss_dr3/download_catalogs.py --output-dir "$WORKDIR/stage0" --pilot

# 2. Stage 1 (pilot): extract 16 stratified tiles via Slurm array
MANIFEST="$WORKDIR/stage0/pilot_tiles.csv" WORKDIR="$WORKDIR" REPO_DIR="$(pwd)" \
  sbatch --array=1-16%8 scripts/lotss_dr3/slurm/stage1_extract.sbatch

# 3. Stage 2 + 3: build HATS collection + 10" margin and run QC
WORKDIR="$WORKDIR" REPO_DIR="$(pwd)" COLLECTION_NAME=mmu_lotss_dr3_pilot \
  sbatch scripts/lotss_dr3/slurm/stage2_hats.sbatch

# 4. Upload to Hugging Face (ensure *.fits is tracked via LFS/Xet in .gitattributes so point_map.fits commits cleanly)
.venv/bin/hf upload <org>/mmu_lotss_dr3 "$WORKDIR/hats_out/mmu_lotss_dr3" . --repo-type dataset
```

For the full 1,580-tile release, run Stage 1 with the default `tiles_manifest.csv` (`--array=1-1580%24`) and Stage 2 with `COLLECTION_NAME=mmu_lotss_dr3`.

## Scientific Caveats

1. **No DR3 optical value-added catalog yet:** PyBDSF splits extended/double-lobed radio galaxies (~20–25% of sources) into separate lobe entries rather than centering on the optical host. Positional crossmatching works cleanly for compact (`S_Code == "S"`) sources; extended sources require component association.
2. **Declination-dependent beam:** Restoring beam is `6″` for Dec ≥ 10° and `9″` for Dec < 10° (stored per source in `image.psf_fwhm`, `beam_maj_arcsec`, and `Resolution`).
3. **Units:** Pixel arrays (`image.flux`, `image_lowres.flux`, `image.rms`, `image_lowres.rms`) are in **Jy/beam**, matching FITS `BUNIT`; PyBDSF catalog fluxes (`Total_flux`, `Peak_flux`, `Isl_rms`) preserve their native **mJy** / **mJy beam⁻¹** units. See [docs/fields.md](docs/fields.md).
