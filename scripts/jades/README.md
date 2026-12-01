# JADES DR5 JWST

`jades_jwst` combines native JWST/NIRCam and MIRI cutouts with JADES DR5 photometry in one HATS row per retained GOODS-S or GOODS-N source. It uses 34 NIRCam v5.0 mosaics, 18 MIRI v1.0 mosaics and the two DR5 photometric catalogs. The available MIRI image filters are F770W, F1280W and F1500W. See the [JADES DR5 archive](https://slate.ucsc.edu/~brant/jades-dr5/) and the [MIRI coordinated parallels release](https://github.com/staceyalberts/JWST-JADES-MIRI-PARALLELS/releases/tag/v1.0).

## Quickstart

Run these commands from the repository root in an activated Python environment. Budget space for the raw FITS files, the immutable extraction shards and the final HATS collection. Production ingestion also needs a persistent intermediate workspace.

```bash
python -m pip install -e '.[hats]' 'lsdb>=0.9,<0.10'
export JADES_RAW=/path/to/JADES_DR5
export JADES_RUN=/path/to/jades_run
export JADES_MANIFEST=scripts/jades/dr5_manifest.json

python -m scripts.jades.download_data --manifest "$JADES_MANIFEST" --raw-root "$JADES_RAW" --jobs 4
python -m scripts.jades.make_manifest --raw-root "$JADES_RAW" --verify-manifest "$JADES_MANIFEST"
```

The pinned manifest records exact product paths, versions and byte sizes, plus the 18 upstream MIRI SHA256 digests. The download resumes partial transfers when the server supports HTTP ranges. FITS verification checks the expected catalog HDUs, mosaic headers and payload spans. Add `--verify-checksums` to recheck the published digests. For an existing on-disk subset or inventory, `python -m scripts.jades.make_manifest --raw-root "$JADES_RAW" --output "$JADES_RUN/manifest.json"` generates a manifest for the local layout. Use `--allow-partial` for a development subset with both GOODS catalogs.

Extract a pilot of up to 100 input rows per field. Set `--sample-mode miri` on a separate pilot to focus on sources with MIRI exposure. Full extraction uses all input rows.

```bash
python -m scripts.jades.build_parent_sample_hats \
  --manifest "$JADES_MANIFEST" --raw-root "$JADES_RAW" \
  --scratch-dir "$JADES_RUN/pilot" --max-objects 100 --skip-hats
python -m scripts.jades.inspect_cutouts \
  --scratch-dir "$JADES_RUN/pilot" --output "$JADES_RUN/pilot-qc.json" \
  --preview-dir "$JADES_RUN/pilot-preview"
python -m scripts.jades.hats_healpix_preflight \
  --scratch-dir "$JADES_RUN/pilot" --highest-order 8 --orders 6 8 \
  --raw-root "$JADES_RAW" --manifest "$JADES_MANIFEST"
python -m scripts.jades.build_parent_sample_hats \
  --manifest "$JADES_MANIFEST" --scratch-dir "$JADES_RUN/pilot" \
  --ingest-only --highest-healpix-order 8 --output-root "$JADES_RUN/pilot-hats"
python -m scripts.jades.validate_hats \
  --collection "$JADES_RUN/pilot-hats/jades_jwst" --scratch-dir "$JADES_RUN/pilot"
```

Use the collection directory with LSDB to load its primary catalog and default margin. The builder prints the path of the inner primary catalog, which can also be opened directly with `hats.read_hats`.

```python
import os
from pathlib import Path

import lsdb

collection = Path(os.environ["JADES_RUN"]) / "pilot-hats" / "jades_jwst"
catalog = lsdb.open_catalog(
    str(collection), columns=["object_id", "ra", "dec", "image"]
)
print(catalog.head())
```

## Selection and schema

The full build retains sources with at least one usable image band. A band requires a valid science and positive inverse-variance pixel at the source centroid, with positive catalog exposure where that band has an exposure flag. For overlapping pointings of the same band, the builder prefers more valid pixels and then higher median local inverse variance. There are no magnitude, SNR or redshift cuts.

- `object_id` is the field-qualified FITS source ID, for example `GOODS-S:123`. `ra` and `dec` are float64 degrees from the FITS SIZE HDU. `size_a` and `size_b` preserve the available morphological scalars.
- `image` holds parallel lists of lowercase bands, flux, inverse variance, mask, PSF FWHM and pixel scale. Image cubes have one native 160 × 160 plane per present band. Flux is in nJy/pixel, inverse variance is in (nJy/pixel)⁻² and `mask=True` marks a valid pixel. Invalid pixels have zero flux and inverse variance. Scale is arcsec/pixel and PSF FWHM is in arcseconds when supplied by measured calibration. `image_sources` records the corresponding mosaic paths.
- `phot_*` columns preserve CIRC3, KRON and available KRON_CONV fluxes and uncertainties in nJy, independently of image availability. MIRI measurements come from its separate FITS HDU. `photoz` and `photoz_kron` retain the two EAZY products and `z_spec` is nullable.
- Mosaic ERR gives resampled per-pixel sigma. JADES photometric catalog uncertainties account for effects such as correlated noise separately. Cite the survey and instrument papers when using this data. [NIRCam mosaics](https://arxiv.org/abs/2601.15954) · [Photometric catalogs](https://arxiv.org/abs/2601.15956) · [MIRI parallels](https://arxiv.org/abs/2601.15955)

## Distributed extraction and ingest

See the [cluster runbook](CLUSTER.md) for a Slurm array, coordinate and occupancy checks, external Dask workers and explicit restart. See the [MMU HATS guide](../../docs/hats_integration.md) for shared workspace management and output inspection.

After validating inputs, run `make -C scripts jades_jwst JADES_RAW="$JADES_RAW" JADES_SCRATCH="$JADES_RUN/extraction" JADES_HATS_OUT="$JADES_RUN/hats"` for extraction and fresh HATS ingestion on a single node. Use absolute data paths with this target.

## Adapting the workflow for COSMOS

Reuse the manifest inventory, native-pixel cropping and mask pattern, bounded Arrow batches, checkpointed shards, and separation of extraction from HATS ingestion. The scalar-only coordinate cache and exact occupancy calculation let you size the catalog before moving image data. The opt-in shared mapper works on prepared RA/Dec Parquet shards, and the shared writer handles workspace ownership, resume and HATS validation.

Define new FITS HDUs, photometry and redshift mappings, field identifiers, mosaic selection and source-count checks for each survey. Remeasure HEALPix occupancy and choose thresholds for the new data and compute environment. JADES production counts and the selected-ID digest apply to its pinned DR5 selection.
