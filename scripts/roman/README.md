# Roman WFI imaging for the Multimodal Universe

The commissioning pipeline pairs Level 4 detections with Level 3 coadds from
MAST and builds a HATS collection of 160 × 160 multiband cutouts. For a first
run, start with the two-tile Abell 3128 pilot below. The inventory and count
commands are for selecting a subset of a larger run. The separate Level 2
workflow uses individual exposures.

Run commands from the repository root. For local tests on Linux with Python
3.12, install the extraction and HATS dependencies in a test environment:

```bash
python -m pip install pytest -r scripts/roman/requirements-coadds.txt -r scripts/roman/requirements-hats.txt
python -m pytest -q scripts/roman
```

## Count extragalactic candidates before downloading images

For an existing commissioning inventory on Rusty, run from the repository root:

```bash
bash scripts/roman/submit_quality.sh inventory
bash scripts/roman/submit_quality.sh count
```

The source defaults to /mnt/ceph/users/$USER/roman-l3-full (ROMAN_INVENTORY).
The new output directory is /mnt/ceph/users/$USER/roman-l3-quality
(ROMAN_QUALITY_ROOT). The first command reports the original volume by program
and the selected volume. The second runs a catalog-only job and writes
census.json. Cached L4 files are reused in place. Uncached L4 files are
downloaded to job scratch, inspected and released. The default upper limit
on their nominal input size is 25 decimal GB (ROMAN_MAX_CATALOG_GB).

The selection includes Abell 3128, Fornax A, COSMOS, NGC 1433 from 16 Nov
and PFAC deep from 6 Nov 2026. Dates come from RDox for groups H and O.
The selection excludes the LMC, Galactic bulge, star fields, defocused
epochs and the pre-final-focus HLWAS and HLTDS tests. Filters and observing
conditions vary across the retained visits. The L4 cuts require is_extended,
image_flags=0 and a finite positive Kron error. The count is per matched
candidate using the largest qualifying single-visit Kron S/N. It can miss
sources detectable only in a deeper stack. It differs from the later
0.4 arcsec aperture measurement on the extracted images.

After inspecting census.json, choose an object limit and an uncached L3
transfer budget. For example:

```bash
ROMAN_SNR=10 ROMAN_MAX_OBJECTS=100000 ROMAN_MAX_L3_GB=1000 bash scripts/roman/submit_quality.sh cutouts
```

This submits cutouts with W&B, then MMU HATS after successful extraction.
The highest-S/N candidates are retained first. Every source uses its
anchor skycell for all filters. Neighboring tiles are excluded, so coverage
can be incomplete at edges. Workers read one complete uncached ASDF at a time
and stage per-visit stamps for one tile under SLURM_TMPDIR, TMPDIR or /tmp.
The network budget counts nominal product sizes before starting the job.
Retries may transfer additional bytes. The cap is independent of disk use.
Ceph still holds merged cutouts, metrics, Parquet, HATS and HATS work files.
The original raw cache is read-only. Use a fresh quality directory to
change the sample after extraction starts. To resume, rerun the same command.

## Build the MMU Roman HATS collection on Rusty

Use Python 3.12 and a shared volume. From the repository root, this runs a
pilot on two Abell 3128 skycells, keeping all their available visits and filters.

```bash
export ROMAN_ROOT="/mnt/ceph/users/$USER/roman-l3-pilot"
ROMAN_PRESET=abell3128 ROMAN_PILOT=2 bash scripts/roman/submit_coadds.sh -p gen
```

For all recommended commissioning imaging with prompt skycell products:

```bash
export ROMAN_ROOT="/mnt/ceph/users/$USER/roman-l3-full"
ROMAN_PRESET=all-curated ROMAN_PILOT=0 ROMAN_OUTPUT=hats bash scripts/roman/submit_coadds.sh -p gen
```

By default the launcher submits two jobs. `roman-l3` downloads prompt L3
coadds and L4 catalogs, extracts the images and logs QA to W&B. After it
succeeds, `roman-hats` runs `build_parent_sample_hats.py` on those Roman
shards. Its stdout goes to `logs/hats-<jobid>.log`. The catalog is ready
when `hats-summary.json` reports `validated: true`. `summary.json` covers
extraction only. Use ROMAN_OUTPUT=hdf5 for extraction alone.

To convert a completed extraction or resume a failed HATS job, point at the
same run root. This skips MAST, image processing and W&B login.

```bash
export ROMAN_ROOT="/mnt/ceph/users/$USER/roman-l3-pilot"
ROMAN_OUTPUT=hats-only bash scripts/roman/submit_coadds.sh -p gen
```

The HATS job uses an independent environment in hats-venv (or set
ROMAN_HATS_PYTHON), four workers by default (ROMAN_HATS_JOBS) and 64 GB.
The MMU writer partitions the catalog spatially, adds a 10 arcsec margin,
and validates the collection. The Roman builder checks exact source IDs and
coordinates against HDF5 and reads the image column with LSDB. To open it:

```bash
"$(cat "$ROMAN_ROOT/hats-python-path.txt")" - <<'PY'
import os
import lsdb
catalog = lsdb.open_catalog(os.path.join(os.environ["ROMAN_ROOT"], "hats", "roman_wfi"))
print(catalog[["object_id", "ra", "dec", "n_filters", "snr_f158"]].head(5))
PY
```

The primary table has one row per Roman candidate. The MMU `image` struct
holds band, flux, ivar, mask, psf_fwhm and scale. The eight bands run from
f062 through f213 in the same order as the HDF5 arrays. In HATS, **True in
image.mask means valid**. This reverses the intermediate HDF5 invalid mask.
Unavailable PSF FWHM values are null. The top-level image_zeropoint,
band_present and n_visits arrays follow the image axis. Per-filter scalar
columns include aperture_flux_f158 (nJy), snr_f158 and depth_5sigma_ab_f158,
with analogous fields in all filters. Detection indices refer to mosaics.json
and the original L4 catalogs in raw/. The HATS build retains HDF5, prepared
Parquet in hats-work/parquet and the final collection. Budget additional
space for the ingestion workspace until validation completes.

The launcher reuses a compatible environment or creates one under the run root.
It requires Python 3.11 or newer. An older venv is left in place and the launcher
uses venv-roman instead. If no compatible Python is on PATH, it uses uv to
bootstrap Python 3.12 on shared storage. It records the interpreter in
python-path.txt, checks Roman support in Astroquery, runs the tests, builds
a frozen manifest on the login node and prints the L3 and L4 download volume.
It prompts for W&B login when needed. The extraction job runs a pool of eight CPU
workers by default. Override ROMAN_JOBS or pass sbatch options such as -t after
the script name. To use an existing environment, install requirements-coadds.txt
and set ROMAN_PYTHON to its absolute Python path.

- Use ROMAN_PLAN_ONLY=1 to inspect inventory and bytes before submitting. The
  estimate excludes projected intermediates (about 205 kB per appearance) and
  MMU files (1.84 MB per candidate for the eight uncompressed image, mask and
  ivar planes). Downloaded files are cached. Choose a different root for each
  preset, pilot size or code revision. Resubmitting with the same configuration
  reuses complete products, parent sample, projected files, index and MMU shards.
- Presets are all-curated (default), galaxy-fields, cosmos and abell3128.
  ROMAN_PILOT counts whole skycells, favoring cells with more catalog bands.
  Zero means unlimited. The manifest lists visits without a selected coadd.
- Workers need HTTPS access to MAST and W&B for online runs. If compute nodes
  are offline, run the launcher with ROMAN_PREFETCH=1 WANDB_MODE=offline on
  a networked node. This downloads all selected inputs before sbatch. Upload
  the log later with `"$(cat "$ROMAN_ROOT/python-path.txt")" -m wandb sync "$(cat "$ROMAN_ROOT/tracking.txt")"`.
  WANDB_MODE=disabled produces local reports only.
- Follow `squeue -u "$USER"` and `$ROMAN_ROOT/logs/coadds-<jobid>.log`.
  tracking.txt contains the W&B run URL or offline path. WANDB_PROJECT defaults
  to mmu-roman. Set WANDB_ENTITY for a specific team. There is one run per
  invocation. The first valid single-visit images appear during projection.
  As MMU shards finish, the run logs cumulative counts, previews, then a final
  selection plot, threshold table and gallery stratified by aperture S/N.

### Roman selection, images and QA

The pipeline retrieves visit-level `_coadd.asdf` and corresponding
`_cat.parquet` files through MAST. It selects detections flagged is_extended
in at least one Roman L4 catalog, with no external match or S/N requirement.
Candidates can include blends, stellar contaminants and artifacts, especially
in crowded commissioning fields. Compact galaxies can be missed. Matching
uses a 0.15 arcsec radius around a fixed anchor, preferring clean image_flags
then higher Kron S/N. Each catalog can contribute once per group. Astrometric
offsets and close pairs can still produce splits or merges. The integer part
of each Roman ID indexes parents.npy within the frozen run. detection_file
indexes mosaics.json rows and detection_row locates the zero-based L4 row.

Each selected position is sampled in every overlapping L3, including bands
without a catalog detection. MMU HDF5 shards in mmu/healpix=*/ use nested
nside 16. The output is north-up ICRS TAN, CRPIX=(80.5,80.5), 160 × 160 at
0.055 arcsec/pixel, centered at (ra,dec). image_array is nJy/pixel, with
image_zeropoint=31.4 AB and image_scale in arcsec/pixel. L3 data and err in
MJy/sr receive the output solid angle conversion. Bilinear interpolation uses
squared coefficients for diagonal variance. Positive finite L3 weight defines
support. Per pixel and filter, overlapping tiles from the same visit contribute
only the sample with the largest ivar. Distinct visits are inverse-variance
combined. image_ivar (nJy^-2) omits interpixel covariance. A usable central
pixel among the four nearest defines band_present. Missing planes have zero
flux, zero ivar and image_mask=True. One present filter suffices. n_visits
counts visits with support anywhere on a retained plane. index.sqlite records
all contributing or overlapping projected cutouts.

For each covered band the local aperture flux uses a 0.4 arcsec radius and
subtracts a median background at 2.4–2.8 arcsec. The exported images keep
the L3 background. A grid of nonoverlapping apertures outside 1.6 arcsec
estimates local sky noise from 1.4826 times the MAD of their flux sums.
The 5σ aperture depth is 31.4 − 2.5 log10(5 σ_sky / nJy). For S/N, add
the positive excess of the central formal variance over the median off-source
variance to the empirical sky variance. Invalid apertures, insufficient
annulus coverage, fewer than 20 usable comparison apertures or degenerate
scatter give unavailable metrics. These estimates include local structure,
correlated noise and potential confusion. They are aperture diagnostics,
without PSF aperture corrections or a completeness model.

- summary.json reports candidate counts, band coverage and compressed HDF5 bytes.
- counts.csv gives cumulative counts by band and for any band. A blank threshold
  is unrestricted. A joint cut requires **both** conditions in the same band.
  Each candidate counts once in the any row. Example: `any,10,26.0`.
- metrics/*.parquet contains per-object measurements for custom thresholds.
  counts.png and gallery/*.png reproduce the selection plot and sample panels.
  RGB maps the longest, middle and shortest available wavelengths to red, green
  and blue, with the channels identified on each panel. Two bands use a mean
  green channel and one band is shown in grayscale.

[Commissioning products](https://roman-docs.stsci.edu/roman-news-hub/roman-commissioning-datasets)
· [WFI data levels](https://roman-docs.stsci.edu/data-handbook/wfi-data-levels-and-products)
· [Roman skycells](https://roman-docs.stsci.edu/data-handbook/wfi-data-levels-and-products/skymap-tessellation)

## Alternative L2 workflow with Legacy Surveys positions

Run on the login node with Python 3.12, Slurm and a shared writable data volume:

```bash
export ROMAN_ROOT="/mnt/ceph/users/$USER/roman-mmu-v1"
bash scripts/roman/submit_auto.sh
```

Set ROMAN_ROOT to your allocated shared volume if this example does not exist on your account. The launcher creates an environment there (or uses ROMAN_PYTHON), runs synthetic calibration/export tests, prints the total archive download size, then submits work, index, coadd and report with Slurm dependencies. The login node needs PyPI, RDox and MAST access. Workers need HTTPS access to MAST and NOIRLab TAP. Pass site-specific sbatch options after the script name. To resume, run the same command with the same root. Completed detector files and output chunks are reused. Use a fresh root after a code or selection change.

The default is all curated imaging, all eight eligible filters, no source or exposure cap, and up to eight concurrent array tasks (ROMAN_JOBS). ROMAN_PRESET=cosmos ROMAN_PILOT=8 on a separate root runs a small test. Actual sky coverage depends on the selected detector files.

For each detector the pipeline queries extended Legacy Surveys sources (DR10 Tractor REX, EXP, DEV, SER) in a cone enclosing the footprint, paginates by stable ls_id, and performs forced extraction at the catalogue coordinates. Fields outside Legacy Surveys contribute zero objects. Faint or compact Roman galaxies omitted by this optical morphological selection are missing. All exposures of a galaxy share a north-up east-left TAN grid, 160 by 160 pixels at 0.11 arcsec/pixel, with FITS CRPIX=(80.5,80.5) and CRVAL=(ra,dec). The flux conversion uses the exposure-specific L2 DN/s to MJy/sr factor and the output pixel solid angle. Bilinear interpolation propagates variance with squared coefficients. Any nonzero contribution from an invalid native pixel invalidates the sample. Inverse-variance coaddition assumes independent exposures. The exported ivar is diagonal; neighboring resampled pixels are correlated. Sky backgrounds remain in the flux. Commissioning PSFs can vary across exposures.

Shards follow the MMU HDF5 imaging convention under `$ROMAN_ROOT/mmu/healpix=*/` (nested nside=16). A row identifies one LS galaxy. `image_band`, `image_array`, `image_ivar`, `image_mask`, `image_scale` and `image_zeropoint` share a fixed eight-band axis. Flux is nJy/pixel, the AB zeropoint is 31.4 for a summed, sky-subtracted flux in nJy, and a true mask denotes an invalid pixel. Missing bands have zero weight, zero flux and a fully set mask. At least one of the central four pixels must be valid in at least one band. `center_covered` identifies such bands; `band_present` and `n_filters` count any valid footprint pixels. `n_exposures` counts contributing detector files per band. The index.sqlite appearance table links LS IDs to zero-based manifest.json file indices and projected rows.

Use `squeue -u "$USER"` to monitor jobs. The index job logs the unique count and uncompressed output estimate: eight planes each of float32 flux, float32 ivar and boolean mask take 1.8432 MB per galaxy. The run also keeps raw ASDF files and projected intermediates. After all jobs succeed, `summary.json` reports the number of unique galaxies, per-filter counts, histogram of filter coverage, input bytes and actual HDF5 bytes.

[Legacy Surveys Data Lab catalogue](https://datalab.noirlab.edu/data/legacy-surveys)

## Exposure-level workflow with an optional user catalogue

Build native 160 × 160 exposure-level stamps from public Roman commissioning observations. Input is the union of direct imaging visits in the selected RDox datasets. All eight WFI imaging filters are eligible. A source with a single available filter is retained. Grism and prism products require a separate extraction.

## Plan on Rusty

Run from scripts/roman with Python 3.12 on shared storage. The program reads the current STScI visit CSVs and queries MAST before downloading pixels.

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m unittest -v test_roman
export ROMAN_ROOT="$PWD/runs/galaxy-fields"
.venv/bin/python roman.py plan "$ROMAN_ROOT" --preset galaxy-fields
```

The planner reports bytes, detector file counts by band and missing visits. Presets:

| Preset | Input scope |
| --- | --- |
| galaxy-fields (default) | A, D, F (Abell 3128 and Fornax A), G, H, I and O: deep fields, tiling and galaxy pointings. Includes pre-final-focus visits. |
| all-curated | All official A–R imaging visit lists, including stellar and Galactic regions with potential background galaxies. |
| cosmos | G only, F062 and F158. |

The full manifest has no sampling cap. For a small pilot use a fresh root and ROMAN_PILOT=8; the planner samples across represented filters first. Observed filters depend on pointing. Review the commissioning conditions before pooling epochs.

## Extract and count galaxies

For the largest catalog-based sample, provide a **union galaxy catalog across your desired sky regions**, with one unique ID per astrophysical galaxy (including objects found in only one reference survey). CSV fields are object_id (string), ra, dec (ICRS degrees). Objects may be faint or undetected in a given Roman exposure. Each catalog object whose center is on the detector receives a stamp. Partial stamps are zero-weight padded. Supplying only a COSMOS catalog restricts the number of galaxies elsewhere regardless of the chosen preset.

```bash
export ROMAN_CATALOG=/shared/path/to/galaxies.csv
export ROMAN_PRESET=galaxy-fields
bash submit.sh
# after Slurm finishes
.venv/bin/python roman.py coverage "$ROMAN_ROOT"
.venv/bin/python roman.py estimate "$ROMAN_ROOT" --stamps 100000
```

For widest available area set ROMAN_PRESET=all-curated and a new ROMAN_ROOT before submission. Each array task processes a disjoint stride of detector files; ROMAN_JOBS controls concurrency. Pass local account/partition options to submit.sh. The optional fetch command can populate the raw cache on a transfer node if compute nodes lack outbound HTTPS. Reuse the same manifest, code and catalog when resuming; shards are locked and published atomically.

Without ROMAN_CATALOG, SEP finds sources per exposure at 5 sigma with at least five pixels. That mode includes stars/artifacts and does not identify unique galaxies. In catalog mode galaxy_coverage.csv gives one row per distinct ID with usable central pixels, eight band flags, n_filters and n_appearances. A partial result is explicitly named if any shard is pending. The files are native, unregistered single-band stamps: the coverage table describes availability rather than a resampled eight-channel cube. Use the saved WCS to align bands if necessary.

## Units and storage

Each shards/<parent>/ contains little-endian flux.npy (float32, nJy/pixel), ivar.npy (float32, nJy^-2) and dq.npy (uint32). One row is one appearance on one detector. All three arrays have shape (N,160,160). Each appearance uses 307200 bytes plus metadata. Raw ASDF inputs are retained. 100000 appearances therefore need 30.72 GB of pixel arrays, in addition to the L2 files.

Flux conversion uses the detector-specific photometric conversion times 1e15 times the local GWCS pixel area in steradians. This accounts for distortion through pixel-corner geometry. The native ERR receives the same factor before inversion. Invalid flux, nonpositive or nonfinite errors, and DO_NOT_USE or SATURATED pixels have ivar zero. The original in-detector DQ is kept. Padding has DO_NOT_USE. No sky subtraction or calibration-systematic uncertainty is included.

The output AB zeropoint is 31.4 for summed background-subtracted nJy. index.csv includes subpixel center, parent offsets, two local pixel scales, solid angle and native DN/s AB zeropoint at the pixel nearest the source, valid fraction and center_valid. metadata.json records input URI, band, detector, timing and calibration. parent_wcs.asdf stores the full WCS for the shard: evaluate at (x+x0,y+y0) for local pixel (x,y).

[RDox visit lists and caveats](https://roman-docs.stsci.edu/roman-news-hub/roman-commissioning-datasets) · [WFI data products](https://roman-docs.stsci.edu/data-handbook/wfi-data-levels-and-products)
