"""Multimodal Universe (MMU) HATS schema, metadata, and loader for LOFAR LoTSS-DR3."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import datasets
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from datasets import Array2D, Features, Sequence, Value
from datasets.data_files import DataFilesPatternsDict

_CITATION = r"""% CITATION
@article{Shimwell2026LoTSSDR3,
    author = {{Shimwell}, T.~W. and {Hardcastle}, M.~J. and {Tasse}, C. and {Drabent}, A. and {Botteon}, A. and {Williams}, W.~L. and {Best}, P.~N. and {R{\"o}ttgering}, H.~J.~A. and others},
    title = "{The LOFAR Two-metre Sky Survey (LoTSS). VII. Third data release}",
    journal = {Astronomy \& Astrophysics},
    year = {2026},
    doi = {10.1051/0004-6361/202557749},
}
@misc{SURF2026LoTSSDR3,
    author = {{Shimwell}, T.~W. and {LoTSS Collaboration}},
    title = "{The LOFAR Two-metre Sky Survey (LoTSS) VII. Third data release (Data Collection)}",
    year = {2026},
    publisher = {SURF Data Repository},
    doi = {10.25606/SURF.LoTSS-DR3},
}
"""

_ACKNOWLEDGEMENTS = r"""% ACKNOWLEDGEMENTS
LOFAR is the Low Frequency Array designed and constructed by ASTRON. It has observing, data processing,
and data storage facilities in several countries, which are owned by various parties (each with their
own funding sources), and which are collectively operated by the LOFAR ERIC under a joint scientific
policy. The LOFAR resources have benefited from the following recent major funding sources: CNRS-INSU,
Observatoire de Paris and Universite d'Orleans, France; BMFTR, MKW-NRW, MPG, Germany; Science
Foundation Ireland (SFI), Department of Business, Enterprise and Innovation (DBEI), Ireland; NWO,
The Netherlands; The Science and Technology Facilities Council, UK; Ministry of Science and Higher
Education, Poland; The Istituto Nazionale di Astrofisica (INAF), Italy. This research made use of the
Dutch national e-infrastructure with support of the SURF Cooperative (e-infra 180169) and the LOFAR
e-infra group, and of the University of Hertfordshire high-performance computing facility and the
LOFAR-UK computing facility supported by STFC [ST/P000096/1].
"""

_DESCRIPTION = """\
LOFAR Two-metre Sky Survey Data Release 3 (LoTSS-DR3) multi-scale 144 MHz (120-168 MHz) radio
imaging cutouts and PyBDSF v1.0 source + Gaussian catalogues covering 88% of the northern sky
(19,035 deg^2; 13,667,877 sources, 16,943,656 Gaussian components) packaged in HATS/Parquet format
for the Multimodal Universe. Each source pairs a 128x128 high-resolution cutout (6" beam for
Dec >= 10 deg, 9" for Dec < 10 deg; 1.5"/pix, 3.2' FOV) with a 64x64 low-resolution cutout
(20" beam; 4.5"/pix, 4.8' FOV).
"""

_HOMEPAGE = "https://lofar-surveys.org/dr3_release.html"
_LICENSE = "cc-by-sa-4.0"
_VERSION = datasets.Version("1.0.0")

HIGHRES_SIZE = 128
LOWRES_SIZE = 64
HIGHRES_BAND = "LOFAR-HBA-HIGH"
LOWRES_BAND = "LOFAR-HBA-LOW"
# Mask convention: True = valid/usable finite in-bounds pixel (matches hugging-science/mmu_euclid_q1).
MASK_TRUE_IS_USABLE = True
# Leaf paths under use_compliant_nested_type=True for Parquet BYTE_STREAM_SPLIT float32 compression.
FLUX_PARQUET_LEAF_PATHS = [
    "image.flux.list.element.list.element.list.element",
    "image_lowres.flux.list.element.list.element.list.element",
]

# Native LoTSS_DR3_v1.0.srl.fits columns (excluding Source_Name/RA/DEC which map to object_id/ra/dec).
SRL_FLOAT_COLUMNS = [
    "E_RA",             # arcsec
    "E_DEC",            # arcsec
    "Total_flux",       # mJy
    "E_Total_flux",     # mJy
    "Peak_flux",        # mJy beam-1
    "E_Peak_flux",      # mJy beam-1
    "Maj",              # arcsec
    "E_Maj",            # arcsec
    "Min",              # arcsec
    "E_Min",            # arcsec
    "PA",               # deg
    "E_PA",             # deg
    "DC_Maj",           # arcsec
    "E_DC_Maj",         # arcsec
    "DC_Min",           # arcsec
    "E_DC_Min",         # arcsec
    "DC_PA",            # deg
    "E_DC_PA",          # deg
    "Isl_Total_flux",   # mJy
    "E_Isl_Total_flux", # mJy
    "Isl_rms",          # mJy beam-1
    "Resolution",       # arcsec (6.0 or 9.0)
]

# Nested LoTSS_DR3_v1.0.gaul.fits component fields embedded per source.
GAUL_INT_COLUMNS = ["Gaus_id", "Wave_id"]
GAUL_DOUBLE_COLUMNS = ["RA", "DEC"]
GAUL_FLOAT_COLUMNS = [
    "E_RA",
    "E_DEC",
    "Total_flux",
    "E_Total_flux",
    "Peak_flux",
    "E_Peak_flux",
    "Maj",
    "E_Maj",
    "Min",
    "E_Min",
    "PA",
    "E_PA",
    "DC_Maj",
    "DC_Min",
    "DC_PA",
]


def build_arrow_schema(include_healpix_29: bool = False) -> pa.Schema:
    """Return the canonical PyArrow schema for LoTSS-DR3 Parquet/HATS partitions.

    Uses standard Arrow nested lists (list<list<list<T>>>) rather than HF's custom
    Array2DExtensionType so lsdb.open_catalog(), pyarrow, DuckDB, and Polars read
    partitions natively without registering custom extension types.
    """
    arr_3d_f32 = pa.list_(pa.list_(pa.list_(pa.float32())))
    arr_3d_bool = pa.list_(pa.list_(pa.list_(pa.bool_())))

    fields: list[pa.Field] = []
    if include_healpix_29:
        fields.append(pa.field("_healpix_29", pa.int64()))

    fields.extend([
        pa.field("object_id", pa.string()),
        pa.field("ra", pa.float64()),
        pa.field("dec", pa.float64()),
        pa.field(
            "image",
            pa.struct([
                pa.field("band", pa.list_(pa.string())),
                pa.field("flux", arr_3d_f32),
                pa.field("mask", arr_3d_bool),
                pa.field("psf_fwhm", pa.list_(pa.float32())),
                pa.field("scale", pa.list_(pa.float32())),
                pa.field("rms", pa.list_(pa.float32())),
            ]),
        ),
        pa.field(
            "image_lowres",
            pa.struct([
                pa.field("band", pa.list_(pa.string())),
                pa.field("flux", arr_3d_f32),
                pa.field("mask", arr_3d_bool),
                pa.field("psf_fwhm", pa.list_(pa.float32())),
                pa.field("scale", pa.list_(pa.float32())),
                pa.field("rms", pa.list_(pa.float32())),
            ]),
        ),
        pa.field("mosaic_id", pa.string()),
        pa.field("cutout_pa_deg", pa.float32()),
        pa.field("beam_maj_arcsec", pa.float32()),
        pa.field("beam_min_arcsec", pa.float32()),
        pa.field("beam_pa_deg", pa.float32()),
        pa.field("valid_frac_high", pa.float32()),
        pa.field("valid_frac_low", pa.float32()),
    ])

    for col in SRL_FLOAT_COLUMNS:
        fields.append(pa.field(col, pa.float32()))

    fields.extend([
        pa.field("S_Code", pa.string()),
        pa.field("HEALPIX", pa.int64()),
        pa.field("n_gaussians", pa.int16()),
        pa.field("gaussians", build_gaussians_struct_type()),
    ])
    return pa.schema(fields)


def build_gaussians_struct_type() -> pa.StructType:
    """Return the struct-of-lists Arrow type for nested PyBDSF Gaussian components."""
    gfields = [pa.field(c, pa.list_(pa.int32())) for c in GAUL_INT_COLUMNS]
    gfields += [pa.field(c, pa.list_(pa.float64())) for c in GAUL_DOUBLE_COLUMNS]
    gfields += [pa.field(c, pa.list_(pa.float32())) for c in GAUL_FLOAT_COLUMNS]
    return pa.struct(gfields)


def numpy_4d_to_nested_list(arr: np.ndarray) -> pa.Array:
    """Zero-copy conversion of (N, B, H, W) numpy array into Arrow list<list<list<T>>>."""
    n, b, h, w = arr.shape
    if n * b * h * w >= 2**31 - 1:
        raise ValueError("Batch too large for int32 Arrow ListArray offsets; reduce batch size.")
    flat = pa.array(np.ascontiguousarray(arr).reshape(-1))
    row_offsets = np.arange(0, n * b * h + 1, dtype=np.int32) * w
    rows = pa.ListArray.from_arrays(pa.array(row_offsets), flat)
    img_offsets = np.arange(0, n * b + 1, dtype=np.int32) * h
    imgs = pa.ListArray.from_arrays(pa.array(img_offsets), rows)
    band_offsets = np.arange(0, n + 1, dtype=np.int32) * b
    return pa.ListArray.from_arrays(pa.array(band_offsets), imgs)


def open_hats_catalog(path: str | Path, **kwargs: Any):
    """Open a LoTSS-DR3 HATS catalog/collection lazily via LSDB."""
    import lsdb

    return lsdb.open_catalog(str(path), **kwargs)


class LoTSSDR3(datasets.ArrowBasedBuilder):
    """Hugging Face dataset builder and MMU info.py metadata provider for LoTSS-DR3 HATS."""

    VERSION = _VERSION

    BUILDER_CONFIGS = [
        datasets.BuilderConfig(
            name="dr3",
            version=VERSION,
            data_files=DataFilesPatternsDict.from_patterns(
                {"train": ["lotss_dr3/dataset/Norder=*/Dir=*/Npix=*.parquet"]}
            ),
            description="LoTSS-DR3 multi-scale 6\" (128x128) + 20\" (64x64) HATS dataset.",
        ),
    ]

    DEFAULT_CONFIG_NAME = "dr3"

    def _info(self) -> datasets.DatasetInfo:
        features: dict[str, Any] = {
            "_healpix_29": Value("int64"),
            "object_id": Value("string"),
            "ra": Value("float64"),
            "dec": Value("float64"),
            "image": {
                "band": Sequence(Value("string")),
                "flux": Sequence(Array2D(shape=(HIGHRES_SIZE, HIGHRES_SIZE), dtype="float32")),
                "mask": Sequence(Array2D(shape=(HIGHRES_SIZE, HIGHRES_SIZE), dtype="bool")),
                "psf_fwhm": Sequence(Value("float32")),
                "scale": Sequence(Value("float32")),
                "rms": Sequence(Value("float32")),
            },
            "image_lowres": {
                "band": Sequence(Value("string")),
                "flux": Sequence(Array2D(shape=(LOWRES_SIZE, LOWRES_SIZE), dtype="float32")),
                "mask": Sequence(Array2D(shape=(LOWRES_SIZE, LOWRES_SIZE), dtype="bool")),
                "psf_fwhm": Sequence(Value("float32")),
                "scale": Sequence(Value("float32")),
                "rms": Sequence(Value("float32")),
            },
            "mosaic_id": Value("string"),
            "cutout_pa_deg": Value("float32"),
            "beam_maj_arcsec": Value("float32"),
            "beam_min_arcsec": Value("float32"),
            "beam_pa_deg": Value("float32"),
            "valid_frac_high": Value("float32"),
            "valid_frac_low": Value("float32"),
        }
        for col in SRL_FLOAT_COLUMNS:
            features[col] = Value("float32")
        features["S_Code"] = Value("string")
        features["HEALPIX"] = Value("int64")
        features["n_gaussians"] = Value("int16")
        gfeats: dict[str, Any] = {c: Sequence(Value("int32")) for c in GAUL_INT_COLUMNS}
        gfeats.update({c: Sequence(Value("float64")) for c in GAUL_DOUBLE_COLUMNS})
        gfeats.update({c: Sequence(Value("float32")) for c in GAUL_FLOAT_COLUMNS})
        features["gaussians"] = gfeats

        acknowledgements = "\n".join(
            f"% {line}" if not line.startswith("%") else line
            for line in _ACKNOWLEDGEMENTS.strip().splitlines()
        )
        return datasets.DatasetInfo(
            description=_DESCRIPTION,
            features=Features(features),
            homepage=_HOMEPAGE,
            license=_LICENSE,
            citation=acknowledgements + "\n" + _CITATION.strip(),
        )

    def _split_generators(self, dl_manager):
        if not self.config.data_files:
            raise ValueError("data_files must point to LoTSS-DR3 HATS Parquet files.")
        data_files = dl_manager.download_and_extract(self.config.data_files)
        if isinstance(data_files, dict):
            return [
                datasets.SplitGenerator(
                    name=split_name,
                    gen_kwargs={"files": files if isinstance(files, list) else [files]},
                )
                for split_name, files in data_files.items()
            ]
        files = data_files if isinstance(data_files, list) else [data_files]
        return [datasets.SplitGenerator(name=datasets.Split.TRAIN, gen_kwargs={"files": files})]

    def _generate_tables(self, files):
        for idx, file_path in enumerate(files):
            yield idx, pq.read_table(file_path)
