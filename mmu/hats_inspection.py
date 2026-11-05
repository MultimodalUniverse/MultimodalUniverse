"""Inspect explicit local HATS catalogs using read-only summaries and caller-owned figures."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
import math
from pathlib import Path
from typing import Iterable, Mapping, Sequence

from astropy import units as u
from astropy.io import fits
from astropy.wcs import WCS
from hats import read_hats
from hats.catalog.dataset.collection_properties import CollectionProperties
import matplotlib.pyplot as plt
from mocpy import MOC
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

from mmu.expressions_and_filters import (
    DerivedColumnSpec,
    FilterSpec,
    append_derived_columns as _append_derived_columns,
    batch_filter_mask as _batch_filter_mask,
    filter_columns as _filter_columns,
    physical_scan_columns as _physical_scan_columns,
    requested_derived_columns as _requested_derived_columns,
    iter_expression_batches,
    schema_fields,
    validate_expression_schema,
)


@dataclass(frozen=True)
class HatsCatalogLayout:
    """Resolved paths for one HATS catalog inside an output root."""

    root: Path
    catalog_dir: Path
    dataset_dir: Path
    common_metadata: Path
    parquet_files: tuple[Path, ...]
    skymap: Path | None
    margins: tuple[Path, ...] = ()
    ra_column: str = "ra"
    dec_column: str = "dec"


@dataclass(frozen=True)
class ColumnInfo:
    """Printable logical column information."""

    name: str
    parquet_name: str
    dtype: str
    metadata: dict[str, str]
    is_nested: bool = False


@dataclass(frozen=True)
class HistSpec:
    """One requested histogram."""

    column: str
    transform: str = "none"


@dataclass(frozen=True)
class FilterCountSummary:
    """Standalone cut exclusions and the combined selection for one filter."""

    spec: FilterSpec
    total: int
    kept: int
    cut_excluded: tuple[int, ...]


@dataclass(frozen=True)
class InspectionContext:
    """Reusable primary-catalog layout, schema, field descriptions, and footer row total."""

    layout: HatsCatalogLayout
    schema: pa.Schema
    columns: dict[str, ColumnInfo]
    n_rows: int


def discover_hats_catalog(dataset_root: str | Path) -> HatsCatalogLayout:
    """Resolve an explicit local collection or catalog through HATS metadata without a directory search."""
    if "://" in str(dataset_root):
        raise ValueError("Inspection requires a local catalog or collection path.")
    root = Path(dataset_root).expanduser().resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"Catalog or collection directory does not exist: {root}")
    margins = ()
    catalog_dir = root
    if (root / "collection.properties").is_file():
        properties = CollectionProperties.read_from_dir(root)
        references = [properties.hats_primary_table_url, *(properties.all_margins or [])]
        if any(not isinstance(name, str) or not name or "://" in name for name in references):
            raise ValueError("Inspection requires local primary and margin catalog references.")
        catalog_dir = (root / references[0]).resolve()
        margins = tuple((root / name).resolve() for name in references[1:])
    if not (catalog_dir / "hats.properties").is_file() and not (catalog_dir / "properties").is_file():
        raise FileNotFoundError(f"Pass an explicit HATS catalog or collection path: {root}")
    catalog = read_hats(catalog_dir, single_catalog=True, read_moc=False)
    dataset_dir = catalog_dir / "dataset"
    common = dataset_dir / "_common_metadata"
    if not common.is_file():
        raise FileNotFoundError(f"Missing catalog schema metadata: {common}")
    skymap = catalog_dir / "skymap.fits"
    return HatsCatalogLayout(root=root, catalog_dir=catalog_dir, dataset_dir=dataset_dir, common_metadata=common, parquet_files=tuple(Path(str(path)) for path in catalog.get_pixel_paths()), skymap=skymap if skymap.is_file() else None, margins=margins, ra_column=catalog.catalog_info.ra_column or "ra", dec_column=catalog.catalog_info.dec_column or "dec")


def load_inspection_context(dataset_root: str | Path) -> InspectionContext:
    """Read catalog metadata once for reuse across schema and scalar summaries."""
    layout = discover_hats_catalog(dataset_root)
    schema = pq.read_schema(layout.common_metadata)
    return InspectionContext(layout, schema, schema_column_info(schema), total_rows(layout.parquet_files))


def catalog_row_counts(layout: HatsCatalogLayout) -> dict:
    """Return the selected primary/catalog total and separate margin totals without counting boundary duplicates as objects."""
    return {"primary": total_rows(layout.parquet_files), "margins": {str(path): total_rows(discover_hats_catalog(path).parquet_files) for path in layout.margins}}


def schema_column_info(schema: pa.Schema) -> dict[str, ColumnInfo]:
    """Describe stored struct paths and metadata in schema order; lists remain typed fields rather than flattened values."""
    return {name: ColumnInfo(name=name, parquet_name=name, dtype=str(field.type), metadata=_decode_metadata(field.metadata), is_nested=pa.types.is_nested(field.type)) for name, field in schema_fields(schema).items()}


def collect_schema_summary(columns: Mapping[str, ColumnInfo]) -> list[dict]:
    """Return schema rows with complete decoded metadata and convenient common annotations, without printing or saving."""
    return [{"column": info.name, "parquet_name": info.parquet_name, "dtype": info.dtype, "unit": info.metadata.get("unit", ""), "description": info.metadata.get("description", ""), "inner_shape": info.metadata.get("_inner_shape", ""), "metadata": dict(info.metadata)} for info in columns.values()]


def compute_null_rates(parquet_files: Sequence[Path], columns: Mapping[str, ColumnInfo], n_rows: int) -> list[dict]:
    """Count actual Arrow nulls in scalar fields; NaN values and scientific quality flags are separate concepts."""
    names = [name for name, info in columns.items() if not info.is_nested]
    counts = scalar_null_counts_from_batches(_iter_batches(parquet_files, names), names)
    return [{"column": name, "missing": counts[name], "missing_rate": counts[name] / n_rows if n_rows else math.nan} for name in names]


def _decode_metadata(metadata: dict[bytes, bytes] | None) -> dict[str, str]:
    if not metadata:
        return {}
    out: dict[str, str] = {}
    for key, value in metadata.items():
        k = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else str(key)
        v = value.decode("utf-8", errors="replace") if isinstance(value, bytes) else str(value)
        out[k] = v
    return out


def total_rows(parquet_files: Sequence[Path]) -> int:
    """Sum Parquet footer row totals without reading column payloads."""
    total = 0
    for path in parquet_files:
        total += pq.ParquetFile(path).metadata.num_rows
    return int(total)


def _iter_batches(
    parquet_files: Sequence[Path],
    column_names: Sequence[str],
    derived_columns: Mapping[str, DerivedColumnSpec] | None = None,
    batch_size: int = 65_536,
):
    if not column_names:
        return
    physical_columns = _physical_scan_columns(column_names, derived_columns)
    derived_names = _requested_derived_columns(column_names, derived_columns)
    for path in parquet_files:
        parquet = pq.ParquetFile(path)
        fields = schema_column_info(parquet.schema_arrow)
        for name in physical_columns:
            _require_scalar_column(fields, name, "inspect")
        validate_expression_schema(parquet.schema_arrow, {name: derived_columns[name] for name in derived_names})
        for batch in iter_expression_batches(parquet, physical_columns, batch_size=batch_size):
            yield _append_derived_columns(batch, derived_names, derived_columns)


def _null_count_for_array(array: "pa.Array") -> int:
    return int(array.null_count)


def scalar_null_counts_from_batches(
    batches: Iterable["pa.RecordBatch"], column_names: Sequence[str]
) -> dict[str, int]:
    """Count top-level Arrow nulls for scalar columns."""

    counts = {name: 0 for name in column_names}
    for batch in batches:
        for name in column_names:
            counts[name] += _null_count_for_array(batch.column(name))
    return counts


def compute_unique_counts(
    parquet_files: Sequence[Path],
    column: str,
    include_missing: bool = True,
    filter_spec: FilterSpec | None = None,
    derived_columns: Mapping[str, DerivedColumnSpec] | None = None,
) -> Counter:
    """Count typed scalar values; nulls use None and all floating NaNs share the np.nan key."""
    counts: Counter = Counter()
    scan_columns = list(dict.fromkeys([column, *_filter_columns(filter_spec)]))
    for batch in _iter_batches(parquet_files, scan_columns, derived_columns):
        keep = _batch_filter_mask(batch, filter_spec)
        arr = batch.column(column)
        for value, selected in zip(arr.to_pylist(), keep):
            if not selected:
                continue
            if value is None:
                if include_missing:
                    counts[None] += 1
            else:
                counts[np.nan if isinstance(value, float) and math.isnan(value) else value] += 1
    return counts


def _require_scalar_column(
    columns: dict[str, ColumnInfo],
    column: str,
    purpose: str,
    derived_columns: Mapping[str, DerivedColumnSpec] | None = None,
) -> None:
    if derived_columns and column in derived_columns:
        return
    if column not in columns:
        raise ValueError(f"Cannot {purpose} unknown column {column!r}.")
    if columns[column].is_nested:
        raise ValueError(f"Cannot {purpose} nested tensor column {column!r}.")


def _array_to_numeric(array: "pa.Array") -> np.ndarray:
    data = array.to_pandas()
    values = np.asarray(data, dtype=float)
    return values


def _apply_transform(values: np.ndarray, transform: str) -> tuple[np.ndarray, int]:
    dropped = 0
    finite = values[np.isfinite(values)]
    if transform == "none":
        return finite, dropped
    if transform in {"log10", "ln"}:
        keep = finite > 0
        dropped = int(np.count_nonzero(~keep))
        finite = finite[keep]
        if transform == "log10":
            return np.log10(finite), dropped
        return np.log(finite), dropped
    if transform == "log1p":
        keep = finite > -1
        dropped = int(np.count_nonzero(~keep))
        return np.log1p(finite[keep]), dropped
    if transform == "asinh":
        return np.arcsinh(finite), dropped
    raise ValueError(f"Unsupported transform: {transform}")


def collect_hist_values(
    parquet_files: Sequence[Path],
    spec: HistSpec,
    filter_spec: FilterSpec | None = None,
    derived_columns: Mapping[str, DerivedColumnSpec] | None = None,
) -> tuple[np.ndarray, dict[str, int]]:
    """Collect selected transformed scalars in memory and report null, nonfinite, and transform-domain exclusions."""
    chunks = []
    total = 0
    nulls = 0
    nonfinite = 0
    transform_dropped = 0
    scan_columns = list(dict.fromkeys([spec.column, *_filter_columns(filter_spec)]))
    for batch in _iter_batches(parquet_files, scan_columns, derived_columns):
        keep = _batch_filter_mask(batch, filter_spec)
        arr = batch.column(spec.column)
        total += int(np.count_nonzero(keep))
        null_mask = np.asarray(arr.is_null().to_numpy(zero_copy_only=False), dtype=bool)
        nulls += int(np.count_nonzero(null_mask & keep))
        raw = _array_to_numeric(arr)[keep]
        null_mask = null_mask[keep]
        nonfinite += int(np.count_nonzero(~np.isfinite(raw) & ~null_mask))
        transformed, dropped = _apply_transform(raw, spec.transform)
        transform_dropped += dropped
        if transformed.size:
            chunks.append(transformed)
    values = np.concatenate(chunks) if chunks else np.array([], dtype=float)
    return values, {
        "total": total,
        "nulls": int(nulls),
        "nonfinite": int(nonfinite),
        "transform_dropped": int(transform_dropped),
        "plotted": int(values.size),
    }


def plot_histogram(
    values: np.ndarray,
    spec: HistSpec,
    *,
    bins: int = 50,
    fig=None,
    ax=None,
    color: str = "#376996",
):
    """Plot one histogram and return ``(fig, ax)`` for notebook reuse."""

    if fig is None or ax is None:
        fig, ax = plt.subplots(figsize=(7, 4.5))
    ax.hist(values, bins=bins, color=color, alpha=0.9)
    xlabel = spec.column if spec.transform == "none" else f"{spec.transform}({spec.column})"
    ax.set_xlabel(xlabel)
    ax.set_ylabel("Count")
    ax.set_title(xlabel)
    fig.tight_layout()
    return fig, ax


def moc_from_hats_skymap(skymap_path: Path):
    """Build a true MOC from a HATS skymap FITS table."""

    with fits.open(skymap_path) as hdul:
        data = hdul[1].data
        header = hdul[1].header
        nside = int(header["NSIDE"])
        ordering = str(header.get("ORDERING", "NESTED")).upper()
        if ordering != "NESTED":
            raise ValueError(f"Expected NESTED HATS skymap, got ORDERING={ordering!r}.")
        order = int(round(math.log2(nside)))
        ipix = np.asarray(data["PIXEL"], dtype=np.uint64)
    return MOC.from_healpix_cells(ipix=ipix, depth=order, max_depth=order)


def moc_from_points(parquet_files: Sequence[Path], max_order: int, *, ra_column: str = "ra", dec_column: str = "dec"):
    """Collect finite catalog coordinates in memory and construct a point MOC at the requested order."""
    ra_chunks = []
    dec_chunks = []
    for batch in _iter_batches(parquet_files, [ra_column, dec_column]):
        ra_chunks.append(_array_to_numeric(batch.column(ra_column)))
        dec_chunks.append(_array_to_numeric(batch.column(dec_column)))
    if not ra_chunks:
        raise ValueError("Cannot build point MOC: no ra/dec rows found.")
    ra = np.concatenate(ra_chunks)
    dec = np.concatenate(dec_chunks)
    keep = np.isfinite(ra) & np.isfinite(dec)
    return MOC.from_lonlat(ra[keep] * u.deg, dec[keep] * u.deg, max_norder=max_order)


def build_coverage_moc(layout: HatsCatalogLayout, fallback_order: int = 10):
    """Build a coverage MOC from HATS skymap.fits or ra/dec fallback."""

    if layout.skymap is not None:
        return moc_from_hats_skymap(layout.skymap), f"HATS skymap: {layout.skymap}"
    return moc_from_points(layout.parquet_files, fallback_order, ra_column=layout.ra_column, dec_column=layout.dec_column), "fallback point MOC from catalog coordinates"


def plot_coverage_moc(moc, *, fig=None, ax=None, title: str = "HATS catalog sky coverage"):
    """Plot a coverage MOC and return ``(fig, ax)``."""

    if fig is None or ax is None:
        fig = plt.figure(figsize=(10, 5))
        wcs = WCS(naxis=2)
        wcs.wcs.ctype = ["RA---AIT", "DEC--AIT"]
        wcs.wcs.crval = [0.0, 0.0]
        wcs.wcs.crpix = [500.0, 250.0]
        wcs.wcs.cdelt = [-0.36, 0.36]
        ax = fig.add_subplot(111, projection=wcs)
    else:
        wcs = ax.wcs
    moc.fill(ax=ax, wcs=wcs, alpha=0.55, color="#376996")
    moc.border(ax=ax, wcs=wcs, color="#1f2d3a", linewidth=0.8)
    ax.coords.grid(color="0.7", linestyle=":", linewidth=0.6)
    ax.set_xlabel("RA")
    ax.set_ylabel("Dec")
    ax.set_title(title)
    fig.tight_layout()
    return fig, ax


def compute_filter_counts(
    parquet_files: Sequence[Path],
    filters: Mapping[str, FilterSpec],
    n_rows: int,
    derived_columns: Mapping[str, DerivedColumnSpec] | None = None,
) -> list[FilterCountSummary]:
    """Count all filters in one scalar scan, evaluating each cut independently."""
    cut_specs = {
        name: [FilterSpec(name=spec.name, cuts=(cut,)) for cut in spec.cuts]
        for name, spec in filters.items()
    }
    excluded = {name: [0] * len(spec.cuts) for name, spec in filters.items()}
    kept = {name: 0 if spec.cuts else n_rows for name, spec in filters.items()}
    scan_columns = list(dict.fromkeys(
        column for spec in filters.values() for column in _filter_columns(spec)
    ))
    if scan_columns and n_rows:
        for batch in _iter_batches(parquet_files, scan_columns, derived_columns):
            for name, cuts in cut_specs.items():
                if not cuts:
                    continue
                combined = np.ones(batch.num_rows, dtype=bool)
                for index, cut in enumerate(cuts):
                    passed = _batch_filter_mask(batch, cut)
                    excluded[name][index] += batch.num_rows - int(np.count_nonzero(passed))
                    combined &= passed
                kept[name] += int(np.count_nonzero(combined))
    return [
        FilterCountSummary(spec, n_rows, kept[name], tuple(excluded[name]))
        for name, spec in filters.items()
    ]
