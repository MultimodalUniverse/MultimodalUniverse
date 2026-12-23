"""Build HATS collections from prepared Arrow tables or immutable Parquet shards.

Dataset builders own scientific selections, serialization, input-shard placement, and extraction checkpoints. These writers own spatial ingestion, generic storage checks, and their ingestion workspace. Product fields are passed through without interpreting their names or scientific meaning.

``write_hats`` accepts small in-memory inputs for a fresh build. ``write_hats_from_parquet_dir`` uses the native batched reader and supports explicit guarded resume. Large inputs should use Parquet shards because in-memory tables can be serialized to multiple Dask workers.
"""

import contextlib
import hashlib
from importlib.metadata import version
import json
import logging
import math
import os
from pathlib import Path
import shutil
import tempfile
import threading
import time

from dask.distributed import Client
from filelock import FileLock
from hats import read_hats
from hats.catalog.dataset.collection_properties import CollectionProperties
from hats.io.validation import is_valid_collection
from hats_import import CollectionArguments
from hats_import.catalog.file_readers import InputReader, ParquetPyarrowReader
from hats_import.pipeline import pipeline_with_client
import numpy as np
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

LOGGER = logging.getLogger(__name__)
_OWNER = "mmu.hats_import"
_MARKER = ".mmu_hats_owned.json"
_MANIFEST = "manifest.json"
_COMPLETED = "completed.json"
_FORMAT_VERSION = 1


def to_native_endian(array: np.ndarray) -> np.ndarray:
    """Return ``array`` in native byte order, copying only when a swap is needed."""
    if array.dtype.isnative:
        return array
    return array.byteswap().view(array.dtype.newbyteorder("="))


def np_to_pyarrow_list(array: np.ndarray) -> pa.Array:
    """Convert a 1D NumPy array to an Arrow array or a 2D array to one list per row."""
    if array.ndim not in (1, 2):
        raise ValueError(f"np_to_pyarrow_list expects 1D or 2D, got ndim={array.ndim}")
    if array.ndim == 2:
        n_lists, length = array.shape
        if n_lists * length > np.iinfo(np.int32).max:
            raise ValueError("ListArray offsets exceed int32; prepare large-list Parquet shards instead.")
    values = pa.array(to_native_endian(array).reshape(-1))
    if array.ndim == 1:
        return values
    offsets = np.arange(n_lists + 1, dtype=np.int32) * length
    return pa.ListArray.from_arrays(values=values, offsets=offsets)


class ArrowTableReader(InputReader):
    """Yield prepared Arrow tables, optionally projecting requested columns."""

    def __init__(self, tables: list[pa.Table]):
        self.tables = tables

    def read(self, input_file, read_columns=None):
        table = self.tables[int(input_file)]
        yield table.select(read_columns) if read_columns else table


@contextlib.contextmanager
def _client_ctx(client: Client | None, n_workers: int, debug: bool):
    """Reuse a caller-owned client or create and close a private single-thread-per-worker client."""
    if client is not None:
        yield client
        return
    kwargs = {"n_workers": 1, "threads_per_worker": 1, "processes": False} if debug else {"n_workers": n_workers, "threads_per_worker": 1}
    with Client(**kwargs, dashboard_address=None) as created:
        stop = threading.Event()

        def monitor():
            process = psutil.Process()
            while not stop.is_set():
                try:
                    rss = process.memory_info().rss + sum(child.memory_info().rss for child in process.children(recursive=True))
                    LOGGER.info("Memory: process+children=%.1f GB, system_available=%.1f GB", rss / 1e9, psutil.virtual_memory().available / 1e9)
                except psutil.Error:
                    LOGGER.warning("Could not sample ingestion process memory", exc_info=True)
                stop.wait(60)

        thread = threading.Thread(target=monitor, daemon=True)
        thread.start()
        try:
            yield created
        finally:
            stop.set()
            thread.join(timeout=5)


def _local_path(value, label):
    if not isinstance(value, (str, os.PathLike)) or not str(value).strip() or "://" in str(value):
        raise ValueError(f"{label} must be a nonempty local filesystem path.")
    path = Path(value).expanduser().absolute()
    for part in (path, *path.parents):
        if part.is_symlink():
            raise ValueError(f"{label} must not traverse a symlink: {part}")
    return path.resolve()


def _overlaps(left, right):
    return left == right or left in right.parents or right in left.parents


@contextlib.contextmanager
def _locks(paths):
    with contextlib.ExitStack() as stack:
        for path in sorted(paths):
            stack.enter_context(FileLock(str(path), timeout=0))
        yield


def _paths(output_path, catalog_name, ingest_scratch_parent=None):
    if not isinstance(catalog_name, str) or not catalog_name.strip() or catalog_name in (".", "..") or any(char in catalog_name for char in ("/", "\\", "\x00")):
        raise ValueError("catalog_name must be a nonempty single directory name.")
    output = _local_path(output_path, "output_path")
    target = _local_path(output / catalog_name, "catalog target")
    parent = _local_path(ingest_scratch_parent if ingest_scratch_parent is not None else output / "_hats_ingest_scratch", "ingest_scratch_parent")
    if parent in {Path("/"), Path("/tmp"), Path("/var/tmp"), Path("/dev/shm"), Path(tempfile.gettempdir()).resolve()}:
        raise ValueError("ingest_scratch_parent must be a dedicated directory, not a shared scratch root.")
    workspace = _local_path(parent / f"hats_import_{catalog_name}", "ingestion workspace")
    if _overlaps(target, workspace):
        raise ValueError("Catalog output and ingestion workspace must not overlap.")
    lock_paths = [_local_path(output / f".{catalog_name}.hats.lock", "catalog lock"), _local_path(parent / f".hats_import_{catalog_name}.lock", "workspace lock")]
    lock = _locks(lock_paths)
    return output, target, workspace, lock


def validate_parquet_compression(compression: str = "zstd", compression_level: int | None = 15) -> dict:
    """Validate compression settings and return normalized Parquet keyword arguments."""
    if not isinstance(compression, str) or compression.lower() not in {"none", "snappy", "gzip", "brotli", "lz4", "zstd"}:
        raise ValueError("compression must be one of: none, snappy, gzip, brotli, lz4, zstd.")
    compression = compression.lower()
    if compression != "none" and not pa.Codec.is_available(compression):
        raise ValueError(f"Compression codec is unavailable: {compression}")
    if compression_level is not None:
        if type(compression_level) is not int:
            raise ValueError("compression_level must be an integer or null.")
        if compression == "none" or not pa.Codec.supports_compression_level(compression):
            raise ValueError(f"compression_level must be null for {compression} compression.")
        if not pa.Codec.minimum_compression_level(compression) <= compression_level <= pa.Codec.maximum_compression_level(compression):
            raise ValueError(f"compression_level is outside the supported range for {compression}: {compression_level}")
    return {"compression": compression, "compression_level": compression_level}


def _options(
    *,
    pixel_threshold,
    lowest_healpix_order,
    margin_threshold_arcsec,
    compression,
    compression_level,
    n_workers,
    debug,
    chunksize=None,
):
    """Validate common ingestion settings and return the canonical layout used for checkpoints."""
    for name, value in (("pixel_threshold", pixel_threshold), ("n_workers", n_workers)):
        if type(value) is not int or value <= 0:
            raise ValueError(f"{name} must be a positive integer.")
    if type(lowest_healpix_order) is not int or not 0 <= lowest_healpix_order <= 10:
        raise ValueError("lowest_healpix_order must be an integer between 0 and 10.")
    if isinstance(margin_threshold_arcsec, bool) or not isinstance(margin_threshold_arcsec, (int, float)) or not math.isfinite(margin_threshold_arcsec) or margin_threshold_arcsec <= 0:
        raise ValueError("margin_threshold_arcsec must be finite and positive.")
    if type(debug) is not bool:
        raise ValueError("debug must be a boolean.")
    return {
        "pixel_threshold": pixel_threshold,
        "lowest_healpix_order": lowest_healpix_order,
        "margin_threshold_arcsec": float(margin_threshold_arcsec),
        "chunksize": chunksize,
        **validate_parquet_compression(compression, compression_level),
    }


def _parquet_files(root):
    """Discover Parquet inputs without following symlinks, within seven directory levels and 120 seconds."""
    deadline = time.monotonic() + 120
    files = []
    pending = [(root, 0)]
    while pending:
        directory, depth = pending.pop()
        with os.scandir(directory) as entries:
            for entry in entries:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"Parquet discovery exceeded 120 seconds under {root}; narrow the input directory.")
                if entry.is_symlink():
                    raise ValueError(f"Parquet discovery does not follow symlinks: {entry.path}")
                if entry.is_dir(follow_symlinks=False):
                    if depth >= 7:
                        raise ValueError(f"Parquet discovery exceeds seven directory levels at {entry.path}; narrow the input directory.")
                    pending.append((Path(entry.path), depth + 1))
                elif entry.is_file(follow_symlinks=False) and entry.name.endswith(".parquet"):
                    files.append(Path(entry.path))
    return sorted(files)


def _check_schema(schema):
    if len(schema.names) != len(set(schema.names)):
        raise ValueError("Input schema must not contain duplicate column names.")
    for name in ("ra", "dec"):
        if name not in schema.names or schema.field(name).type != pa.float64():
            raise ValueError(f"Input schema requires {name!r} with Arrow float64 type.")
    if "_healpix_29" in schema.names:
        raise ValueError("Input must not contain the generated _healpix_29 column.")
    types = [field.type for field in schema]
    while types:
        dtype = types.pop()
        if isinstance(dtype, pa.BaseExtensionType):
            raise ValueError("Prepared inputs must use plain Arrow types, without extension types.")
        types.extend(dtype.field(index).type for index in range(dtype.num_fields))
        if pa.types.is_dictionary(dtype):
            types.append(dtype.value_type)


def _schema_digest(schema):
    return hashlib.sha256(schema.serialize().to_pybytes()).hexdigest()


def _input_inventory(paths):
    schema = None
    rows = 0
    inventory = []
    for path in paths:
        before = path.stat()
        metadata = pq.read_metadata(path)
        candidate = metadata.schema.to_arrow_schema()
        _check_schema(candidate)
        if schema is None:
            schema = candidate
        elif not schema.equals(candidate, check_metadata=True):
            raise ValueError(f"Input Arrow schema differs from {paths[0]}: {path}")
        after = path.stat()
        if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
            raise ValueError(f"Input changed while inspecting metadata: {path}")
        inventory.append({"path": str(path), "size": after.st_size, "mtime_ns": after.st_mtime_ns, "schema": _schema_digest(candidate), "rows": metadata.num_rows})
        rows += metadata.num_rows
    if not paths or not rows:
        raise ValueError("Ingestion requires at least one input row in prepared Parquet files.")
    return schema, rows, inventory


def _unchanged_inputs(root, inventory):
    paths = _parquet_files(root)
    if [str(path) for path in paths] != [entry["path"] for entry in inventory]:
        raise ValueError("Input Parquet inventory changed during ingestion.")
    for path, entry in zip(paths, inventory):
        stat = path.stat()
        if (stat.st_size, stat.st_mtime_ns) != (entry["size"], entry["mtime_ns"]):
            raise ValueError(f"Input changed during ingestion: {path}")


def _read_json(path):
    if path.is_symlink():
        raise ValueError(f"Managed workspace metadata must not be a symlink: {path}")
    try:
        with path.open(encoding="utf-8") as stream:
            value = json.load(stream)
    except (OSError, ValueError) as exc:
        raise ValueError(f"Missing or malformed workspace metadata: {path}") from exc
    if not isinstance(value, dict):
        raise ValueError(f"Workspace metadata must be a JSON object: {path}")
    return value


def _write_json(path, value):
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, prefix=f".{path.name}.", suffix=".tmp", delete=False) as stream:
        temporary = Path(stream.name)
        json.dump(value, stream, indent=2, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def _owner(target, workspace):
    return {"owner": _OWNER, "format_version": _FORMAT_VERSION, "target": str(target), "workspace": str(workspace)}


def _nonempty(path):
    if not path.exists():
        return False
    if not path.is_dir():
        raise ValueError(f"Expected a directory: {path}")
    return next(path.iterdir(), None) is not None


def _prepare_workspace(target, workspace, manifest, resume):
    if resume:
        if not workspace.is_dir() or _read_json(workspace / _MARKER) != _owner(target, workspace):
            raise ValueError(f"Resume requires a matching owned ingestion workspace: {workspace}")
        existing = _read_json(workspace / _MANIFEST)
        if existing != manifest:
            changed = sorted(key for key in set(existing) | set(manifest) if existing.get(key) != manifest.get(key) or (key in existing) != (key in manifest))
            raise ValueError(f"Incompatible ingestion workspace; changed manifest fields: {changed}. Existing state was preserved.")
        LOGGER.info("Resuming matching ingestion workspace %s", workspace)
    else:
        if _nonempty(target) or _nonempty(workspace):
            raise FileExistsError(f"Fresh ingestion requires an absent or empty catalog target and workspace: {target}, {workspace}. Request resume only for matching owned state.")
        workspace.mkdir(parents=True, exist_ok=True)
        _write_json(workspace / _MARKER, _owner(target, workspace))
        _write_json(workspace / _MANIFEST, manifest)
        LOGGER.info("Created ingestion workspace %s", workspace)


def _run_pipeline(arguments, client, n_workers, debug, *, sparse_mapping=False):
    pipeline_error = None
    completed = False
    try:
        with _client_ctx(client, n_workers, debug) as active:
            mapper = None
            try:
                if sparse_mapping:
                    from mmu._hats_mapping import SparseMappingClient

                    mapper = SparseMappingClient(active)
                pipeline_with_client(arguments, mapper if mapper is not None else active)
                if mapper is not None:
                    mapper.finish_mapping()
                completed = True
            except BaseException as exc:
                pipeline_error = exc
                if mapper is not None:
                    try:
                        mapper.cancel_mapping()
                    except Exception:
                        LOGGER.warning("Could not cancel pending HATS mapping tasks", exc_info=True)
                raise
    except BaseException as exc:
        if pipeline_error is not None:
            if exc is not pipeline_error:
                LOGGER.error("Dask shutdown also failed after ingestion failed", exc_info=True)
                raise pipeline_error from exc
            raise
        if not completed or not isinstance(exc, Exception):
            raise
        LOGGER.warning("Dask shutdown failed after ingestion completed; checking output before returning", exc_info=True)


def _field_matches(expected, actual, *, list_element=False):
    if (not list_element and expected.name != actual.name) or expected.type != actual.type or expected.nullable != actual.nullable or (expected.metadata or {}) != (actual.metadata or {}):
        return False
    if pa.types.is_dictionary(expected.type):
        return _field_matches(pa.field("value", expected.type.value_type), pa.field("value", actual.type.value_type))
    is_list = pa.types.is_list(expected.type) or pa.types.is_large_list(expected.type) or pa.types.is_fixed_size_list(expected.type)
    return all(_field_matches(expected.type.field(index), actual.type.field(index), list_element=is_list) for index in range(expected.type.num_fields))


def _validate_output(target, schema, expected_rows):
    """Check storage structure, original fields, and row counts using metadata rather than product payloads."""
    properties = CollectionProperties.read_from_dir(target)
    if properties.all_indexes:
        raise ValueError("Ingestion output must not contain unexpected index catalog references.")
    members = []
    for reference in [properties.hats_primary_table_url, *(properties.all_margins or [])]:
        if not isinstance(reference, str) or len(Path(reference).parts) != 1 or Path(reference).is_absolute() or any(char in reference for char in (":", "\\")):
            raise ValueError(f"HATS collection member must be a local child directory: {reference!r}")
        member = _local_path(target / reference, "HATS collection member")
        if member.parent != target:
            raise ValueError(f"HATS member escapes the collection: {member}")
        members.append(member)
    primary = members[0]
    if primary != target / target.name:
        raise ValueError("HATS primary catalog does not match the requested collection layout.")
    if len(set(members)) != len(members):
        raise ValueError("HATS collection contains duplicate member references.")
    if not is_valid_collection(target, strict=True, fail_fast=True, verbose=False):
        raise ValueError(f"Invalid HATS collection: {target}")
    for member in members:
        catalog = read_hats(member)
        rows = 0
        for path in catalog.get_pixel_paths():
            path = _local_path(str(path), "HATS partition")
            if not path.is_relative_to(member):
                raise ValueError(f"HATS partition escapes its catalog: {path}")
            metadata = pq.read_metadata(path)
            candidate = metadata.schema.to_arrow_schema()
            for field in schema:
                if field.name not in candidate.names or not _field_matches(field, candidate.field(field.name)):
                    raise ValueError(f"Original field type or metadata changed for {field.name!r} in {path}")
            rows += metadata.num_rows
        if rows != catalog.catalog_info.total_rows:
            raise ValueError(f"HATS catalog row-count metadata disagrees with its partitions: {member}")
        if member == primary and rows != expected_rows:
            raise ValueError(f"HATS primary row count changed: expected {expected_rows}, found {rows}")


def _cleanup_workspace(target, workspace):
    if _read_json(workspace / _MARKER) != _owner(target, workspace):
        raise ValueError(f"Refusing cleanup of an unrelated ingestion workspace: {workspace}")
    manifest = _read_json(workspace / _MANIFEST)
    completed = _read_json(workspace / _COMPLETED)
    if manifest.get("target") != str(target) or completed != {"manifest_sha256": hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()}:
        raise ValueError("Cleanup requires matching successfully validated ingestion state.")
    # Refuse symlinked contents so recursive removal cannot affect another tree.
    deadline = time.monotonic() + 120
    pending = [(workspace, 0)]
    while pending:
        directory, depth = pending.pop()
        with os.scandir(directory) as entries:
            for entry in entries:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Workspace cleanup inspection exceeded 120 seconds; no files were deleted.")
                if entry.is_symlink():
                    raise ValueError(f"Refusing cleanup of a workspace containing a symlink: {entry.path}")
                if entry.is_dir(follow_symlinks=False):
                    if depth >= 7:
                        raise ValueError("Workspace cleanup inspection exceeds seven directory levels; no files were deleted.")
                    pending.append((Path(entry.path), depth + 1))
    shutil.rmtree(workspace)
    LOGGER.info("Removed validated ingestion workspace %s", workspace)


def cleanup_hats_ingest_workspace(output_path, catalog_name, *, ingest_scratch_parent=None):
    """Remove only a matching owned, successfully validated ingestion workspace.

Call after any additional caller checks succeed when ingestion used ``retain_checkpoints=True``. Input Parquet shards, catalog output, unrelated sibling workspaces, and the shared scratch parent are never deleted. Catalog and workspace lock files are intentionally retained for consistent locking across processes.
    """
    output, target, workspace, lock = _paths(output_path, catalog_name, ingest_scratch_parent)
    if not output.is_dir() or not workspace.is_dir():
        raise ValueError("Cleanup requires an existing output root and owned ingestion workspace.")
    with lock:
        _cleanup_workspace(target, workspace)


def _ingest(reader, input_files, schema, rows, output_path, catalog_name, options, n_workers, debug, client, *, inventory, resume=False, ingest_scratch_parent=None, retain_checkpoints=False, source=None):
    output, target, workspace, lock = _paths(output_path, catalog_name, ingest_scratch_parent)
    if source is not None and (_overlaps(source, target) or _overlaps(source, workspace)):
        raise ValueError("Input shards must not overlap catalog output or the managed ingestion workspace.")
    manifest = {"format_version": _FORMAT_VERSION, "target": str(target), "catalog_name": catalog_name, "inputs": inventory, "schema": _schema_digest(schema), "rows": rows, "layout": options, "versions": {name: version(name) for name in ("hats", "hats-import", "pyarrow", "dask", "distributed")}}
    output.mkdir(parents=True, exist_ok=True)
    with lock:
        _prepare_workspace(target, workspace, manifest, resume)
        LOGGER.info("Ingesting %d prepared input(s), %d rows into %s; workers=%d, chunksize=%s", len(input_files), rows, target, n_workers, options["chunksize"])
        if not (workspace / _COMPLETED).exists():
            # Native ingestion mutates its Parquet kwargs; keep checkpoint settings separate.
            write_options = {key: options[key] for key in ("compression", "compression_level")}
            catalog_options = {}
            if "highest_healpix_order" in options:
                catalog_options["highest_healpix_order"] = options["highest_healpix_order"]
            sparse_mapping = options.get("sparse_mapping", False)
            if sparse_mapping:
                catalog_options["expected_total_rows"] = rows
            arguments = CollectionArguments(output_artifact_name=catalog_name, output_path=str(output), tmp_dir=str(workspace), write_table_kwargs=write_options, delete_intermediate_parquet_files=False, delete_resume_log_files=False).catalog(input_file_list=input_files, file_reader=reader, ra_column="ra", dec_column="dec", pixel_threshold=options["pixel_threshold"], lowest_healpix_order=options["lowest_healpix_order"], **catalog_options).add_margin(margin_threshold=options["margin_threshold_arcsec"], is_default=True)
            if sparse_mapping:
                _run_pipeline(arguments, client, n_workers, debug, sparse_mapping=True)
            else:
                _run_pipeline(arguments, client, n_workers, debug)
        _validate_output(target, schema, rows)
        if source is not None:
            _unchanged_inputs(source, inventory)
        completion = {"manifest_sha256": hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()}
        if (workspace / _COMPLETED).exists():
            if _read_json(workspace / _COMPLETED) != completion:
                raise ValueError("Completion metadata does not match the validated ingestion manifest.")
        else:
            _write_json(workspace / _COMPLETED, completion)
        if not retain_checkpoints:
            _cleanup_workspace(target, workspace)
        return os.path.join(os.fspath(output_path), catalog_name, catalog_name)


def write_hats(
    tables: list[pa.Table],
    output_path: str,
    catalog_name: str,
    *,
    pixel_threshold: int = 100_000,
    lowest_healpix_order: int = 4,
    margin_threshold_arcsec: float = 10.0,
    compression: str = "zstd",
    compression_level: int | None = 15,
    n_workers: int = 32,
    debug: bool = False,
    client: Client | None = None,
) -> str:
    """Write a fresh HATS collection from prepared in-memory Arrow tables.

Tables must share the same schema, with ``ra`` and ``dec`` as float64 columns. Other fields, including nested products and their field metadata, pass through without scientific interpretation. No object-ID column is required. The returned string is ``output_path/catalog_name/catalog_name``.

``pixel_threshold`` limits rows per output partition; ``lowest_healpix_order`` is the coarsest order; ``margin_threshold_arcsec`` is the default margin width. ``compression`` and ``compression_level`` apply to primary and margin Parquet files, defaulting to ZSTD level 15. Use ``compression_level=None`` for codecs without levels or for a codec's own default level; settings are validated before ingestion.

``n_workers`` controls a private Dask client; ``debug=True`` uses one in-process worker. A supplied ``client`` is reused and remains open.

This interface does not support resume or serialize inputs to disk. A nonempty target or workspace is refused. Failed output and workspace are preserved for investigation; use a fresh destination for another in-memory build. Large or resumable builds should prepare durable Parquet shards and use ``write_hats_from_parquet_dir``.
    """
    options = _options(pixel_threshold=pixel_threshold, lowest_healpix_order=lowest_healpix_order, margin_threshold_arcsec=margin_threshold_arcsec, compression=compression, compression_level=compression_level, n_workers=n_workers, debug=debug)
    if not tables or not all(isinstance(table, pa.Table) for table in tables):
        raise ValueError("tables must contain prepared Arrow tables.")
    schema = tables[0].schema
    _check_schema(schema)
    if any(not schema.equals(table.schema, check_metadata=True) for table in tables):
        raise ValueError("All prepared Arrow tables must have identical schemas and metadata.")
    rows = sum(table.num_rows for table in tables)
    if not rows:
        raise ValueError("Ingestion requires at least one input row.")
    return _ingest(ArrowTableReader(tables), [str(index) for index in range(len(tables))], schema, rows, output_path, catalog_name, options, n_workers, debug, client, inventory=[{"table": index, "rows": table.num_rows} for index, table in enumerate(tables)])


def write_hats_from_parquet_dir(
    parquet_dir: str,
    output_path: str,
    catalog_name: str,
    *,
    pixel_threshold: int = 100_000,
    lowest_healpix_order: int = 4,
    margin_threshold_arcsec: float = 10.0,
    compression: str = "zstd",
    compression_level: int | None = 15,
    chunksize: int = 500_000,
    n_workers: int = 32,
    debug: bool = False,
    client: Client | None = None,
    resume: bool = False,
    ingest_scratch_parent: str | None = None,
    retain_checkpoints: bool = False,
    highest_healpix_order: int | None = None,
    sparse_mapping: bool = False,
) -> str:
    """Write a HATS collection from immutable Parquet shards with explicit guarded resume.

``parquet_dir`` is a local dataset-owned directory, recursively inspected without following symlinks, within seven levels and 120 seconds. Files must share the same Arrow schema including metadata and supply float64 ``ra`` and ``dec`` columns. The native reader streams up to ``chunksize`` rows per batch; reducers may still hold a complete output partition. No scientific product or object-ID requirements are imposed.

``output_path`` contains the collection named ``catalog_name``; return its inner catalog path. Partition, margin, and compression arguments have the same meanings as in ``write_hats``. ``compression`` and ``compression_level`` apply to primary and margin Parquet files, defaulting to ZSTD level 15. They do not rewrite source shards and must match the retained manifest on resume; use ``compression_level=None`` for codecs without levels or for a codec's own default level. The shared output root may already contain other catalogs.

``n_workers``, ``debug``, and ``client`` have the same meanings as in ``write_hats``; a supplied client remains open.

``highest_healpix_order`` optionally overrides the hats-import maximum partition order.
``sparse_mapping=True`` bounds submissions and avoids dense per-file row-count histograms.
Native binning and alignment still use dense histograms whose size grows by a factor
of four per order. Both options are matched against the manifest on resume.

``resume=False`` requires absent or empty target/workspace directories. ``resume=True`` requires an existing matching owned workspace; it does not start a fresh build. Input paths, sizes, timestamps, schemas, versions, and layout settings must match; worker count and debug mode may change. Inputs must remain immutable because metadata identity is not a full content checksum.

``ingest_scratch_parent`` overrides the default ``output_path/_hats_ingest_scratch`` parent; the workspace is named ``hats_import_<catalog_name>``. Both inputs and workspace must use persistent storage for cross-job resume. Failures preserve them and the partial output. Successful validation removes only the managed workspace unless ``retain_checkpoints=True``; retained state can be released with ``cleanup_hats_ingest_workspace`` after caller checks succeed.
    """
    for name, value in (("resume", resume), ("retain_checkpoints", retain_checkpoints), ("sparse_mapping", sparse_mapping)):
        if type(value) is not bool:
            raise ValueError(f"{name} must be a boolean.")
    if type(chunksize) is not int or chunksize <= 0:
        raise ValueError("chunksize must be a positive integer.")
    options = _options(pixel_threshold=pixel_threshold, lowest_healpix_order=lowest_healpix_order, margin_threshold_arcsec=margin_threshold_arcsec, compression=compression, compression_level=compression_level, chunksize=chunksize, n_workers=n_workers, debug=debug)
    if highest_healpix_order is not None:
        if type(highest_healpix_order) is not int or not lowest_healpix_order <= highest_healpix_order <= 29:
            raise ValueError("highest_healpix_order must be between lowest_healpix_order and 29.")
        options["highest_healpix_order"] = highest_healpix_order
    if sparse_mapping:
        options["sparse_mapping"] = True
    source = _local_path(parquet_dir, "parquet_dir")
    if not source.is_dir():
        raise FileNotFoundError(f"Parquet input directory does not exist: {source}")
    paths = _parquet_files(source)
    schema, rows, inventory = _input_inventory(paths)
    return _ingest(ParquetPyarrowReader(chunksize=chunksize), [str(path) for path in paths], schema, rows, output_path, catalog_name, options, n_workers, debug, client, inventory=inventory, resume=resume, ingest_scratch_parent=ingest_scratch_parent, retain_checkpoints=retain_checkpoints, source=source)
