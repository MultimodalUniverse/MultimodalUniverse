"""Checks for prepared-input ingestion, explicit resume, and managed workspace safety."""

from contextlib import contextmanager
import inspect
import json
import os
from pathlib import Path
from unittest.mock import Mock

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from filelock import Timeout

from mmu import hats_import as h


@pytest.fixture
def fake_pipeline(monkeypatch):
    pipeline = Mock()
    monkeypatch.setattr(h, "_run_pipeline", pipeline)
    monkeypatch.setattr(h, "_validate_output", Mock())
    return pipeline


def workspace(output, name="sample"):
    return output / "_hats_ingest_scratch" / f"hats_import_{name}"


def contents(root):
    """Snapshot bounded synthetic trees to prove refused operations preserve data."""
    pending = [(root, 0)]
    result = {}
    while pending:
        directory, depth = pending.pop()
        assert depth <= 7
        for path in directory.iterdir():
            if path.is_dir() and not path.is_symlink():
                pending.append((path, depth + 1))
            else:
                result[str(path.relative_to(root))] = path.read_bytes() if not path.is_symlink() else str(path.readlink())
    return result


def test_public_defaults_and_projection(table):
    for function in (h.write_hats, h.write_hats_from_parquet_dir):
        defaults = inspect.signature(function).parameters
        assert defaults["n_workers"].default == 32
        assert defaults["pixel_threshold"].default == 100_000
        assert defaults["lowest_healpix_order"].default == 4
        assert defaults["margin_threshold_arcsec"].default == 10.0
        assert defaults["debug"].default is False
        assert defaults["compression"].default == "zstd"
        assert defaults["compression_level"].default == 15
    defaults = inspect.signature(h.write_hats_from_parquet_dir).parameters
    assert defaults["chunksize"].default == 500_000
    assert defaults["resume"].default is False
    assert defaults["retain_checkpoints"].default is False
    assert "resume" not in inspect.signature(h.write_hats).parameters
    projected = next(h.ArrowTableReader([table]).read("0", ["ra"]))
    assert projected.equals(table.select(["ra"]), check_metadata=True)


def test_array_helpers():
    for dtype in ("<f8", ">f8"):
        array = np.array([[1, 2], [3, 4]], dtype=dtype)
        result = h.to_native_endian(array)
        assert result.dtype.isnative
        np.testing.assert_array_equal(result, array)
        assert h.np_to_pyarrow_list(array).to_pylist() == [[1.0, 2.0], [3.0, 4.0]]
    assert h.np_to_pyarrow_list(np.empty((2, 0))).to_pylist() == [[], []]
    assert h.np_to_pyarrow_list(np.array([1, 2])).to_pylist() == [1, 2]
    with pytest.raises(ValueError, match="1D or 2D"):
        h.np_to_pyarrow_list(np.zeros((1, 2, 3)))
    huge_view = np.broadcast_to(np.float32(1), (1, 2**31))
    with pytest.raises(ValueError, match="int32"):
        h.np_to_pyarrow_list(huge_view)


def test_fresh_streaming_retains_input_and_cleans_workspace(inputs, tmp_path, fake_pipeline):
    before = contents(inputs)
    output = tmp_path / "output"
    result = h.write_hats_from_parquet_dir(inputs, output, "sample")
    assert result == str(output / "sample" / "sample")
    assert not workspace(output).exists()
    assert contents(inputs) == before
    args = fake_pipeline.call_args.args[0]
    assert isinstance(args.catalog_args.file_reader, h.ParquetPyarrowReader)
    assert args.catalog_args.file_reader.chunksize == 500_000
    assert args.delete_intermediate_parquet_files is False
    assert args.delete_resume_log_files is False


def test_relative_output_return_path_is_preserved(inputs, tmp_path, fake_pipeline, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert h.write_hats_from_parquet_dir(inputs, "output", "sample") == os.path.join("output", "sample", "sample")


def test_owned_retained_workspace_cleanup(inputs, tmp_path, fake_pipeline):
    output = tmp_path / "output"
    h.write_hats_from_parquet_dir(inputs, output, "sample", retain_checkpoints=True)
    target = output / "sample"
    target.mkdir(exist_ok=True)
    sentinel = target / "keep"
    sentinel.write_text("catalog remains")
    sibling = workspace(output).parent / "other"
    sibling.mkdir()
    (sibling / "keep").touch()
    h.cleanup_hats_ingest_workspace(output, "sample")
    assert sentinel.read_text() == "catalog remains"
    assert sibling.exists()
    assert inputs.exists()
    assert not workspace(output).exists()


def test_explicit_resume_rechecks_completed_output_without_repeating_pipeline(inputs, tmp_path, fake_pipeline, monkeypatch):
    output = tmp_path / "output"
    h.write_hats_from_parquet_dir(inputs, output, "sample", retain_checkpoints=True)
    with pytest.raises(FileExistsError):
        h.write_hats_from_parquet_dir(inputs, output, "sample")
    h.write_hats_from_parquet_dir(inputs, output, "sample", resume=True, n_workers=2, debug=True)
    assert fake_pipeline.call_count == 1
    assert h._validate_output.call_count == 2


def test_parquet_kwargs_mutation_preserves_manifest_and_resume(inputs, tmp_path, fake_pipeline):
    def add_sorting_columns(arguments, *args):
        kwargs = arguments.catalog_args.write_table_kwargs
        assert kwargs == {"compression": "gzip", "compression_level": 3}
        kwargs["sorting_columns"] = [pq.SortingColumn(0)]

    fake_pipeline.side_effect = add_sorting_columns
    output = tmp_path / "output"
    h.write_hats_from_parquet_dir(inputs, output, "sample", compression="GZIP", compression_level=3, retain_checkpoints=True)
    manifest_path = workspace(output) / h._MANIFEST
    before = manifest_path.read_bytes()
    layout = json.loads(before)["layout"]
    assert layout == {"pixel_threshold": 100_000, "lowest_healpix_order": 4, "margin_threshold_arcsec": 10.0, "chunksize": 500_000, "compression": "gzip", "compression_level": 3}
    assert fake_pipeline.call_args.args[0].catalog_args.write_table_kwargs["sorting_columns"]
    h.write_hats_from_parquet_dir(inputs, output, "sample", compression="gZiP", compression_level=3, resume=True, retain_checkpoints=True, n_workers=2, debug=True)
    assert fake_pipeline.call_count == 1
    assert h._validate_output.call_count == 2
    assert manifest_path.read_bytes() == before
    h.cleanup_hats_ingest_workspace(output, "sample")
    assert not workspace(output).exists()


def test_resume_requires_existing_state(inputs, tmp_path, fake_pipeline):
    output = tmp_path / "output"
    with pytest.raises(ValueError, match="matching owned"):
        h.write_hats_from_parquet_dir(inputs, output, "sample", resume=True)
    fake_pipeline.assert_not_called()


@pytest.mark.parametrize("change", ["chunksize", "pixel_threshold", "lowest_healpix_order", "margin_threshold_arcsec", "compression", "compression_level", "input", "added", "schema", "versions"])
def test_resume_rejects_changed_identity_without_deleting_state(inputs, table, tmp_path, fake_pipeline, change):
    output = tmp_path / "output"
    h.write_hats_from_parquet_dir(inputs, output, "sample", retain_checkpoints=True)
    kwargs = {}
    if change in ("chunksize", "pixel_threshold"):
        kwargs[change] = 1
    elif change == "lowest_healpix_order":
        kwargs[change] = 3
    elif change == "margin_threshold_arcsec":
        kwargs[change] = 20.0
    elif change == "compression":
        kwargs.update(compression="snappy", compression_level=None)
    elif change == "compression_level":
        kwargs[change] = 3
    elif change == "input":
        path = inputs / "a.parquet"
        stat = path.stat()
        os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1000))
    elif change == "added":
        pq.write_table(table, inputs / "extra.parquet")
    elif change == "schema":
        for path in (inputs / "a.parquet", inputs / "nested" / "b.parquet"):
            pq.write_table(table.replace_schema_metadata({b"source": b"changed"}), path)
    else:
        path = workspace(output) / h._MANIFEST
        manifest = json.loads(path.read_text())
        manifest["versions"]["hats-import"] = "different"
        path.write_text(json.dumps(manifest))
    before = contents(workspace(output))
    with pytest.raises(ValueError, match="Incompatible"):
        h.write_hats_from_parquet_dir(inputs, output, "sample", resume=True, **kwargs)
    assert contents(workspace(output)) == before


@pytest.mark.parametrize("metadata", ["missing", "malformed", "foreign", "extra"])
def test_resume_rejects_bad_metadata(inputs, tmp_path, fake_pipeline, metadata):
    output = tmp_path / "output"
    h.write_hats_from_parquet_dir(inputs, output, "sample", retain_checkpoints=True)
    path = workspace(output) / h._MANIFEST
    if metadata == "missing":
        path.unlink()
    elif metadata == "malformed":
        path.write_text("{")
    elif metadata == "foreign":
        path = workspace(output) / h._MARKER
        path.write_text('{}')
    else:
        manifest = json.loads(path.read_text())
        manifest["unknown"] = None
        path.write_text(json.dumps(manifest))
    before = contents(workspace(output))
    with pytest.raises(ValueError):
        h.write_hats_from_parquet_dir(inputs, output, "sample", resume=True)
    assert contents(workspace(output)) == before


def test_foreign_output_is_preserved(inputs, tmp_path, fake_pipeline):
    output = tmp_path / "output"
    target = output / "sample"
    target.mkdir(parents=True)
    (target / "important").write_text("unchanged")
    for resume in (False, True):
        with pytest.raises((ValueError, FileExistsError)):
            h.write_hats_from_parquet_dir(inputs, output, "sample", resume=resume)
    assert (target / "important").read_text() == "unchanged"
    fake_pipeline.assert_not_called()


def test_siblings_and_empty_target_are_allowed(inputs, tmp_path, fake_pipeline):
    output = tmp_path / "output"
    (output / "other_catalog").mkdir(parents=True)
    (output / "sample").mkdir()
    h.write_hats_from_parquet_dir(inputs, output, "sample")
    assert (output / "other_catalog").is_dir()


@pytest.mark.parametrize("phase", ["ingestion", "validation"])
def test_failures_preserve_state_and_can_resume(inputs, tmp_path, fake_pipeline, monkeypatch, phase):
    output = tmp_path / "output"
    operation = fake_pipeline if phase == "ingestion" else h._validate_output
    operation.side_effect = RuntimeError("injected failure")
    with pytest.raises(RuntimeError, match="injected failure"):
        h.write_hats_from_parquet_dir(inputs, output, "sample")
    assert workspace(output).is_dir()
    assert inputs.is_dir()
    assert not (workspace(output) / h._COMPLETED).exists()
    with pytest.raises(ValueError, match="successfully validated|metadata"):
        h.cleanup_hats_ingest_workspace(output, "sample")
    operation.side_effect = None
    h.write_hats_from_parquet_dir(inputs, output, "sample", resume=True)
    assert not workspace(output).exists()


def test_inputs_changed_during_ingestion_are_rejected(inputs, tmp_path, fake_pipeline):
    def mutate(*args):
        (inputs / "a.parquet").write_bytes(b"changed")
    fake_pipeline.side_effect = mutate
    output = tmp_path / "output"
    with pytest.raises(ValueError, match="Input changed"):
        h.write_hats_from_parquet_dir(inputs, output, "sample")
    assert workspace(output).is_dir()


def test_preflight_does_not_read_payloads(inputs, tmp_path, fake_pipeline, monkeypatch):
    monkeypatch.setattr(pq, "read_table", Mock(side_effect=AssertionError("payload read")))
    h.write_hats_from_parquet_dir(inputs, tmp_path / "output", "sample")


def test_concurrent_ingestion_and_cleanup_are_rejected(inputs, tmp_path, fake_pipeline):
    output = tmp_path / "output"
    h.write_hats_from_parquet_dir(inputs, output, "sample", retain_checkpoints=True)
    _, _, _, lock = h._paths(output, "sample")
    with lock:
        with pytest.raises(Timeout):
            h.write_hats_from_parquet_dir(inputs, output, "sample", resume=True)
        with pytest.raises(Timeout):
            h.cleanup_hats_ingest_workspace(output, "sample")


def test_overridden_workspace_is_locked_across_output_roots(inputs, tmp_path, fake_pipeline):
    first = tmp_path / "first_output"
    first.mkdir()
    shared_parent = tmp_path / "shared_ingestion"
    _, _, _, lock = h._paths(first, "sample", shared_parent)
    with lock:
        with pytest.raises(Timeout):
            h.write_hats_from_parquet_dir(inputs, tmp_path / "second_output", "sample", ingest_scratch_parent=shared_parent)
    fake_pipeline.assert_not_called()


def test_cleanup_refuses_wrong_owner_and_symlink(inputs, tmp_path, fake_pipeline):
    output = tmp_path / "output"
    h.write_hats_from_parquet_dir(inputs, output, "sample", retain_checkpoints=True)
    marker = workspace(output) / h._MARKER
    original = marker.read_bytes()
    marker.write_text('{}')
    with pytest.raises(ValueError, match="unrelated"):
        h.cleanup_hats_ingest_workspace(output, "sample")
    marker.write_bytes(original)
    link = workspace(output) / "foreign"
    link.symlink_to(inputs, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        h.cleanup_hats_ingest_workspace(output, "sample")
    assert inputs.exists()


def test_path_guards(inputs, tmp_path, fake_pipeline):
    for name in ("..", "a/b", "/", ""):
        with pytest.raises(ValueError):
            h.write_hats_from_parquet_dir(inputs, tmp_path / "output", name)
    with pytest.raises(ValueError, match="overlap"):
        h.write_hats_from_parquet_dir(inputs, inputs, "sample")
    link = tmp_path / "linked_inputs"
    link.symlink_to(inputs, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        h.write_hats_from_parquet_dir(link, tmp_path / "output", "sample")
    with pytest.raises(ValueError, match="dedicated"):
        h.write_hats_from_parquet_dir(inputs, tmp_path / "output", "sample", ingest_scratch_parent="/tmp")
    output = tmp_path / "output"
    output.mkdir()
    foreign = tmp_path / "foreign"
    foreign.write_text("preserve")
    (output / ".sample.hats.lock").symlink_to(foreign)
    with pytest.raises(ValueError, match="symlink"):
        h.write_hats_from_parquet_dir(inputs, output, "sample")
    assert foreign.read_text() == "preserve"


def test_custom_workspace_and_completion_guard(inputs, tmp_path, fake_pipeline):
    output = tmp_path / "output"
    parent = tmp_path / "custom_scratch"
    h.write_hats_from_parquet_dir(inputs, output, "sample", ingest_scratch_parent=parent, retain_checkpoints=True)
    state = parent / "hats_import_sample"
    assert state.is_dir()
    completed = state / h._COMPLETED
    original = completed.read_bytes()
    completed.write_text('{}')
    with pytest.raises(ValueError, match="successfully validated"):
        h.cleanup_hats_ingest_workspace(output, "sample", ingest_scratch_parent=parent)
    assert state.exists()
    completed.write_bytes(original)
    h.cleanup_hats_ingest_workspace(output, "sample", ingest_scratch_parent=parent)
    assert not state.exists()


def test_field_validation_preserves_nested_metadata_and_names():
    expected = pa.field("product", pa.list_(pa.field("item", pa.struct([pa.field("value", pa.float32(), metadata={b"unit": b"test"})]), metadata={b"description": b"element"})))
    normalized = pa.field("product", pa.list_(expected.type.value_field.with_name("element")))
    assert h._field_matches(expected, normalized)
    changed = pa.field("product", pa.list_(pa.field("element", pa.struct([pa.field("value", pa.float32())]), metadata={b"description": b"element"})))
    assert not h._field_matches(expected, changed)
    assert not h._field_matches(expected, normalized.with_name("other_product"))
    assert not h._field_matches(expected, normalized.with_nullable(False))


def test_extension_types_are_rejected_before_ingestion(tmp_path, fake_pipeline):
    schema = pa.schema([pa.field("ra", pa.float64()), pa.field("dec", pa.float64()), pa.field("nested", pa.struct([pa.field("tensor", pa.fixed_shape_tensor(pa.float32(), [2]))]))])
    table = pa.Table.from_batches([], schema=schema)
    with pytest.raises(ValueError, match="extension"):
        h.write_hats([table], tmp_path / "output", "sample")
    fake_pipeline.assert_not_called()


def test_map_and_dictionary_child_metadata_are_checked():
    value = pa.field("value", pa.float32(), metadata={b"unit": b"test"})
    original = pa.field("mapping", pa.map_(pa.string(), value))
    changed = pa.field("mapping", pa.map_(pa.string(), pa.float32()))
    assert h._field_matches(original, original)
    assert not h._field_matches(original, changed)
    original = pa.field("encoded", pa.dictionary(pa.int32(), pa.struct([value])))
    changed = pa.field("encoded", pa.dictionary(pa.int32(), pa.struct([value.with_metadata(None)])))
    assert not h._field_matches(original, changed)


@pytest.mark.parametrize("primary,margins,indexes", [("../foreign", [], {}), ("sample", ["../foreign"], {}), ("sample", [], {"key": "../foreign"})])
def test_collection_references_are_checked_before_library_validation(tmp_path, table, monkeypatch, primary, margins, indexes):
    properties = Mock(hats_primary_table_url=primary, all_margins=margins, all_indexes=indexes)
    monkeypatch.setattr(h.CollectionProperties, "read_from_dir", Mock(return_value=properties))
    validator = Mock(side_effect=AssertionError("untrusted member was dereferenced"))
    monkeypatch.setattr(h, "is_valid_collection", validator)
    with pytest.raises(ValueError):
        h._validate_output(tmp_path / "sample", table.schema, table.num_rows)
    validator.assert_not_called()


def test_discovery_depth_symlinks_and_deadline(tmp_path, monkeypatch):
    root = tmp_path / "inputs"
    directory = root
    for _ in range(9):
        directory.mkdir()
        directory = directory / "child"
    with pytest.raises(ValueError, match="seven"):
        h._parquet_files(root)
    other = tmp_path / "links"
    other.mkdir()
    (other / "linked").symlink_to(root, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        h._parquet_files(other)
    clock = iter([0, 121])
    monkeypatch.setattr(h.time, "monotonic", lambda: next(clock))
    with pytest.raises(TimeoutError, match="120"):
        h._parquet_files(other)


def test_missing_empty_and_mismatched_inputs(tmp_path, table, fake_pipeline):
    root = tmp_path / "inputs"
    with pytest.raises(FileNotFoundError):
        h.write_hats_from_parquet_dir(root, tmp_path / "output", "sample")
    root.mkdir()
    with pytest.raises(ValueError, match="at least one"):
        h.write_hats_from_parquet_dir(root, tmp_path / "output", "sample")
    pq.write_table(table.slice(0, 0), root / "a.parquet")
    with pytest.raises(ValueError, match="at least one"):
        h.write_hats_from_parquet_dir(root, tmp_path / "output", "sample")
    pq.write_table(table, root / "a.parquet")
    pq.write_table(table.drop(["reading"]), root / "b.parquet")
    with pytest.raises(ValueError, match="schema differs"):
        h.write_hats_from_parquet_dir(root, tmp_path / "output", "sample")


@pytest.mark.parametrize("kwargs", [{"resume": "yes"}, {"retain_checkpoints": 1}, {"chunksize": 0}, {"chunksize": None}, {"n_workers": True}, {"n_workers": None}, {"pixel_threshold": -1}, {"pixel_threshold": None}, {"lowest_healpix_order": 11}, {"margin_threshold_arcsec": float("nan")}, {"debug": 1}])
def test_invalid_options(inputs, tmp_path, fake_pipeline, kwargs):
    with pytest.raises(ValueError):
        h.write_hats_from_parquet_dir(inputs, tmp_path / "output", "sample", **kwargs)
    fake_pipeline.assert_not_called()


@pytest.mark.parametrize("options", [{"compression": "unknown"}, {"compression": None}, {"compression_level": True}, {"compression_level": 1.5}, {"compression_level": 1000000}, {"compression": "none", "compression_level": 1}, {"compression": "snappy", "compression_level": 1}])
def test_invalid_compression_is_rejected_before_ingestion(options, table, inputs, tmp_path, fake_pipeline):
    for writer, first in [(h.write_hats, [table]), (h.write_hats_from_parquet_dir, inputs)]:
        with pytest.raises(ValueError):
            writer(first, tmp_path / "output", "sample", **options)
    fake_pipeline.assert_not_called()
    assert not (tmp_path / "output").exists()


def test_compression_reaches_primary_margin_and_manifest(inputs, tmp_path, fake_pipeline):
    output = tmp_path / "output"
    h.write_hats_from_parquet_dir(inputs, output, "sample", compression="GZIP", compression_level=3, retain_checkpoints=True)
    args = fake_pipeline.call_args.args[0]
    assert args.catalog_args.write_table_kwargs == {"compression": "gzip", "compression_level": 3}
    manifest = json.loads((workspace(output) / h._MANIFEST).read_text())
    assert manifest["layout"]["compression"] == "gzip"
    assert manifest["layout"]["compression_level"] == 3
    assert manifest["format_version"] == 1


def test_unavailable_codec_is_rejected(monkeypatch):
    codec = Mock(is_available=Mock(return_value=False))
    monkeypatch.setattr(h.pa, "Codec", codec)
    with pytest.raises(ValueError, match="unavailable"):
        h.validate_parquet_compression("zstd", 15)


def test_in_memory_fresh_only_and_schema_checks(table, tmp_path, fake_pipeline):
    h.write_hats([table], tmp_path / "output", "sample")
    for tables in ([], [table.slice(0, 0)], [table, table.drop(["reading"])]):
        with pytest.raises(ValueError):
            h.write_hats(tables, tmp_path / "other", "sample")
    with pytest.raises(ValueError, match="float64"):
        h.write_hats([pa.table({"ra": [1], "dec": [2]})], tmp_path / "other", "sample")


def test_external_client_remains_open():
    client = Mock()
    with h._client_ctx(client, 32, False) as active:
        assert active is client
    client.close.assert_not_called()


@pytest.mark.parametrize("pipeline_fails", [False, True])
def test_shutdown_error_preserves_original_pipeline_error(monkeypatch, pipeline_fails, caplog):
    @contextmanager
    def broken_shutdown(*args):
        try:
            yield object()
        finally:
            raise RuntimeError("shutdown failed")
    monkeypatch.setattr(h, "_client_ctx", broken_shutdown)
    monkeypatch.setattr(h, "pipeline_with_client", Mock(side_effect=ValueError("ingestion failed") if pipeline_fails else None))
    if pipeline_fails:
        with pytest.raises(ValueError, match="ingestion failed"):
            h._run_pipeline(object(), None, 1, True)
    else:
        h._run_pipeline(object(), None, 1, True)
        assert "checking output" in caplog.text


def assert_catalog_codec(output, expected):
    properties = h.CollectionProperties.read_from_dir(output / "sample")
    for member in [properties.hats_primary_table_url, *properties.all_margins]:
        paths = list(h.read_hats(output / "sample" / member).get_pixel_paths())
        assert paths
        for path in paths:
            footer = pq.read_metadata(str(path))
            for group in range(footer.num_row_groups):
                for column in range(footer.row_group(group).num_columns):
                    assert footer.row_group(group).column(column).compression == expected


def read_primary(output, name="sample"):
    catalog = h.read_hats(output / name / name)
    return pa.concat_tables([pq.ParquetFile(str(path)).read() for path in catalog.get_pixel_paths()]).sort_by("sequence")


def test_real_streaming_roundtrip_and_retained_resume(inputs, table, tmp_path, monkeypatch):
    output = tmp_path / "output"
    result = h.write_hats_from_parquet_dir(inputs, output, "sample", chunksize=7, debug=True, retain_checkpoints=True)
    assert result == str(output / "sample" / "sample")
    actual = read_primary(output).select(table.column_names)
    assert actual.to_pylist() == table.to_pylist()
    assert actual.schema.equals(pq.read_schema(inputs / "a.parquet"), check_metadata=False)
    for field in pq.read_schema(inputs / "a.parquet"):
        assert field.equals(actual.schema.field(field.name), check_metadata=True)
    margins = h.CollectionProperties.read_from_dir(output / "sample").all_margins
    assert margins
    expected = {row["sequence"]: row for row in table.to_pylist()}
    margin_rows = []
    for member in margins:
        for path in h.read_hats(output / "sample" / member).get_pixel_paths():
            margin_rows.extend(pq.ParquetFile(str(path)).read().select(table.column_names).to_pylist())
    assert margin_rows
    assert all(row == expected[row["sequence"]] for row in margin_rows)
    monkeypatch.setattr(h, "_run_pipeline", Mock(side_effect=AssertionError("completed ingestion repeated")))
    path = Path(str(next(iter(h.read_hats(output / "sample" / "sample").get_pixel_paths()))))
    original = path.read_bytes()
    corrupted = pq.ParquetFile(path).read()
    position = corrupted.schema.get_field_index("reading")
    schema = corrupted.schema.set(position, corrupted.schema.field(position).with_metadata({b"unit": b"incorrect"}))
    pq.write_table(corrupted.cast(schema), path)
    with pytest.raises(ValueError, match="field type or metadata"):
        h.write_hats_from_parquet_dir(inputs, output, "sample", chunksize=7, resume=True)
    assert workspace(output).exists()
    path.write_bytes(original)
    h.write_hats_from_parquet_dir(inputs, output, "sample", chunksize=7, debug=False, n_workers=2, resume=True)
    assert not workspace(output).exists()


def test_real_in_memory_roundtrip(table, tmp_path):
    output = tmp_path / "output"
    h.write_hats([table], output, "sample", debug=True, compression="none", compression_level=None)
    actual = read_primary(output).select(table.column_names)
    assert actual.to_pylist() == table.to_pylist()
    assert actual.schema.equals(table.schema, check_metadata=False)
    assert actual.schema.field("sequence").metadata == table.schema.field("sequence").metadata
    assert actual.schema.field("payload").type.field("samples").metadata == table.schema.field("payload").type.field("samples").metadata
    assert not workspace(output).exists()
    assert_catalog_codec(output, "UNCOMPRESSED")


def test_real_streaming_compression(inputs, tmp_path):
    output = tmp_path / "output"
    h.write_hats_from_parquet_dir(inputs, output, "sample", compression="snappy", compression_level=None, debug=True)
    assert_catalog_codec(output, "SNAPPY")


def test_real_interrupted_ingestion_resumes(inputs, table, tmp_path, monkeypatch):
    output = tmp_path / "output"
    original = h.pipeline_with_client

    def fail_after_native_tasks(arguments, client):
        original(arguments, client)
        raise RuntimeError("interruption before wrapper validation")

    monkeypatch.setattr(h, "pipeline_with_client", fail_after_native_tasks)
    with pytest.raises(RuntimeError, match="interruption"):
        h.write_hats_from_parquet_dir(inputs, output, "sample", debug=True)
    assert workspace(output).exists()
    assert not (workspace(output) / h._COMPLETED).exists()
    monkeypatch.setattr(h, "pipeline_with_client", original)
    h.write_hats_from_parquet_dir(inputs, output, "sample", debug=True, resume=True)
    actual = read_primary(output).select(table.column_names)
    assert actual.to_pylist() == table.to_pylist()
    assert actual.schema.equals(pq.read_schema(inputs / "a.parquet"), check_metadata=False)
