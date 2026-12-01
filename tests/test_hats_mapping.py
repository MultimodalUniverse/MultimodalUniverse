"""Compatibility checks for the optional sparse mapper."""

import cloudpickle
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from hats.pixel_math.sparse_histogram import SparseHistogram
from hats_import.catalog import map_reduce
from hats_import.catalog.resume_plan import ResumePlan

from mmu import hats_import
from mmu._hats_mapping import SparseMappingClient, _map_sparse


@pytest.mark.parametrize(
    "ras,decs",
    [
        (
            [0.0, 0.00001, 359.99999, 90.0, 90.0, 170.0],
            [0.0, 0.0, 0.0, -89.0, -89.0, 89.0],
        ),
        ([], []),
    ],
)
def test_sparse_checkpoint_matches_native(tmp_path, ras, decs):
    source = tmp_path / "input.parquet"
    pq.write_table(
        pa.table(
            {
                "ra": pa.array(ras, type=pa.float64()),
                "dec": pa.array(decs, type=pa.float64()),
            }
        ),
        source,
    )
    reader = tmp_path / "reader.pkl"
    reader.write_bytes(cloudpickle.dumps(hats_import.ParquetPyarrowReader(chunksize=2)))
    args = (str(source), str(reader), str(tmp_path))
    map_reduce.map_to_pixels(*args, "map_0", 3, "ra", "dec")
    native = SparseHistogram.from_file(
        str(ResumePlan.partial_histogram_file(tmp_path, "map_0"))
    )
    path, order, count = _map_sparse(*args, "map_1", 3, "ra", "dec")
    sparse = SparseHistogram.from_file(path)
    assert order == native.order == sparse.order == 3
    assert count == len(ras)
    np.testing.assert_array_equal(native.indexes, sparse.indexes)
    np.testing.assert_array_equal(native.counts, sparse.counts)


def test_mapping_backpressure_and_file_side_effects(tmp_path):
    active = []
    peaks = []

    class Future:
        def result(self):
            active.remove(self)
            return str(tmp_path / "checkpoint.npz"), 3, 0

    class Client:
        def submit(self, func, *args, **kwargs):
            assert func is _map_sparse
            assert kwargs["pure"] is False
            future = Future()
            active.append(future)
            peaks.append(len(active))
            return future

    np.savez(tmp_path / "checkpoint.npz", indexes=[], counts=[], order=3)
    client = SparseMappingClient(Client(), max_in_flight=4)
    for _ in range(10):
        client.submit(map_reduce.map_to_pixels)
    assert max(peaks) == 4
    client.finish_mapping()
    assert not active
