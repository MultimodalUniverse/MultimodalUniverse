"""Sparse row-count mapping for the hats-import 0.9 catalog runner."""

import os
import tempfile
from collections import Counter, deque
from pathlib import Path

import numpy as np
from hats.pixel_math.sparse_histogram import SparseHistogram
from hats_import.catalog import map_reduce
from hats_import.catalog.resume_plan import ResumePlan


def _map_sparse(
    input_file,
    pickled_reader_file,
    resume_path,
    mapping_key,
    highest_order,
    ra_column,
    dec_column,
    use_healpix_29=False,
    threshold_mode="row_count",
):
    """Write the native checkpoint using storage proportional to occupied pixels."""
    if threshold_mode != "row_count" or use_healpix_29:
        raise ValueError(
            "Sparse mapping requires row-count thresholds and RA/Dec inputs."
        )

    counts = Counter()
    rows = 0
    for _, data, pixels in map_reduce._iterate_input_file(
        input_file,
        pickled_reader_file,
        highest_order,
        ra_column,
        dec_column,
        read_columns=[ra_column, dec_column],
    ):
        indexes, frequencies = np.unique(pixels, return_counts=True)
        counts.update(dict(zip(indexes, frequencies)))
        rows += len(data)

    indexes = np.array(sorted(counts), dtype=np.int64)
    frequencies = np.array([counts[index] for index in indexes], dtype=np.int64)
    if int(frequencies.sum()) != rows:
        raise ValueError(f"Sparse mapper changed the row count for {input_file}.")

    target = Path(str(ResumePlan.partial_histogram_file(resume_path, mapping_key)))
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=target.parent, suffix=".npz.part", delete=False
        ) as out:
            temporary = Path(out.name)
            np.savez(out, indexes=indexes, counts=frequencies, order=highest_order)
        saved = SparseHistogram.from_file(str(temporary))
        if (
            int(saved.order) != highest_order
            or not np.array_equal(saved.indexes, indexes)
            or not np.array_equal(saved.counts, frequencies)
        ):
            raise RuntimeError(f"Invalid mapping checkpoint for {input_file}: {target}")
        os.replace(temporary, target)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return str(target), highest_order, rows


class SparseMappingClient:
    """Apply backpressure to file-producing catalog mapping tasks only."""

    def __init__(self, client, max_in_flight=16):
        self.client = client
        self.pending = deque()
        self.max_in_flight = max_in_flight
        self.verified_storage = False

    def __getattr__(self, name):
        return getattr(self.client, name)

    def submit(self, func, *args, **kwargs):
        if func is not map_reduce.map_to_pixels:
            self.finish_mapping()
            return self.client.submit(func, *args, **kwargs)

        if len(self.pending) >= self.max_in_flight:
            self.pending.popleft().result()
        future = self.client.submit(_map_sparse, *args, **kwargs, pure=False)
        if self.verified_storage:
            self.pending.append(future)
        else:
            path, order, rows = future.result()
            saved = SparseHistogram.from_file(path)
            if int(saved.order) != order or int(saved.counts.sum()) != rows:
                raise RuntimeError(
                    f"Mapping checkpoint differs between worker and client: {path}"
                )
            self.verified_storage = True
        return future

    def finish_mapping(self):
        while self.pending:
            self.pending.popleft().result()

    def cancel_mapping(self):
        if self.pending:
            self.client.cancel(list(self.pending))
            self.pending.clear()
