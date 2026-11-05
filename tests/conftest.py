"""Small synthetic Arrow inputs shared by ingestion, evaluator, and inspection checks."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mmu.hats_import import write_hats


@pytest.fixture
def table():
    schema = pa.schema([
        pa.field("ra", pa.float64()),
        pa.field("dec", pa.float64()),
        pa.field("sequence", pa.int64(), metadata={b"description": b"A test ordinal, not an object identifier."}),
        pa.field("reading", pa.float32(), metadata={b"unit": b"arbitrary"}),
        pa.field("payload", pa.struct([pa.field("samples", pa.large_list(pa.large_list(pa.float32())), metadata={b"shape": b"variable"}), pa.field("valid", pa.list_(pa.bool_()))]), metadata={b"description": b"Dataset-neutral nested values."}),
    ], metadata={b"source": b"synthetic"})
    count = 24
    return pa.Table.from_pylist([
        {"ra": 45.0 + (index % 4 - 1.5) * 0.0005, "dec": (index % 3 - 1) * 0.0005, "sequence": index, "reading": None if index % 5 == 0 else float(index), "payload": None if index % 4 == 0 else {"samples": [[float(index), None], [], [1.0]], "valid": [True, False]}}
        for index in range(count)
    ], schema=schema)


@pytest.fixture
def inputs(tmp_path, table):
    source = tmp_path / "inputs"
    source.mkdir()
    pq.write_table(table.slice(0, 12), source / "a.parquet")
    (source / "nested").mkdir()
    pq.write_table(table.slice(12), source / "nested" / "b.parquet")
    return source


@pytest.fixture
def analysis_table():
    schema = pa.schema([
        pa.field("ra", pa.float64()),
        pa.field("dec", pa.float64()),
        pa.field("ordinal", pa.int64()),
        pa.field("measurement", pa.float64(), metadata={b"unit": b"arbitrary", b"description": b"Synthetic measurement"}),
        pa.field("uncertainty", pa.float64()),
        pa.field("eligible", pa.bool_()),
        pa.field("label", pa.string()),
        pa.field("properties", pa.struct([
            pa.field("score", pa.float64(), nullable=False, metadata={b"unit": b"score", b"custom": b"preserve me"}),
            pa.field("samples", pa.large_list(pa.float32()), metadata={b"_inner_shape": b"(3,)"}),
        ]), metadata={b"description": b"Generic nested fields"}),
    ], metadata={b"source": b"synthetic analysis"})
    values = [1., 4., None, 0., 9., 16., 25., 36.]
    labels = [None, "None", "<MISSING>", "alpha", None, "alpha", "", "None"]
    return pa.Table.from_pylist([
        {"ra": 45.0 + (i % 4 - 1.5) * 0.0005, "dec": (i % 3 - 1) * 0.0005, "ordinal": i,
         "measurement": values[i], "uncertainty": [1., 2., 1., 0., 3., 4., 5., 6.][i],
         "eligible": None if i == 2 else i % 2 == 0, "label": labels[i],
         "properties": None if i in (2, 7) else {"score": float(i), "samples": [float(i), 1., 2.]}}
        for i in range(8)
    ], schema=schema)


@pytest.fixture
def analysis_inputs(tmp_path, analysis_table):
    root = tmp_path / "scalar_inputs"
    root.mkdir()
    paths = (root / "first.parquet", root / "second.parquet")
    pq.write_table(analysis_table.slice(0, 4), paths[0], row_group_size=2)
    pq.write_table(analysis_table.slice(4), paths[1], row_group_size=2)
    return paths


@pytest.fixture(scope="module")
def inspection_catalog(tmp_path_factory):
    root = tmp_path_factory.mktemp("inspection_catalog")
    schema = pa.schema([
        pa.field("ra", pa.float64()), pa.field("dec", pa.float64()),
        pa.field("ordinal", pa.int64()),
        pa.field("measurement", pa.float64(), metadata={b"unit": b"arbitrary"}),
        pa.field("properties", pa.struct([
            pa.field("score", pa.float64(), metadata={b"description": b"Nested scalar"}),
            pa.field("samples", pa.large_list(pa.float32()), metadata={b"_inner_shape": b"(2,)"}),
        ])),
    ])
    rows = [{"ra": 45.0 + (i % 4 - 1.5) * 0.0005, "dec": (i % 3 - 1) * 0.0005,
             "ordinal": i, "measurement": None if i % 4 == 0 else float(i),
             "properties": None if i % 3 == 0 else {"score": float(i), "samples": [float(i), 1.]}}
            for i in range(12)]
    write_hats([pa.Table.from_pylist(rows, schema=schema)], root, "probe", debug=True)
    return root / "probe"
