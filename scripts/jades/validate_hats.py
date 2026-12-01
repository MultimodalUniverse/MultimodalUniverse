"""Verify JADES HATS schemas and match the primary catalog to extraction IDs and coordinates."""

import argparse
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
from hats import read_hats
from hats.catalog.dataset.collection_properties import CollectionProperties
from hats.io.validation import is_valid_collection

from scripts.jades.config import CATALOG_NAME
from scripts.jades.hats_healpix_preflight import (
    COLUMNS,
    load_coordinates,
    read_coordinates,
)


def validate_collection(
    collection: Path,
    scratch: Path,
    cache: Path,
    workers: int = 8,
    expected_rows: int | None = None,
) -> None:
    source = load_coordinates(scratch, cache, workers, expected_rows)
    schema = pq.read_schema(next(scratch.rglob("*.parquet")))
    if not is_valid_collection(collection, strict=True, fail_fast=True, verbose=False):
        raise ValueError(f"Invalid HATS collection: {collection}")
    properties = CollectionProperties.read_from_dir(collection)
    margins = properties.all_margins or []
    if properties.hats_primary_table_url != CATALOG_NAME or len(margins) != 1:
        raise ValueError("Expected the JADES primary catalog and one margin")

    coordinates = []
    for member in [CATALOG_NAME, *margins]:
        catalog = read_hats(collection / member)
        rows = 0
        for path in catalog.get_pixel_paths():
            path = Path(str(path))
            metadata = pq.read_metadata(path)
            output_schema = metadata.schema.to_arrow_schema()
            fields = [field for field in output_schema if field.name != "_healpix_29"]
            if len(fields) != len(schema) or any(
                field.name not in output_schema.names
                or not field.equals(output_schema.field(field.name))
                for field in schema
            ):
                raise ValueError(f"JADES schema differs from extraction at {path}")
            rows += metadata.num_rows
            if member == CATALOG_NAME:
                coordinates.append(read_coordinates(path))
        if rows != catalog.catalog_info.total_rows:
            raise ValueError(f"Row count differs from HATS metadata for {member}")
        print(f"{member}: {rows:,} rows")

    if not coordinates:
        raise ValueError("No primary catalog partitions")
    actual = {
        name: np.concatenate([part[name] for part in coordinates]) for name in COLUMNS
    }
    expected_order = np.argsort(source["object_id"])
    actual_order = np.argsort(actual["object_id"])
    for name in COLUMNS:
        if not np.array_equal(source[name][expected_order], actual[name][actual_order]):
            raise ValueError(f"HATS primary {name} differs from extraction")
    print(
        f"Verified Arrow fields, exact source IDs and coordinates for {len(actual_order):,} rows"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--collection", type=Path, required=True)
    parser.add_argument("--scratch-dir", type=Path, required=True)
    parser.add_argument("--coordinate-cache", type=Path)
    parser.add_argument("--io-workers", type=int, default=8)
    parser.add_argument("--expected-rows", type=int)
    args = parser.parse_args()
    if args.io_workers < 1:
        parser.error("--io-workers must be positive")
    scratch = args.scratch_dir.resolve()
    cache = args.coordinate_cache or scratch.with_name(
        scratch.name + ".preflight-coordinates.npz"
    )
    validate_collection(
        args.collection, scratch, cache, args.io_workers, args.expected_rows
    )


if __name__ == "__main__":
    main()
