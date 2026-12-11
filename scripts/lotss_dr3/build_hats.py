"""Stage 2: Convert Stage 1 LoTSS-DR3 Parquet shards into a HATS collection + 10\" margin cache."""

from __future__ import annotations

import argparse
from pathlib import Path

from dask.distributed import Client
from hats_import.catalog.file_readers import ParquetPyarrowReader
from hats_import.collection.arguments import CollectionArguments
from hats_import.pipeline import pipeline_with_client

from lotss_dr3 import HIGHRES_SIZE, LOWRES_SIZE


def build_hats_collection(
    input_dir: Path,
    output_dir: Path,
    collection_name: str = "mmu_lotss_dr3",
    catalog_name: str = "lotss_dr3",
    pixel_threshold: int = 1500,
    lowest_order: int = 4,
    highest_order: int = 8,
    margin_threshold: float = 10.0,
    row_group_size: int = 128,
    tmp_dir: Path | None = None,
    scheduler_address: str | None = None,
    n_workers: int = 4,
    resume: bool = False,
) -> Path:
    """Build primary HATS catalog + default margin catalog + collection.properties."""
    input_files = sorted(str(p) for p in input_dir.glob("HP-*.parquet"))
    if not input_files:
        raise FileNotFoundError(f"No HP-*.parquet files found in {input_dir}")

    output_dir.mkdir(parents=True, exist_ok=True)
    if tmp_dir is not None:
        tmp_dir.mkdir(parents=True, exist_ok=True)
    # hats>=0.12 automatically applies BYTE_STREAM_SPLIT on float leaves and DELTA_BINARY_PACKED on _healpix_29.
    write_table_kwargs = {
        "compression": "ZSTD",
        "compression_level": 6,
        "use_compliant_nested_type": True,
    }

    args = (
        CollectionArguments(
            output_path=output_dir,
            output_artifact_name=collection_name,
            tmp_dir=tmp_dir,
            resume=resume,
            simple_progress_bar=True,
            # hats 0.12 summary stats crash on 3-deep nested list image columns; HF_README.md + docs/fields.md replace them.
            create_summary_html=False,
            create_summary_md=False,
        )
        .catalog(
            output_artifact_name=catalog_name,
            input_file_list=input_files,
            file_reader=ParquetPyarrowReader(chunksize=2_048),
            ra_column="ra",
            dec_column="dec",
            pixel_threshold=pixel_threshold,
            lowest_healpix_order=lowest_order,
            highest_healpix_order=highest_order,
            write_table_kwargs=write_table_kwargs,
            row_group_kwargs={"num_rows": row_group_size},
            addl_hats_properties={
                "lotss_release": "DR3",
                "mask_convention": "True=usable",
                "highres_shape": f"1x{HIGHRES_SIZE}x{HIGHRES_SIZE}",
                "lowres_shape": f"1x{LOWRES_SIZE}x{LOWRES_SIZE}",
            },
        )
        .add_margin(
            output_artifact_name=f"{catalog_name}_{int(margin_threshold)}arcs",
            margin_threshold=margin_threshold,
            is_default=True,
        )
    )

    if scheduler_address:
        client = Client(scheduler_address)
    else:
        client_kwargs = {"n_workers": n_workers, "threads_per_worker": 1, "dashboard_address": None}
        if tmp_dir is not None:
            client_kwargs["local_directory"] = str(tmp_dir)
        client = Client(**client_kwargs)

    try:
        pipeline_with_client(args, client)
    finally:
        client.close()

    return output_dir / collection_name


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, required=True, help="Stage 1 HP-*.parquet directory")
    parser.add_argument("--output-dir", type=Path, required=True, help="Parent directory for HATS output")
    parser.add_argument("--collection-name", default="mmu_lotss_dr3")
    parser.add_argument("--catalog-name", default="lotss_dr3")
    parser.add_argument("--pixel-threshold", type=int, default=1500, help="~37-50 MiB/partition at ~52 KiB/row (~18.8k partitions)")
    parser.add_argument("--lowest-order", type=int, default=4)
    parser.add_argument("--highest-order", type=int, default=8)
    parser.add_argument("--margin-threshold", type=float, default=10.0)
    parser.add_argument("--row-group-size", type=int, default=128)
    parser.add_argument("--tmp-dir", type=Path, default=None)
    parser.add_argument("--scheduler-address", default=None, help="Existing Dask scheduler URL on HPC")
    parser.add_argument("--n-workers", type=int, default=4)
    parser.add_argument("--resume", action="store_true", help="Resume an interrupted hats-import run")
    args = parser.parse_args()

    out = build_hats_collection(
        input_dir=args.input_dir,
        output_dir=args.output_dir,
        collection_name=args.collection_name,
        catalog_name=args.catalog_name,
        pixel_threshold=args.pixel_threshold,
        lowest_order=args.lowest_order,
        highest_order=args.highest_order,
        margin_threshold=args.margin_threshold,
        row_group_size=args.row_group_size,
        tmp_dir=args.tmp_dir,
        scheduler_address=args.scheduler_address,
        n_workers=args.n_workers,
        resume=args.resume,
    )
    print(f"Built HATS collection at {out}")


if __name__ == "__main__":
    main()
