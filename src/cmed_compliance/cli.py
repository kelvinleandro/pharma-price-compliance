"""Command-line interface for CMED fetching, deterministic simulation, and GCS upload."""

import argparse
import shutil
from collections.abc import Sequence
from pathlib import Path

from cmed_compliance.config import get_settings
from cmed_compliance.ingestion.cmed_cleaner import clean_cmed_csv
from cmed_compliance.ingestion.cmed_fetcher import fetch_cmed_csv
from cmed_compliance.ingestion.cmed_simulator import DEFAULT_MONTHS, simulate_cmed_competences
from cmed_compliance.ingestion.gcs_uploader import (
    bronze_cmed_blob_path,
    bronze_sales_blob_path,
    landing_cmed_blob_path,
    upload_staged_directory_to_gcs,
)
from cmed_compliance.ingestion.sales_simulator import DEFAULT_SALES_PER_DAY, simulate_daily_sales


def build_parser() -> argparse.ArgumentParser:
    """Create the argument parser for `python -m cmed_compliance.cli`."""
    parser = argparse.ArgumentParser(
        prog="cmed-compliance",
        description="CMED price compliance ingestion, simulation, and GCS upload CLI.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    fetch_parser = subparsers.add_parser(
        "fetch-cmed",
        help="Download the official ANVISA TA_PRECO_MEDICAMENTO.csv file.",
    )
    fetch_parser.add_argument(
        "--output",
        type=Path,
        default=Path("data/raw/TA_PRECO_MEDICAMENTO.csv"),
        help="Destination path for the downloaded CSV.",
    )
    fetch_parser.add_argument("--url", type=str, default=None, help="Override ANVISA CSV URL.")
    fetch_parser.add_argument(
        "--fallback",
        type=Path,
        default=None,
        help="Optional local CSV fallback path if HTTP download fails.",
    )
    fetch_parser.add_argument(
        "--offline",
        action="store_true",
        help="Skip HTTP download and use --fallback directly.",
    )

    gen_parser = subparsers.add_parser(
        "generate-all",
        help="Clean ANVISA CSV and generate deterministic CMED + POS sales datasets locally.",
    )
    gen_parser.add_argument(
        "--source-csv",
        type=Path,
        default=Path("data/raw/TA_PRECO_MEDICAMENTO.csv"),
        help="Path to the official ANVISA CSV.",
    )
    gen_parser.add_argument(
        "--months",
        nargs="+",
        default=list(DEFAULT_MONTHS),
        help="Ascending list of reference months (YYYY-MM).",
    )
    gen_parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Deterministic random seed (defaults to SIMULATION_SEED).",
    )
    gen_parser.add_argument(
        "--sales-per-day",
        type=int,
        default=DEFAULT_SALES_PER_DAY,
        help="Number of simulated POS sales per day.",
    )
    gen_parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/staged"),
        help="Local staging directory mirroring GCS landing/ and bronze/ paths.",
    )

    upload_parser = subparsers.add_parser(
        "upload-gcs",
        help="Upload staged landing CSV and bronze Parquet partitions to GCS.",
    )
    upload_parser.add_argument(
        "--bucket",
        type=str,
        default=None,
        help="Target GCS bucket name (defaults to GCP_GCS_BUCKET).",
    )
    upload_parser.add_argument(
        "--input-dir",
        type=Path,
        default=Path("data/staged"),
        help="Local staging directory containing landing/ and bronze/ folders.",
    )

    return parser


def _run_fetch(args: argparse.Namespace) -> int:
    settings = get_settings()
    url = args.url or settings.cmed_anvisa_url
    output = fetch_cmed_csv(
        output_path=args.output,
        url=url,
        fallback_path=args.fallback,
        offline=args.offline,
    )
    print(f"Downloaded CMED CSV to {output} ({output.stat().st_size:,} bytes)")
    return 0


def _run_generate_all(args: argparse.Namespace) -> int:
    settings = get_settings()
    seed = settings.simulation_seed if args.seed is None else args.seed
    months: list[str] = list(args.months)
    output_dir: Path = args.output_dir

    # Stage immutable raw CSV in landing zone for M1
    landing_target = output_dir / landing_cmed_blob_path(months[0], filename=args.source_csv.name)
    landing_target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(args.source_csv, landing_target)

    # Clean M1 and simulate monthly CMED competences
    base_df = clean_cmed_csv(args.source_csv, reference_month=months[0])
    cmed_result = simulate_cmed_competences(base_df, months=months, seed=seed)

    for month, df in cmed_result.competences.items():
        parquet_path = output_dir / bronze_cmed_blob_path(month)
        parquet_path.parent.mkdir(parents=True, exist_ok=True)
        df.write_parquet(parquet_path)

    # Simulate daily POS sales across all months
    sales_result = simulate_daily_sales(
        cmed_result,
        sales_per_day=args.sales_per_day,
        seed=seed,
    )
    for sale_date, day_df in sales_result.daily_sales.items():
        parquet_path = output_dir / bronze_sales_blob_path(sale_date)
        parquet_path.parent.mkdir(parents=True, exist_ok=True)
        day_df.write_parquet(parquet_path)

    total_sales = sum(df.height for df in sales_result.daily_sales.values())
    print(
        f"Generated {len(cmed_result.competences)} CMED competences and "
        f"{len(sales_result.daily_sales)} daily sales partitions ({total_sales:,} rows) "
        f"in {output_dir} | expected above_pmc={len(sales_result.expected_above_pmc_sale_ids)}, "
        f"discontinued={len(sales_result.expected_discontinued_sale_ids)}"
    )
    return 0


def _run_upload_gcs(args: argparse.Namespace) -> int:
    settings = get_settings()
    bucket = args.bucket or settings.gcp_gcs_bucket
    if not bucket:
        raise ValueError("GCS bucket must be provided via --bucket or GCP_GCS_BUCKET env var.")

    uris = upload_staged_directory_to_gcs(
        base_dir=args.input_dir,
        bucket_name=bucket,
        project_id=settings.gcp_project_id or None,
    )
    print(f"Uploaded {len(uris)} objects to gs://{bucket}/")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint."""
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "fetch-cmed":
        return _run_fetch(args)
    if args.command == "generate-all":
        return _run_generate_all(args)
    if args.command == "upload-gcs":
        return _run_upload_gcs(args)

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
