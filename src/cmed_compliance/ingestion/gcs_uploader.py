"""Partitioned GCS upload helpers for landing CSV and bronze Parquet zones."""

import io
from datetime import date
from pathlib import Path

import polars as pl
from google.cloud import storage

from cmed_compliance.ingestion.cmed_cleaner import parse_reference_month


def landing_cmed_blob_path(
    reference_month: str,
    filename: str = "TA_PRECO_MEDICAMENTO.csv",
) -> str:
    """Return the immutable landing GCS blob path for a CMED monthly CSV."""
    parse_reference_month(reference_month)
    return f"landing/cmed/reference_month={reference_month}/{filename}"


def bronze_cmed_blob_path(reference_month: str) -> str:
    """Return the partitioned bronze GCS blob path for a cleaned CMED Parquet."""
    parse_reference_month(reference_month)
    return f"bronze/cmed/reference_month={reference_month}/cmed.parquet"


def bronze_sales_blob_path(sale_date: date) -> str:
    """Return the partitioned bronze GCS blob path for a daily POS sales Parquet."""
    return f"bronze/sales/sale_date={sale_date.isoformat()}/sales.parquet"


def _get_client(client: storage.Client | None, project_id: str | None = None) -> storage.Client:
    if client is not None:
        return client
    return storage.Client(project=project_id or None)


def upload_file_to_gcs(
    local_path: Path,
    bucket_name: str,
    blob_path: str,
    client: storage.Client | None = None,
    project_id: str | None = None,
    content_type: str | None = None,
) -> str:
    """Upload a local file to GCS (idempotent overwrite) and return its gs:// URI."""
    if not local_path.is_file():
        raise FileNotFoundError(f"Local file not found for upload: {local_path}")
    if not bucket_name:
        raise ValueError("bucket_name must be provided.")

    gcs_client = _get_client(client, project_id=project_id)
    blob = gcs_client.bucket(bucket_name).blob(blob_path)
    blob.upload_from_filename(str(local_path), content_type=content_type)
    return f"gs://{bucket_name}/{blob_path}"


def upload_dataframe_parquet_to_gcs(
    df: pl.DataFrame,
    bucket_name: str,
    blob_path: str,
    client: storage.Client | None = None,
    project_id: str | None = None,
) -> str:
    """Serialize a Polars DataFrame to Parquet in memory and upload it to GCS."""
    if not bucket_name:
        raise ValueError("bucket_name must be provided.")

    buffer = io.BytesIO()
    df.write_parquet(buffer)
    buffer.seek(0)

    gcs_client = _get_client(client, project_id=project_id)
    blob = gcs_client.bucket(bucket_name).blob(blob_path)
    blob.upload_from_file(buffer, content_type="application/octet-stream")
    return f"gs://{bucket_name}/{blob_path}"


def upload_staged_directory_to_gcs(
    base_dir: Path,
    bucket_name: str,
    client: storage.Client | None = None,
    project_id: str | None = None,
) -> list[str]:
    """Upload all staged landing/ and bronze/ files from `base_dir` preserving relative paths."""
    if not base_dir.is_dir():
        raise FileNotFoundError(f"Staged directory not found: {base_dir}")
    if not bucket_name:
        raise ValueError("bucket_name must be provided.")

    gcs_client = _get_client(client, project_id=project_id)
    uploaded_uris: list[str] = []

    for zone in ("landing", "bronze"):
        zone_dir = base_dir / zone
        if not zone_dir.is_dir():
            continue
        for file_path in sorted(zone_dir.rglob("*")):
            if not file_path.is_file():
                continue
            blob_path = file_path.relative_to(base_dir).as_posix()
            content_type = "text/csv" if file_path.suffix.lower() == ".csv" else None
            uri = upload_file_to_gcs(
                local_path=file_path,
                bucket_name=bucket_name,
                blob_path=blob_path,
                client=gcs_client,
                content_type=content_type,
            )
            uploaded_uris.append(uri)

    return uploaded_uris
