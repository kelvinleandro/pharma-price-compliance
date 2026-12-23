"""Unit tests for partitioned GCS uploads and CLI subcommands."""

from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import polars as pl
import pytest

from cmed_compliance import cli
from cmed_compliance.ingestion.gcs_uploader import (
    bronze_cmed_blob_path,
    bronze_sales_blob_path,
    landing_cmed_blob_path,
    upload_dataframe_parquet_to_gcs,
    upload_staged_directory_to_gcs,
)

CSV_HEADER = (
    "EAN 1;SUBSTÂNCIA;LABORATÓRIO;PRODUTO;APRESENTAÇÃO;CLASSE TERAPÊUTICA;"
    "TIPO DE PRODUTO (STATUS DO PRODUTO);REGIME DE PREÇO;"
    "PF Sem Impostos;PF 17 %;PF 18 %;PF 20 %;PF 22 %;"
    "PMC 17 %;PMC 18 %;PMC 20 %;PMC 22 %;RESTRIÇÃO HOSPITALAR"
)


def test_blob_path_builders() -> None:
    assert (
        landing_cmed_blob_path("2025-01")
        == "landing/cmed/reference_month=2025-01/TA_PRECO_MEDICAMENTO.csv"
    )
    assert bronze_cmed_blob_path("2025-02") == "bronze/cmed/reference_month=2025-02/cmed.parquet"
    assert (
        bronze_sales_blob_path(date(2025, 3, 15))
        == "bronze/sales/sale_date=2025-03-15/sales.parquet"
    )


def test_upload_dataframe_parquet_to_gcs_uses_in_memory_parquet() -> None:
    mock_client = MagicMock()
    mock_bucket = MagicMock()
    mock_blob = MagicMock()
    mock_client.bucket.return_value = mock_bucket
    mock_bucket.blob.return_value = mock_blob

    df = pl.DataFrame({"ean": ["7891234567890"], "pmc_18": [25.5]})
    uri = upload_dataframe_parquet_to_gcs(
        df=df,
        bucket_name="pharma-bucket",
        blob_path="bronze/cmed/reference_month=2025-01/cmed.parquet",
        client=mock_client,
    )

    assert uri == "gs://pharma-bucket/bronze/cmed/reference_month=2025-01/cmed.parquet"
    mock_client.bucket.assert_called_once_with("pharma-bucket")
    mock_bucket.blob.assert_called_once_with("bronze/cmed/reference_month=2025-01/cmed.parquet")
    mock_blob.upload_from_file.assert_called_once()


def test_upload_staged_directory_to_gcs_preserves_landing_and_bronze_paths(tmp_path: Path) -> None:
    landing_csv = tmp_path / "landing/cmed/reference_month=2025-01/TA_PRECO_MEDICAMENTO.csv"
    bronze_cmed = tmp_path / "bronze/cmed/reference_month=2025-01/cmed.parquet"
    bronze_sales = tmp_path / "bronze/sales/sale_date=2025-01-01/sales.parquet"

    for path in (landing_csv, bronze_cmed, bronze_sales):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"payload")

    mock_client = MagicMock()
    mock_bucket = MagicMock()
    mock_client.bucket.return_value = mock_bucket
    mock_bucket.blob.side_effect = lambda name: MagicMock(name=name)

    uris = upload_staged_directory_to_gcs(
        base_dir=tmp_path,
        bucket_name="pharma-bucket",
        client=mock_client,
    )

    assert uris == [
        "gs://pharma-bucket/landing/cmed/reference_month=2025-01/TA_PRECO_MEDICAMENTO.csv",
        "gs://pharma-bucket/bronze/cmed/reference_month=2025-01/cmed.parquet",
        "gs://pharma-bucket/bronze/sales/sale_date=2025-01-01/sales.parquet",
    ]


def test_cli_generate_all_and_upload_gcs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_csv = tmp_path / "TA_PRECO_MEDICAMENTO.csv"
    rows = [
        f"789110600{i:04d};SUB_{i};LAB;PROD_{i};500 MG;CLASSE;Genérico;Regulado;"
        "10,00;11,00;11,50;12,00;12,50;15,00;15,50;16,00;16,50;Não"
        for i in range(20)
    ]
    source_csv.write_text("\n".join([CSV_HEADER, *rows]) + "\n", encoding="utf-8-sig")

    staged_dir = tmp_path / "staged"
    exit_code = cli.main(
        [
            "generate-all",
            "--source-csv",
            str(source_csv),
            "--months",
            "2025-01",
            "2025-02",
            "--seed",
            "42",
            "--sales-per-day",
            "5",
            "--output-dir",
            str(staged_dir),
        ]
    )

    assert exit_code == 0
    assert (staged_dir / "landing/cmed/reference_month=2025-01/TA_PRECO_MEDICAMENTO.csv").is_file()
    assert (staged_dir / "bronze/cmed/reference_month=2025-01/cmed.parquet").is_file()
    assert (staged_dir / "bronze/cmed/reference_month=2025-02/cmed.parquet").is_file()
    assert (staged_dir / "bronze/sales/sale_date=2025-01-01/sales.parquet").is_file()
    assert (staged_dir / "bronze/sales/sale_date=2025-02-28/sales.parquet").is_file()

    uploaded_calls: list[tuple[Path, str]] = []

    def fake_upload(base_dir: Path, bucket_name: str, project_id: str | None = None) -> list[str]:
        uploaded_calls.append((base_dir, bucket_name))
        return ["gs://demo-bucket/ok"]

    monkeypatch.setattr(cli, "upload_staged_directory_to_gcs", fake_upload)
    upload_exit = cli.main(
        ["upload-gcs", "--bucket", "demo-bucket", "--input-dir", str(staged_dir)]
    )

    assert upload_exit == 0
    assert uploaded_calls == [(staged_dir, "demo-bucket")]
