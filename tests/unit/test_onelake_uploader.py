"""Unit tests for Microsoft Fabric OneLake uploads and CLI subcommands."""

from datetime import date
from pathlib import Path
from unittest.mock import MagicMock

import polars as pl
import pytest

from cmed_compliance import cli
from cmed_compliance.ingestion.onelake_uploader import (
    bronze_cmed_relative_path,
    bronze_sales_relative_path,
    landing_cmed_relative_path,
    onelake_file_exists,
    onelake_file_path,
    onelake_https_uri,
    upload_dataframe_parquet_to_onelake,
    upload_staged_directory_to_onelake,
)

CSV_HEADER = (
    "EAN 1;SUBSTÂNCIA;LABORATÓRIO;PRODUTO;APRESENTAÇÃO;CLASSE TERAPÊUTICA;"
    "TIPO DE PRODUTO (STATUS DO PRODUTO);REGIME DE PREÇO;"
    "PF Sem Impostos;PF 17 %;PF 18 %;PF 20 %;PF 22 %;"
    "PMC 17 %;PMC 18 %;PMC 20 %;PMC 22 %;RESTRIÇÃO HOSPITALAR"
)


def test_onelake_path_and_uri_builders() -> None:
    assert (
        landing_cmed_relative_path("2026-03")
        == "landing/cmed/reference_month=2026-03/TA_PRECO_MEDICAMENTO.csv"
    )
    assert (
        bronze_cmed_relative_path("2026-04") == "bronze/cmed/reference_month=2026-04/cmed.parquet"
    )
    assert (
        bronze_sales_relative_path(date(2026, 4, 15))
        == "bronze/sales/sale_date=2026-04-15/sales.parquet"
    )
    assert (
        onelake_file_path("lh_cmed", "bronze/cmed/reference_month=2026-03/cmed.parquet")
        == "lh_cmed.Lakehouse/Files/bronze/cmed/reference_month=2026-03/cmed.parquet"
    )
    uri = onelake_https_uri(
        "ws-pharma",
        "lh_cmed.Lakehouse",
        "bronze/sales/sale_date=2026-04-15/sales.parquet",
    )
    assert uri == (
        "https://onelake.dfs.fabric.microsoft.com/ws-pharma/lh_cmed.Lakehouse/Files/"
        "bronze/sales/sale_date=2026-04-15/sales.parquet"
    )


def test_upload_dataframe_parquet_to_onelake_uses_in_memory_parquet() -> None:
    mock_service = MagicMock()
    mock_fs = MagicMock()
    mock_file = MagicMock()
    mock_service.get_file_system_client.return_value = mock_fs
    mock_fs.get_file_client.return_value = mock_file

    df = pl.DataFrame({"ean": ["7891234567890"], "pmc_18": [25.5]})
    uri = upload_dataframe_parquet_to_onelake(
        df=df,
        workspace_name="ws-pharma",
        lakehouse_name="lh_cmed",
        relative_path="bronze/cmed/reference_month=2026-03/cmed.parquet",
        service_client=mock_service,
    )

    assert uri == (
        "https://onelake.dfs.fabric.microsoft.com/ws-pharma/lh_cmed.Lakehouse/Files/"
        "bronze/cmed/reference_month=2026-03/cmed.parquet"
    )
    mock_service.get_file_system_client.assert_called_once_with(file_system="ws-pharma")
    mock_fs.get_file_client.assert_called_once_with(
        "lh_cmed.Lakehouse/Files/bronze/cmed/reference_month=2026-03/cmed.parquet"
    )
    mock_file.upload_data.assert_called_once()
    assert mock_file.upload_data.call_args.kwargs["overwrite"] is True


def test_onelake_file_exists_checks_target_file() -> None:
    mock_service = MagicMock()
    mock_fs = MagicMock()
    mock_file = MagicMock()
    mock_file.exists.return_value = True
    mock_service.get_file_system_client.return_value = mock_fs
    mock_fs.get_file_client.return_value = mock_file

    assert (
        onelake_file_exists(
            workspace_name="ws-pharma",
            lakehouse_name="lh_cmed",
            relative_path="bronze/sales/sale_date=2026-04-15/sales.parquet",
            service_client=mock_service,
        )
        is True
    )


def test_upload_staged_directory_to_onelake_preserves_landing_and_bronze_paths(
    tmp_path: Path,
) -> None:
    landing_csv = tmp_path / "landing/cmed/reference_month=2026-03/TA_PRECO_MEDICAMENTO.csv"
    bronze_cmed = tmp_path / "bronze/cmed/reference_month=2026-03/cmed.parquet"
    bronze_sales = tmp_path / "bronze/sales/sale_date=2026-03-01/sales.parquet"

    for path in (landing_csv, bronze_cmed, bronze_sales):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"payload")

    mock_service = MagicMock()
    mock_fs = MagicMock()
    mock_service.get_file_system_client.return_value = mock_fs
    mock_fs.get_file_client.side_effect = lambda name: MagicMock(name=name)

    uris = upload_staged_directory_to_onelake(
        base_dir=tmp_path,
        workspace_name="ws-pharma",
        lakehouse_name="lh_cmed",
        service_client=mock_service,
    )

    base_uri = "https://onelake.dfs.fabric.microsoft.com/ws-pharma/lh_cmed.Lakehouse/Files"
    assert uris == [
        f"{base_uri}/landing/cmed/reference_month=2026-03/TA_PRECO_MEDICAMENTO.csv",
        f"{base_uri}/bronze/cmed/reference_month=2026-03/cmed.parquet",
        f"{base_uri}/bronze/sales/sale_date=2026-03-01/sales.parquet",
    ]


def test_cli_generate_all_and_upload_onelake(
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
            "2026-03",
            "2026-04",
            "--seed",
            "42",
            "--sales-per-day",
            "5",
            "--output-dir",
            str(staged_dir),
        ]
    )

    assert exit_code == 0
    assert (staged_dir / "landing/cmed/reference_month=2026-03/TA_PRECO_MEDICAMENTO.csv").is_file()
    assert (staged_dir / "bronze/cmed/reference_month=2026-03/cmed.parquet").is_file()
    assert (staged_dir / "bronze/cmed/reference_month=2026-04/cmed.parquet").is_file()
    assert (staged_dir / "bronze/sales/sale_date=2026-03-01/sales.parquet").is_file()
    assert (staged_dir / "bronze/sales/sale_date=2026-04-30/sales.parquet").is_file()

    uploaded_calls: list[tuple[Path, str, str]] = []

    def fake_upload(
        base_dir: Path,
        workspace_name: str,
        lakehouse_name: str,
        tenant_id: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
    ) -> list[str]:
        uploaded_calls.append((base_dir, workspace_name, lakehouse_name))
        return ["https://onelake.dfs.fabric.microsoft.com/ws/lh.Lakehouse/Files/ok"]

    monkeypatch.setattr(cli, "upload_staged_directory_to_onelake", fake_upload)
    upload_exit = cli.main(
        [
            "upload-onelake",
            "--workspace",
            "ws-demo",
            "--lakehouse",
            "lh_demo",
            "--input-dir",
            str(staged_dir),
        ]
    )

    assert upload_exit == 0
    assert uploaded_calls == [(staged_dir, "ws-demo", "lh_demo")]
