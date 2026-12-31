"""Unit tests for the Microsoft Fabric Data Warehouse COPY INTO Bronze loader."""

from datetime import date
from unittest.mock import MagicMock

import pytest

from cmed_compliance.ingestion.fabric_warehouse_loader import (
    encode_entra_access_token,
    load_cmed_competence_to_bronze,
    load_daily_sales_to_bronze,
)


def test_encode_entra_access_token_uses_utf16le_length_prefix() -> None:
    encoded = encode_entra_access_token("abc")
    # 4-byte little-endian length (6 bytes for 3 UTF-16-LE chars) + UTF-16-LE payload
    assert encoded[:4] == (6).to_bytes(4, "little")
    assert encoded[4:] == "abc".encode("utf-16-le")


def test_load_cmed_competence_to_bronze_truncates_and_copies_parquet() -> None:
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.cursor.return_value = mock_cursor

    uri = load_cmed_competence_to_bronze(
        connection=mock_conn,
        workspace_id="11111111-1111-1111-1111-111111111111",
        lakehouse_id="22222222-2222-2222-2222-222222222222",
        reference_month="2026-03",
        bronze_schema="bronze_cmed",
    )

    assert uri == (
        "https://onelake.dfs.fabric.microsoft.com/"
        "11111111-1111-1111-1111-111111111111/22222222-2222-2222-2222-222222222222/Files/"
        "bronze/cmed/reference_month=2026-03/cmed.parquet"
    )
    executed_sql = [call.args[0] for call in mock_cursor.execute.call_args_list]
    assert len(executed_sql) == 4
    assert "CREATE SCHEMA [bronze_cmed]" in executed_sql[0]
    assert "CREATE TABLE [bronze_cmed].[raw_cmed_prices]" in executed_sql[1]
    assert executed_sql[2] == "TRUNCATE TABLE [bronze_cmed].[raw_cmed_prices]"
    assert f"COPY INTO [bronze_cmed].[raw_cmed_prices] FROM '{uri}'" in executed_sql[3]
    assert "FILE_TYPE = 'PARQUET'" in executed_sql[3]
    assert "IDENTITY = 'Workspace Identity'" in executed_sql[3]
    mock_cursor.close.assert_called_once()


def test_load_daily_sales_to_bronze_deletes_date_then_copies_parquet() -> None:
    mock_conn = MagicMock()
    mock_cursor = MagicMock()
    mock_conn.cursor.return_value = mock_cursor

    uri = load_daily_sales_to_bronze(
        connection=mock_conn,
        workspace_id="11111111-1111-1111-1111-111111111111",
        lakehouse_id="22222222-2222-2222-2222-222222222222",
        sale_date=date(2026, 4, 15),
        bronze_schema="bronze_cmed",
    )

    assert uri == (
        "https://onelake.dfs.fabric.microsoft.com/"
        "11111111-1111-1111-1111-111111111111/22222222-2222-2222-2222-222222222222/Files/"
        "bronze/sales/sale_date=2026-04-15/sales.parquet"
    )
    executed_sql = [call.args[0] for call in mock_cursor.execute.call_args_list]
    assert len(executed_sql) == 4
    assert "CREATE SCHEMA [bronze_cmed]" in executed_sql[0]
    assert "CREATE TABLE [bronze_cmed].[raw_pos_sales]" in executed_sql[1]
    assert (
        executed_sql[2]
        == "DELETE FROM [bronze_cmed].[raw_pos_sales] WHERE sale_date = CAST('2026-04-15' AS DATE)"
    )
    assert f"COPY INTO [bronze_cmed].[raw_pos_sales] FROM '{uri}'" in executed_sql[3]
    assert "FILE_TYPE = 'PARQUET'" in executed_sql[3]
    assert "IDENTITY = 'Workspace Identity'" in executed_sql[3]
    mock_cursor.close.assert_called_once()


def test_loader_rejects_unsafe_schema_name() -> None:
    mock_conn = MagicMock()

    with pytest.raises(ValueError, match="Unsafe SQL identifier"):
        load_cmed_competence_to_bronze(
            connection=mock_conn,
            workspace_id="11111111-1111-1111-1111-111111111111",
            lakehouse_id="22222222-2222-2222-2222-222222222222",
            reference_month="2026-03",
            bronze_schema="bronze_cmed; DROP TABLE x",
        )
