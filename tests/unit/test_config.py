"""Unit tests for typed settings and Polars schema contracts."""

import polars as pl
import pytest

from cmed_compliance.config import Settings, get_settings
from cmed_compliance.schemas import (
    CMED_SCHEMA,
    ICMS_RATES,
    POS_SALES_SCHEMA,
    STATE_ICMS_RATE,
    validate_dataframe_schema,
)


def test_settings_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (
        "AZURE_TENANT_ID",
        "AZURE_CLIENT_ID",
        "AZURE_CLIENT_SECRET",
        "FABRIC_WORKSPACE_NAME",
        "FABRIC_LAKEHOUSE_NAME",
        "FABRIC_WAREHOUSE_SERVER",
        "FABRIC_WAREHOUSE_DB",
        "FABRIC_ODBC_DRIVER",
        "SIMULATION_SEED",
    ):
        monkeypatch.delenv(var, raising=False)

    settings = Settings(_env_file=None)

    assert settings.fabric_odbc_driver == "ODBC Driver 18 for SQL Server"
    assert settings.fabric_schema_bronze == "bronze_cmed"
    assert settings.fabric_schema_snapshots == "snapshots_cmed"
    assert settings.fabric_schema_silver == "silver_cmed"
    assert settings.fabric_schema_gold == "gold_cmed"
    assert settings.fabric_schema_audit == "audit_cmed"
    assert settings.simulation_seed == 42


def test_settings_env_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FABRIC_WORKSPACE_NAME", "ws-pharma-compliance")
    monkeypatch.setenv("FABRIC_LAKEHOUSE_NAME", "lh_pharma_cmed")
    monkeypatch.setenv(
        "FABRIC_WAREHOUSE_SERVER",
        "demo.datawarehouse.fabric.microsoft.com",
    )
    monkeypatch.setenv("FABRIC_WAREHOUSE_DB", "wh_pharma_cmed")
    monkeypatch.setenv("SIMULATION_SEED", "99")

    settings = get_settings()

    assert settings.fabric_workspace_name == "ws-pharma-compliance"
    assert settings.fabric_lakehouse_name == "lh_pharma_cmed"
    assert settings.fabric_warehouse_server == "demo.datawarehouse.fabric.microsoft.com"
    assert settings.fabric_warehouse_db == "wh_pharma_cmed"
    assert settings.simulation_seed == 99


def test_state_icms_rate_contract() -> None:
    assert STATE_ICMS_RATE == {"SC": 17, "SP": 18, "RJ": 20, "MA": 22}
    assert tuple(sorted(STATE_ICMS_RATE.values())) == ICMS_RATES


def test_validate_dataframe_schema_accepts_valid_schemas() -> None:
    cmed_df = pl.DataFrame(schema=CMED_SCHEMA)
    sales_df = pl.DataFrame(schema=POS_SALES_SCHEMA)

    validate_dataframe_schema(cmed_df, CMED_SCHEMA)
    validate_dataframe_schema(sales_df, POS_SALES_SCHEMA)


def test_validate_dataframe_schema_rejects_missing_column() -> None:
    incomplete_df = pl.DataFrame(schema={"sale_id": pl.String()})

    with pytest.raises(ValueError, match="DataFrame columns mismatch"):
        validate_dataframe_schema(incomplete_df, POS_SALES_SCHEMA)


def test_validate_dataframe_schema_rejects_wrong_dtype() -> None:
    wrong_schema = dict(POS_SALES_SCHEMA)
    wrong_schema["icms_rate"] = pl.String()
    wrong_df = pl.DataFrame(schema=wrong_schema)

    with pytest.raises(ValueError, match="DataFrame dtype mismatch"):
        validate_dataframe_schema(wrong_df, POS_SALES_SCHEMA)
