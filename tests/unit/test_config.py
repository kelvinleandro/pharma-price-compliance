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
        "GCP_PROJECT_ID",
        "GCP_GCS_BUCKET",
        "BQ_LOCATION",
        "GOOGLE_APPLICATION_CREDENTIALS",
        "SIMULATION_SEED",
    ):
        monkeypatch.delenv(var, raising=False)

    settings = Settings(_env_file=None)

    assert settings.bq_location == "southamerica-east1"
    assert settings.bq_dataset_bronze == "bronze_cmed"
    assert settings.bq_dataset_snapshots == "snapshots_cmed"
    assert settings.bq_dataset_silver == "silver_cmed"
    assert settings.bq_dataset_gold == "gold_cmed"
    assert settings.bq_dataset_audit == "audit_cmed"
    assert settings.simulation_seed == 42


def test_settings_env_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("GCP_PROJECT_ID", "demo-pharma-project")
    monkeypatch.setenv("GCP_GCS_BUCKET", "demo-pharma-bucket")
    monkeypatch.setenv("SIMULATION_SEED", "99")

    settings = get_settings()

    assert settings.gcp_project_id == "demo-pharma-project"
    assert settings.gcp_gcs_bucket == "demo-pharma-bucket"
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
