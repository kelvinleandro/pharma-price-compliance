"""Typed application settings loaded from environment variables."""

from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration for CMED compliance ingestion and warehouse targets."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    gcp_project_id: str = ""
    gcp_gcs_bucket: str = ""
    bq_location: str = "southamerica-east1"
    google_application_credentials: Path | None = None

    bq_dataset_bronze: str = "bronze_cmed"
    bq_dataset_snapshots: str = "snapshots_cmed"
    bq_dataset_silver: str = "silver_cmed"
    bq_dataset_gold: str = "gold_cmed"
    bq_dataset_audit: str = "audit_cmed"

    cmed_anvisa_url: str = "https://dados.anvisa.gov.br/dados/TA_PRECO_MEDICAMENTO.csv"
    simulation_seed: int = 42


def get_settings() -> Settings:
    """Return a freshly loaded Settings instance."""
    return Settings()
