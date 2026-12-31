"""Typed application settings loaded from environment variables."""

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration for CMED compliance ingestion and Microsoft Fabric targets."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    azure_tenant_id: str = ""
    azure_client_id: str = ""
    azure_client_secret: str = ""

    fabric_workspace_name: str = ""
    fabric_workspace_id: str = ""
    fabric_lakehouse_name: str = ""
    fabric_lakehouse_id: str = ""
    fabric_warehouse_server: str = ""
    fabric_warehouse_db: str = ""
    fabric_odbc_driver: str = "ODBC Driver 18 for SQL Server"

    fabric_schema_bronze: str = "bronze_cmed"
    fabric_schema_snapshots: str = "snapshots_cmed"
    fabric_schema_silver: str = "silver_cmed"
    fabric_schema_gold: str = "gold_cmed"
    fabric_schema_audit: str = "audit_cmed"

    cmed_anvisa_url: str = "https://dados.anvisa.gov.br/dados/TA_PRECO_MEDICAMENTO.csv"
    simulation_seed: int = 42


def get_settings() -> Settings:
    """Return a freshly loaded Settings instance."""
    return Settings()
