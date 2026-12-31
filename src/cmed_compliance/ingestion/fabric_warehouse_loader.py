"""Microsoft Fabric Data Warehouse Bronze loader using pyodbc + Entra ID + COPY INTO."""

import re
import struct
from datetime import date
from typing import Any, Final

import pyodbc

from cmed_compliance.ingestion.cmed_cleaner import parse_reference_month
from cmed_compliance.ingestion.onelake_uploader import (
    ONELAKE_ACCOUNT_URL,
    bronze_cmed_relative_path,
    bronze_sales_relative_path,
    build_azure_credential,
)

SQL_COPT_SS_ACCESS_TOKEN: Final[int] = 1256
FABRIC_SQL_SCOPE: Final[str] = "https://database.windows.net/.default"
SAFE_IDENTIFIER_PATTERN: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_identifier(name: str) -> str:
    if not SAFE_IDENTIFIER_PATTERN.match(name):
        raise ValueError(f"Unsafe SQL identifier: {name!r}")
    return name


def encode_entra_access_token(access_token: str) -> bytes:
    """Encode an Entra ID OAuth access token for pyodbc SQL_COPT_SS_ACCESS_TOKEN."""
    token_bytes = access_token.encode("utf-16-le")
    return struct.pack(f"<I{len(token_bytes)}s", len(token_bytes), token_bytes)


def connect_fabric_warehouse(
    server: str,
    database: str,
    driver: str = "ODBC Driver 18 for SQL Server",
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> pyodbc.Connection:
    """Open an encrypted pyodbc connection to a Microsoft Fabric Data Warehouse."""
    if not server or not database:
        raise ValueError("Both server and database must be provided.")

    credential = build_azure_credential(
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret,
    )
    access_token = credential.get_token(FABRIC_SQL_SCOPE).token
    token_struct = encode_entra_access_token(access_token)

    conn_str = (
        f"Driver={{{driver}}};"
        f"Server={server};"
        f"Database={database};"
        "Encrypt=yes;"
        "TrustServerCertificate=no;"
    )
    return pyodbc.connect(
        conn_str,
        attrs_before={SQL_COPT_SS_ACCESS_TOKEN: token_struct},
        autocommit=True,
    )


def _ensure_schema_sql(schema: str) -> str:
    safe_schema = _validate_identifier(schema)
    return (
        f"IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = '{safe_schema}') "
        f"BEGIN EXEC('CREATE SCHEMA [{safe_schema}]'); END"
    )


def _ensure_cmed_table_sql(schema: str) -> str:
    safe_schema = _validate_identifier(schema)
    return f"""
    IF OBJECT_ID('[{safe_schema}].[raw_cmed_prices]', 'U') IS NULL
    BEGIN
        CREATE TABLE [{safe_schema}].[raw_cmed_prices] (
            ean VARCHAR(32),
            substancia VARCHAR(8000),
            laboratorio VARCHAR(1000),
            produto VARCHAR(1000),
            apresentacao VARCHAR(2000),
            classe_terapeutica VARCHAR(1000),
            tipo_produto VARCHAR(255),
            regime_preco VARCHAR(255),
            pf_sem_impostos FLOAT,
            pf_17 FLOAT,
            pf_18 FLOAT,
            pf_20 FLOAT,
            pf_22 FLOAT,
            pmc_17 FLOAT,
            pmc_18 FLOAT,
            pmc_20 FLOAT,
            pmc_22 FLOAT,
            restricao_hospitalar BIT,
            reference_month VARCHAR(16),
            reference_date DATE,
            is_active BIT
        );
    END
    """


def _ensure_sales_table_sql(schema: str) -> str:
    safe_schema = _validate_identifier(schema)
    return f"""
    IF OBJECT_ID('[{safe_schema}].[raw_pos_sales]', 'U') IS NULL
    BEGIN
        CREATE TABLE [{safe_schema}].[raw_pos_sales] (
            sale_id VARCHAR(64),
            sale_timestamp DATETIME2(6),
            sale_date DATE,
            store_id VARCHAR(32),
            store_state VARCHAR(8),
            icms_rate BIGINT,
            ean VARCHAR(32),
            quantity BIGINT,
            unit_sale_price FLOAT
        );
    END
    """


def onelake_copy_into_uri(workspace_id: str, lakehouse_id: str, relative_path: str) -> str:
    """Build the GUID-based OneLake HTTPS URI required by Fabric Warehouse COPY INTO."""
    clean_ws = workspace_id.strip("/")
    clean_lh = lakehouse_id.strip("/")
    if not clean_ws or not clean_lh:
        raise ValueError("Both workspace_id and lakehouse_id (GUIDs) must be provided.")
    clean_rel = relative_path.lstrip("/")
    return f"{ONELAKE_ACCOUNT_URL}/{clean_ws}/{clean_lh}/Files/{clean_rel}"


def load_cmed_competence_to_bronze(
    connection: Any,
    workspace_id: str,
    lakehouse_id: str,
    reference_month: str,
    bronze_schema: str = "bronze_cmed",
) -> str:
    """Truncate raw_cmed_prices and COPY INTO the monthly CMED Parquet from OneLake."""
    parse_reference_month(reference_month)
    safe_schema = _validate_identifier(bronze_schema)
    source_uri = onelake_copy_into_uri(
        workspace_id=workspace_id,
        lakehouse_id=lakehouse_id,
        relative_path=bronze_cmed_relative_path(reference_month),
    )

    cursor = connection.cursor()
    try:
        cursor.execute(_ensure_schema_sql(safe_schema))
        cursor.execute(_ensure_cmed_table_sql(safe_schema))
        cursor.execute(f"TRUNCATE TABLE [{safe_schema}].[raw_cmed_prices]")
        cursor.execute(
            f"COPY INTO [{safe_schema}].[raw_cmed_prices] "
            f"FROM '{source_uri}' "
            "WITH (FILE_TYPE = 'PARQUET', CREDENTIAL = (IDENTITY = 'Workspace Identity'))"
        )
    finally:
        cursor.close()

    return source_uri


def load_daily_sales_to_bronze(
    connection: Any,
    workspace_id: str,
    lakehouse_id: str,
    sale_date: date,
    bronze_schema: str = "bronze_cmed",
) -> str:
    """Idempotently reload one sale_date partition into raw_pos_sales via DELETE + COPY INTO."""
    safe_schema = _validate_identifier(bronze_schema)
    iso_date = sale_date.isoformat()
    source_uri = onelake_copy_into_uri(
        workspace_id=workspace_id,
        lakehouse_id=lakehouse_id,
        relative_path=bronze_sales_relative_path(sale_date),
    )

    cursor = connection.cursor()
    try:
        cursor.execute(_ensure_schema_sql(safe_schema))
        cursor.execute(_ensure_sales_table_sql(safe_schema))
        cursor.execute(
            f"DELETE FROM [{safe_schema}].[raw_pos_sales] "
            f"WHERE sale_date = CAST('{iso_date}' AS DATE)"
        )
        cursor.execute(
            f"COPY INTO [{safe_schema}].[raw_pos_sales] "
            f"FROM '{source_uri}' "
            "WITH (FILE_TYPE = 'PARQUET', CREDENTIAL = (IDENTITY = 'Workspace Identity'))"
        )
    finally:
        cursor.close()

    return source_uri
