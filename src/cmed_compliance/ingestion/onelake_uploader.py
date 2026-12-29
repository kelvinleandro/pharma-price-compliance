"""Microsoft Fabric OneLake (ADLS Gen2 API) upload and path helpers."""

import io
from datetime import date
from pathlib import Path
from typing import Final

import polars as pl
from azure.identity import ClientSecretCredential, DefaultAzureCredential
from azure.storage.filedatalake import DataLakeServiceClient

from cmed_compliance.ingestion.cmed_cleaner import parse_reference_month

ONELAKE_ACCOUNT_URL: Final[str] = "https://onelake.dfs.fabric.microsoft.com"


def landing_cmed_relative_path(
    reference_month: str,
    filename: str = "TA_PRECO_MEDICAMENTO.csv",
) -> str:
    """Return the immutable landing relative path under Lakehouse Files/ for a CMED CSV."""
    parse_reference_month(reference_month)
    return f"landing/cmed/reference_month={reference_month}/{filename}"


def bronze_cmed_relative_path(reference_month: str) -> str:
    """Return the partitioned bronze relative path under Lakehouse Files/ for a CMED Parquet."""
    parse_reference_month(reference_month)
    return f"bronze/cmed/reference_month={reference_month}/cmed.parquet"


def bronze_sales_relative_path(sale_date: date) -> str:
    """Return the partitioned bronze relative path under Lakehouse Files/ for daily POS sales."""
    return f"bronze/sales/sale_date={sale_date.isoformat()}/sales.parquet"


def onelake_file_path(lakehouse_name: str, relative_path: str) -> str:
    """Build the OneLake filesystem path `<lakehouse>.Lakehouse/Files/<relative_path>`."""
    clean_lakehouse = lakehouse_name.removesuffix(".Lakehouse").strip("/")
    if not clean_lakehouse:
        raise ValueError("lakehouse_name must be provided.")
    clean_rel = relative_path.lstrip("/")
    return f"{clean_lakehouse}.Lakehouse/Files/{clean_rel}"


def onelake_https_uri(workspace_name: str, lakehouse_name: str, relative_path: str) -> str:
    """Build the full OneLake DFS HTTPS URI used by ADLS Gen2 and Fabric COPY INTO."""
    clean_workspace = workspace_name.strip("/")
    if not clean_workspace:
        raise ValueError("workspace_name must be provided.")
    file_path = onelake_file_path(lakehouse_name, relative_path)
    return f"{ONELAKE_ACCOUNT_URL}/{clean_workspace}/{file_path}"


def build_azure_credential(
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> ClientSecretCredential | DefaultAzureCredential:
    """Create a Service Principal credential when explicit values are given, else default chain."""
    if tenant_id and client_id and client_secret:
        return ClientSecretCredential(
            tenant_id=tenant_id,
            client_id=client_id,
            client_secret=client_secret,
        )
    return DefaultAzureCredential()


def _get_service_client(
    service_client: DataLakeServiceClient | None,
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> DataLakeServiceClient:
    if service_client is not None:
        return service_client
    credential = build_azure_credential(
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret,
    )
    return DataLakeServiceClient(account_url=ONELAKE_ACCOUNT_URL, credential=credential)


def onelake_file_exists(
    workspace_name: str,
    lakehouse_name: str,
    relative_path: str,
    service_client: DataLakeServiceClient | None = None,
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> bool:
    """Return True if the target file exists in OneLake."""
    client = _get_service_client(
        service_client,
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret,
    )
    fs_client = client.get_file_system_client(file_system=workspace_name)
    file_client = fs_client.get_file_client(onelake_file_path(lakehouse_name, relative_path))
    return bool(file_client.exists())


def upload_file_to_onelake(
    local_path: Path,
    workspace_name: str,
    lakehouse_name: str,
    relative_path: str,
    service_client: DataLakeServiceClient | None = None,
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> str:
    """Upload a local file to OneLake with idempotent overwrite and return its HTTPS URI."""
    if not local_path.is_file():
        raise FileNotFoundError(f"Local file not found for upload: {local_path}")
    if not workspace_name:
        raise ValueError("workspace_name must be provided.")

    client = _get_service_client(
        service_client,
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret,
    )
    fs_client = client.get_file_system_client(file_system=workspace_name)
    target_path = onelake_file_path(lakehouse_name, relative_path)
    file_client = fs_client.get_file_client(target_path)

    with local_path.open("rb") as data:
        file_client.upload_data(data, overwrite=True)

    return onelake_https_uri(workspace_name, lakehouse_name, relative_path)


def upload_dataframe_parquet_to_onelake(
    df: pl.DataFrame,
    workspace_name: str,
    lakehouse_name: str,
    relative_path: str,
    service_client: DataLakeServiceClient | None = None,
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> str:
    """Serialize a Polars DataFrame to Parquet in memory and upload it to OneLake."""
    if not workspace_name:
        raise ValueError("workspace_name must be provided.")

    buffer = io.BytesIO()
    df.write_parquet(buffer)
    buffer.seek(0)

    client = _get_service_client(
        service_client,
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret,
    )
    fs_client = client.get_file_system_client(file_system=workspace_name)
    target_path = onelake_file_path(lakehouse_name, relative_path)
    file_client = fs_client.get_file_client(target_path)
    file_client.upload_data(buffer, overwrite=True)

    return onelake_https_uri(workspace_name, lakehouse_name, relative_path)


def upload_staged_directory_to_onelake(
    base_dir: Path,
    workspace_name: str,
    lakehouse_name: str,
    service_client: DataLakeServiceClient | None = None,
    tenant_id: str | None = None,
    client_id: str | None = None,
    client_secret: str | None = None,
) -> list[str]:
    """Upload all staged landing/ and bronze/ files from `base_dir` into Lakehouse Files/."""
    if not base_dir.is_dir():
        raise FileNotFoundError(f"Staged directory not found: {base_dir}")
    if not workspace_name:
        raise ValueError("workspace_name must be provided.")

    client = _get_service_client(
        service_client,
        tenant_id=tenant_id,
        client_id=client_id,
        client_secret=client_secret,
    )
    uploaded_uris: list[str] = []

    for zone in ("landing", "bronze"):
        zone_dir = base_dir / zone
        if not zone_dir.is_dir():
            continue
        for file_path in sorted(zone_dir.rglob("*")):
            if not file_path.is_file():
                continue
            relative_path = file_path.relative_to(base_dir).as_posix()
            uri = upload_file_to_onelake(
                local_path=file_path,
                workspace_name=workspace_name,
                lakehouse_name=lakehouse_name,
                relative_path=relative_path,
                service_client=client,
            )
            uploaded_uris.append(uri)

    return uploaded_uris
