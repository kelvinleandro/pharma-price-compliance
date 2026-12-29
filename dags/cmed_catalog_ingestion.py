"""Monthly CMED catalog ingestion DAG: ANVISA/OneLake -> Fabric Bronze -> Cosmos dbt SCD2."""

import tempfile
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG, Param, task
from common.cosmos_config import get_execution_config, get_profile_config, get_project_config
from cosmos import DbtTaskGroup, LoadMode, RenderConfig, TestBehavior

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="cmed_catalog_ingestion",
    description=(
        "Ingests monthly ANVISA CMED prices (live download or backfill competence) "
        "into OneLake & Fabric Warehouse Bronze, then updates SCD Type 2 snapshot "
        "and Silver models via Astronomer Cosmos."
    ),
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 3, 1),
    schedule="@monthly",
    catchup=False,
    max_active_runs=1,
    tags=["cmed", "anvisa", "scd2", "fabric", "cosmos", "dbt"],
    params={
        "mode": Param(
            default="backfill",
            type="string",
            enum=["backfill", "live"],
            description=(
                "'backfill' loads an already-staged competence Parquet from OneLake; "
                "'live' downloads TA_PRECO_MEDICAMENTO.csv from ANVISA, archives to "
                "Files/landing/, cleans with Polars, and uploads to Files/bronze/."
            ),
        ),
        "reference_month": Param(
            default=None,
            type=["null", "string"],
            description=(
                "Optional competence override in YYYY-MM format (e.g., 2026-03). "
                "In 'live' mode defaults to the HTTP Last-Modified YYYY-MM from ANVISA "
                "(falling back to logical_date); in 'backfill' mode defaults to logical_date."
            ),
        ),
    },
) as dag:

    @task(task_id="prepare_cmed_bronze_object")
    def prepare_cmed_bronze_object(
        params: dict[str, str | None],
        logical_date: datetime | None = None,
    ) -> str:
        """Resolve competence month; in 'live' mode derive YYYY-MM from ANVISA Last-Modified."""
        from cmed_compliance.config import get_settings
        from cmed_compliance.ingestion.cmed_cleaner import clean_cmed_csv, parse_reference_month
        from cmed_compliance.ingestion.cmed_fetcher import fetch_cmed_csv_with_metadata
        from cmed_compliance.ingestion.onelake_uploader import (
            bronze_cmed_relative_path,
            landing_cmed_relative_path,
            upload_dataframe_parquet_to_onelake,
            upload_file_to_onelake,
        )

        settings = get_settings()
        if not settings.fabric_workspace_name or not settings.fabric_lakehouse_name:
            raise ValueError("FABRIC_WORKSPACE_NAME and FABRIC_LAKEHOUSE_NAME must be configured.")

        override_month = (params.get("reference_month") or "").strip()
        fallback_month = (
            logical_date.strftime("%Y-%m")
            if logical_date is not None
            else datetime.now().strftime("%Y-%m")
        )
        mode = params.get("mode") or "backfill"

        if mode == "live":
            with tempfile.TemporaryDirectory(prefix="cmed_live_") as tmp_dir:
                csv_path = Path(tmp_dir) / "TA_PRECO_MEDICAMENTO.csv"
                fetch_result = fetch_cmed_csv_with_metadata(
                    output_path=csv_path,
                    url=settings.cmed_anvisa_url,
                )
                if override_month:
                    reference_month = override_month
                elif fetch_result.last_modified is not None:
                    reference_month = fetch_result.last_modified.strftime("%Y-%m")
                else:
                    reference_month = fallback_month

                parse_reference_month(reference_month)

                upload_file_to_onelake(
                    local_path=csv_path,
                    workspace_name=settings.fabric_workspace_name,
                    lakehouse_name=settings.fabric_lakehouse_name,
                    relative_path=landing_cmed_relative_path(reference_month),
                    tenant_id=settings.azure_tenant_id or None,
                    client_id=settings.azure_client_id or None,
                    client_secret=settings.azure_client_secret or None,
                )
                cleaned_df = clean_cmed_csv(csv_path, reference_month=reference_month)
                upload_dataframe_parquet_to_onelake(
                    df=cleaned_df,
                    workspace_name=settings.fabric_workspace_name,
                    lakehouse_name=settings.fabric_lakehouse_name,
                    relative_path=bronze_cmed_relative_path(reference_month),
                    tenant_id=settings.azure_tenant_id or None,
                    client_id=settings.azure_client_id or None,
                    client_secret=settings.azure_client_secret or None,
                )
            return reference_month

        reference_month = override_month or fallback_month
        parse_reference_month(reference_month)
        return reference_month

    @task(task_id="load_cmed_to_fabric_bronze")
    def load_cmed_to_fabric_bronze(reference_month: str) -> str:
        """Load the monthly CMED Parquet from OneLake into Fabric Warehouse via COPY INTO."""
        from cmed_compliance.config import get_settings
        from cmed_compliance.ingestion.fabric_warehouse_loader import (
            connect_fabric_warehouse,
            load_cmed_competence_to_bronze,
        )

        settings = get_settings()
        conn = connect_fabric_warehouse(
            server=settings.fabric_warehouse_server,
            database=settings.fabric_warehouse_db,
            driver=settings.fabric_odbc_driver,
            tenant_id=settings.azure_tenant_id or None,
            client_id=settings.azure_client_id or None,
            client_secret=settings.azure_client_secret or None,
        )
        try:
            return load_cmed_competence_to_bronze(
                connection=conn,
                workspace_name=settings.fabric_workspace_name,
                lakehouse_name=settings.fabric_lakehouse_name,
                reference_month=reference_month,
                bronze_schema=settings.fabric_schema_bronze,
            )
        finally:
            conn.close()

    dbt_cmed_scd2 = DbtTaskGroup(
        group_id="dbt_cmed_scd2",
        project_config=get_project_config(),
        profile_config=get_profile_config(),
        execution_config=get_execution_config(),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            select=["snp_cmed_prices", "stg_cmed_prices", "int_cmed_prices_by_icms"],
            test_behavior=TestBehavior.AFTER_EACH,
        ),
        default_args=DEFAULT_ARGS,
    )

    resolved_month = prepare_cmed_bronze_object()
    bronze_load = load_cmed_to_fabric_bronze(resolved_month)
    bronze_load >> dbt_cmed_scd2
