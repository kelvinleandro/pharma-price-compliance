"""Daily POS sales compliance DAG: OneLake Sensor -> Fabric Bronze COPY INTO -> Cosmos Gold."""

from datetime import date, datetime, timedelta

from airflow.sdk import DAG, Param, PokeReturnValue, task
from common.cosmos_config import get_execution_config, get_profile_config, get_project_config
from cosmos import DbtTaskGroup, LoadMode, RenderConfig, TestBehavior

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="pos_sales_compliance_daily",
    description=(
        "Waits for daily POS sales Parquet in OneLake, loads the day's partition idempotently "
        "into Fabric Data Warehouse Bronze via COPY INTO, and runs Silver/Gold compliance "
        "models + audit tests via Astronomer Cosmos."
    ),
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 3, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["pos", "sales", "compliance", "fabric", "cosmos", "dbt"],
    params={
        "sale_date": Param(
            default=None,
            type=["null", "string"],
            description=(
                "Optional sale_date override in YYYY-MM-DD format (e.g., 2026-04-15). "
                "Defaults to the DAG run's logical date ({{ ds }})."
            ),
        ),
    },
) as dag:

    @task.sensor(
        task_id="wait_for_daily_sales_file",
        poke_interval=30,
        timeout=300,
        mode="reschedule",
    )
    def wait_for_daily_sales_file(
        params: dict[str, str | None],
        ds: str = "",
    ) -> PokeReturnValue:
        """Check whether the daily POS sales Parquet partition exists in OneLake."""
        from cmed_compliance.config import get_settings
        from cmed_compliance.ingestion.onelake_uploader import (
            bronze_sales_relative_path,
            onelake_file_exists,
        )

        settings = get_settings()
        raw_date = (params.get("sale_date") or "").strip() or ds
        target_date = date.fromisoformat(raw_date)
        rel_path = bronze_sales_relative_path(target_date)

        exists = onelake_file_exists(
            workspace_name=settings.fabric_workspace_name,
            lakehouse_name=settings.fabric_lakehouse_name,
            relative_path=rel_path,
            tenant_id=settings.azure_tenant_id or None,
            client_id=settings.azure_client_id or None,
            client_secret=settings.azure_client_secret or None,
        )
        return PokeReturnValue(is_done=exists, xcom_value=target_date.isoformat())

    @task(task_id="load_daily_sales_to_fabric_bronze")
    def load_daily_sales_to_fabric_bronze(sale_date_iso: str) -> str:
        """Idempotently reload one sale_date partition into Fabric Warehouse via DELETE + COPY."""
        from cmed_compliance.config import get_settings
        from cmed_compliance.ingestion.fabric_warehouse_loader import (
            connect_fabric_warehouse,
            load_daily_sales_to_bronze,
        )

        settings = get_settings()
        target_date = date.fromisoformat(sale_date_iso)
        conn = connect_fabric_warehouse(
            server=settings.fabric_warehouse_server,
            database=settings.fabric_warehouse_db,
            driver=settings.fabric_odbc_driver,
            tenant_id=settings.azure_tenant_id or None,
            client_id=settings.azure_client_id or None,
            client_secret=settings.azure_client_secret or None,
        )
        try:
            return load_daily_sales_to_bronze(
                connection=conn,
                workspace_name=settings.fabric_workspace_name,
                lakehouse_name=settings.fabric_lakehouse_name,
                sale_date=target_date,
                bronze_schema=settings.fabric_schema_bronze,
            )
        finally:
            conn.close()

    dbt_sales_compliance = DbtTaskGroup(
        group_id="dbt_sales_compliance",
        project_config=get_project_config(),
        profile_config=get_profile_config(),
        execution_config=get_execution_config(),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            select=[
                "stg_pos_sales",
                "fct_sales_price_compliance",
                "mart_compliance_summary_by_store",
            ],
            test_behavior=TestBehavior.AFTER_EACH,
        ),
        default_args=DEFAULT_ARGS,
    )

    resolved_sale_date = wait_for_daily_sales_file()
    bronze_load = load_daily_sales_to_fabric_bronze(resolved_sale_date)
    bronze_load >> dbt_sales_compliance
