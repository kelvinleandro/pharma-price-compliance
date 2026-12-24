"""Daily POS sales compliance DAG: GCS Sensor -> Idempotent BQ Bronze -> Cosmos Gold & Audit."""

import os
from datetime import datetime, timedelta

from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.sdk import DAG, Param
from common.cosmos_config import get_execution_config, get_profile_config, get_project_config
from cosmos import DbtTaskGroup, LoadMode, RenderConfig, TestBehavior

GCP_PROJECT_ID = os.environ.get("GCP_PROJECT_ID", "")
GCP_GCS_BUCKET = os.environ.get("GCP_GCS_BUCKET", "")
BQ_LOCATION = os.environ.get("BQ_LOCATION", "southamerica-east1")
BQ_DATASET_BRONZE = os.environ.get("BQ_DATASET_BRONZE", "bronze_cmed")

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

TARGET_SALE_DATE = "{{ params.sale_date or ds }}"
SALES_BLOB_TEMPLATE = f"bronze/sales/sale_date={TARGET_SALE_DATE}/sales.parquet"
RAW_SALES_TABLE = f"{GCP_PROJECT_ID}.{BQ_DATASET_BRONZE}.raw_pos_sales"

with DAG(
    dag_id="pos_sales_compliance_daily",
    description=(
        "Waits for daily POS sales Parquet in GCS, loads the day's partition idempotently "
        "into BigQuery Bronze, and runs Silver/Gold compliance models + audit tests via Cosmos."
    ),
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 3, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["pos", "sales", "compliance", "cosmos", "dbt"],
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
    wait_for_daily_sales_file = GCSObjectExistenceSensor(
        task_id="wait_for_daily_sales_file",
        bucket=GCP_GCS_BUCKET,
        object=SALES_BLOB_TEMPLATE,
        google_cloud_conn_id="google_cloud_default",
        poke_interval=30,
        timeout=300,
        mode="reschedule",
    )

    delete_existing_sales_partition = BigQueryInsertJobOperator(
        task_id="delete_existing_sales_partition",
        gcp_conn_id="google_cloud_default",
        location=BQ_LOCATION,
        configuration={
            "query": {
                "query": f"""
                    CREATE TABLE IF NOT EXISTS `{RAW_SALES_TABLE}` (
                        sale_id STRING,
                        sale_timestamp TIMESTAMP,
                        sale_date DATE,
                        store_id STRING,
                        store_state STRING,
                        icms_rate INT64,
                        ean STRING,
                        quantity INT64,
                        unit_sale_price FLOAT64
                    );
                    DELETE FROM `{RAW_SALES_TABLE}`
                    WHERE sale_date = DATE('{TARGET_SALE_DATE}');
                """,
                "useLegacySql": False,
            }
        },
    )

    load_daily_sales_to_bronze = GCSToBigQueryOperator(
        task_id="load_daily_sales_to_bronze",
        bucket=GCP_GCS_BUCKET,
        source_objects=[SALES_BLOB_TEMPLATE],
        destination_project_dataset_table=RAW_SALES_TABLE,
        source_format="PARQUET",
        write_disposition="WRITE_APPEND",
        create_disposition="CREATE_IF_NEEDED",
        location=BQ_LOCATION,
        gcp_conn_id="google_cloud_default",
    )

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

    (
        wait_for_daily_sales_file
        >> delete_existing_sales_partition
        >> load_daily_sales_to_bronze
        >> dbt_sales_compliance
    )
