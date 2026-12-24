"""Monthly CMED catalog ingestion DAG: ANVISA/GCS -> BigQuery Bronze -> Cosmos dbt SCD2."""

import os
import tempfile
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.sdk import DAG, Param, task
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

with DAG(
    dag_id="cmed_catalog_ingestion",
    description=(
        "Ingests monthly ANVISA CMED prices (live download or backfill competence) "
        "into GCS & BigQuery Bronze, then updates SCD Type 2 snapshot and Silver models via Cosmos."
    ),
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 1),
    schedule="@monthly",
    catchup=False,
    max_active_runs=1,
    tags=["cmed", "anvisa", "scd2", "cosmos", "dbt"],
    params={
        "mode": Param(
            default="live",
            type="string",
            enum=["backfill", "live"],
            description=(
                "'backfill' loads an already-staged competence Parquet from GCS; "
                "'live' downloads TA_PRECO_MEDICAMENTO.csv from ANVISA, archives to landing/, "
                "cleans with Polars, and uploads to bronze/."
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
        from cmed_compliance.ingestion.gcs_uploader import (
            bronze_cmed_blob_path,
            landing_cmed_blob_path,
            upload_dataframe_parquet_to_gcs,
            upload_file_to_gcs,
        )

        settings = get_settings()
        bucket = settings.gcp_gcs_bucket or GCP_GCS_BUCKET
        if not bucket:
            raise ValueError("GCP_GCS_BUCKET must be configured in the environment.")

        override_month = (params.get("reference_month") or "").strip()
        fallback_month = (
            logical_date.strftime("%Y-%m")
            if logical_date is not None
            else datetime.now().strftime("%Y-%m")
        )
        mode = params.get("mode", "backfill")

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
                bronze_blob = bronze_cmed_blob_path(reference_month)

                upload_file_to_gcs(
                    local_path=csv_path,
                    bucket_name=bucket,
                    blob_path=landing_cmed_blob_path(reference_month),
                    project_id=settings.gcp_project_id or None,
                    content_type="text/csv",
                )
                cleaned_df = clean_cmed_csv(csv_path, reference_month=reference_month)
                upload_dataframe_parquet_to_gcs(
                    df=cleaned_df,
                    bucket_name=bucket,
                    blob_path=bronze_blob,
                    project_id=settings.gcp_project_id or None,
                )
            return bronze_blob

        reference_month = override_month or fallback_month
        parse_reference_month(reference_month)
        return bronze_cmed_blob_path(reference_month)

    bronze_blob_path = prepare_cmed_bronze_object()

    load_cmed_to_bigquery_bronze = GCSToBigQueryOperator(
        task_id="load_cmed_to_bigquery_bronze",
        bucket=GCP_GCS_BUCKET,
        source_objects=[bronze_blob_path],
        destination_project_dataset_table=f"{GCP_PROJECT_ID}.{BQ_DATASET_BRONZE}.raw_cmed_prices",
        source_format="PARQUET",
        write_disposition="WRITE_TRUNCATE",
        create_disposition="CREATE_IF_NEEDED",
        location=BQ_LOCATION,
        gcp_conn_id="google_cloud_default",
    )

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

    bronze_blob_path >> load_cmed_to_bigquery_bronze >> dbt_cmed_scd2
