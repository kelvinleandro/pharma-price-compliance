FROM apache/airflow:3.4.1-python3.12

USER airflow

# Install Google Cloud provider, Astronomer Cosmos (Airflow 3 compatible),
# and lightweight Python dependencies used by our ingestion package.
RUN pip install --no-cache-dir \
    "apache-airflow-providers-google>=15.0.0" \
    "astronomer-cosmos>=1.16.0" \
    "polars>=1.20.0" \
    "pydantic-settings>=2.7.0" \
    "httpx>=0.28.0"

# Install local cmed_compliance package in editable mode (src/ is bind-mounted in compose)
WORKDIR /opt/airflow/app
COPY --chown=airflow:root pyproject.toml README.md /opt/airflow/app/
COPY --chown=airflow:root src /opt/airflow/app/src
RUN pip install --no-cache-dir --no-deps -e /opt/airflow/app

# Install dbt v2 (unified engine with BigQuery bundled) in an isolated virtualenv
# (Astronomer Cosmos best practice to avoid dependency conflicts with Airflow).
RUN python -m venv /opt/airflow/dbt_venv \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt>=2.0.0"

ENV DBT_EXECUTABLE_PATH=/opt/airflow/dbt_venv/bin/dbt
WORKDIR /opt/airflow
