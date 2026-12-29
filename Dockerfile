FROM apache/airflow:3.4.1-python3.12

USER root

# Install Microsoft ODBC Driver 18 for SQL Server (required by pyodbc and dbt-fabric)
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl gnupg2 unixodbc-dev \
    && curl -fsSL https://packages.microsoft.com/keys/microsoft.asc \
        | gpg --dearmor -o /usr/share/keyrings/microsoft-prod.gpg \
    && echo "deb [arch=amd64,arm64 signed-by=/usr/share/keyrings/microsoft-prod.gpg] https://packages.microsoft.com/debian/12/prod bookworm main" \
        > /etc/apt/sources.list.d/mssql-release.list \
    && apt-get update \
    && ACCEPT_EULA=Y apt-get install -y --no-install-recommends msodbcsql18 \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Install Astronomer Cosmos (Airflow 3 compatible) and Azure/Fabric ingestion dependencies
RUN pip install --no-cache-dir \
    "astronomer-cosmos>=1.16.0" \
    "azure-identity>=1.19.0" \
    "azure-storage-file-datalake>=12.18.0" \
    "pyodbc>=5.2.0" \
    "polars>=1.20.0" \
    "pydantic-settings>=2.7.0" \
    "httpx>=0.28.0"

# Install local cmed_compliance package in editable mode (src/ is bind-mounted in compose)
WORKDIR /opt/airflow/app
COPY --chown=airflow:root pyproject.toml README.md /opt/airflow/app/
COPY --chown=airflow:root src /opt/airflow/app/src
RUN pip install --no-cache-dir --no-deps -e /opt/airflow/app

# Install dbt-fabric in an isolated virtualenv (Astronomer Cosmos best practice
# to avoid dependency conflicts between Airflow 3 and dbt).
RUN python -m venv /opt/airflow/dbt_venv \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir "dbt-fabric>=1.9.0"

ENV DBT_EXECUTABLE_PATH=/opt/airflow/dbt_venv/bin/dbt
WORKDIR /opt/airflow
