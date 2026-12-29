> 🇧🇷 [Leia em Português](README.pt.md) | ☁️ **Branch:** `azure-fabric` (Microsoft Fabric variant — see `main` for the GCP BigQuery/GCS variant)

# Pharma Price Compliance Audit (CMED / ANVISA) — Microsoft Fabric & SCD Type 2

End-to-end **Data Engineering** portfolio project auditing whether retail pharmacy branches sold regulated medications above Brazil's official **CMED/ANVISA Maximum Consumer Price (PMC — *Preço Máximo ao Consumidor*)** effective **on the exact date of each sale**, while tracking gross margin against the **Factory Price (PF — *Preço Fábrica*)** across state **ICMS** tax rates — powered by **Microsoft Fabric (OneLake + Data Warehouse)**, **`dbt-fabric`**, and **Apache Airflow 3.4.1 + Astronomer Cosmos**.

---

## Business Problem

In Brazil, **CMED/ANVISA** sets legal retail price ceilings (**PMC**) for medications, varying by each state's **ICMS** tax rate. Because the CMED catalog changes over time — most notably during the **annual April 1st price adjustment** and monthly catalog revisions (price updates and discontinued presentations) — joining historical POS sales only against the *latest* price table produces **false negatives and false positives** (e.g., an illegal March sale appearing compliant when compared against April's adjusted ceiling).

This pipeline solves that problem using **SCD Type 2 (`dbt snapshot`)** and **point-in-time joins** in T-SQL on **Microsoft Fabric Data Warehouse**.

### Covered States & ICMS Rates

| State (UF) | ICMS Tax Rate | Applicable CMED Columns |
|---|---|---|
| **SC** | `17%` | `pf_17`, `pmc_17` |
| **SP** | `18%` | `pf_18`, `pmc_18` |
| **RJ** | `20%` | `pf_20`, `pmc_20` |
| **MA** | `22%` | `pf_22`, `pmc_22` |

---

## Architecture & Tech Stack

| Layer | Technology | Role in Pipeline |
|---|---|---|
| **Language & Packaging** | Python `3.12` + `uv` | Fast, deterministic dependency management |
| **Edge Ingestion** | `polars` + `httpx` + `pydantic` | Streaming download of ANVISA's official CSV (`utf-8-sig`), edge cleaning/typing, deterministic simulation, and native Parquet output |
| **Data Lake (OneLake)** | Microsoft Fabric Lakehouse (`Files/`) via ADLS Gen2 API | Clear separation between immutable **`Files/landing/`** (raw CSV) and typed, partitioned **`Files/bronze/`** (Parquet) zones |
| **Data Warehouse** | Microsoft Fabric Data Warehouse (T-SQL) | 5 dedicated schemas: `bronze_cmed`, `snapshots_cmed`, `silver_cmed`, `gold_cmed`, and `audit_cmed`, loaded via native `COPY INTO` |
| **Transformation & Quality** | **`dbt-fabric`** (T-SQL + ODBC Driver 18) | `dbt snapshot` (SCD Type 2), Silver/Gold layers, structural tests, compliance audit via `store_failures` into `audit_cmed`, and `dbt docs` |
| **Orchestration** | **Apache Airflow `3.4.1`** (local Docker) + **Astronomer Cosmos** | `LocalExecutor`, OneLake `@task.sensor`, idempotent `COPY INTO` loads, and granular dbt model/test expansion via `DbtTaskGroup` |
| **Authentication** | Microsoft Entra ID (Service Principal) | Unified `AZURE_TENANT_ID` / `AZURE_CLIENT_ID` / `AZURE_CLIENT_SECRET` auth for OneLake, `pyodbc`, and `dbt-fabric` |
| **Code Quality & Tests** | `pytest` + `ruff` | Python unit tests, Airflow DAG integrity tests, and linting/formatting |

### Key Architectural Decisions

- **Immutable Landing + Typed Bronze in OneLake:** ANVISA's raw CSV (`TA_PRECO_MEDICAMENTO.csv`) contains warehouse-incompatible headers (accents, `%`, spaces) and Brazilian decimal formatting (`27,44`). The pipeline archives the untouched CSV under `Files/landing/cmed/` for auditability/reprocessing and writes typed, columnar Parquet files under `Files/bronze/` for high-throughput `COPY INTO` loading.
- **Live Source Ingestion + Deterministic Backfill:** the monthly DAG supports **`live`** mode (downloading directly from ANVISA and deriving `reference_month` from the HTTP **`Last-Modified`** header) and **`backfill`** mode, which uses ANVISA's real CSV as M1 (`2026-03`) and deterministically (`seed=42`) simulates April's annual adjustment (`2026-04`, `+4.5%` + ~2% discontinued EANs) and May's revision (`2026-05`, upward and downward adjustments) so SCD Type 2 behavior can be demonstrated immediately.
- **Isolated `dbt-fabric` Virtualenv + ODBC Driver 18 in Docker:** inside the `Dockerfile` (`apache/airflow:3.4.1-python3.12`), Microsoft ODBC Driver 18 (`msodbcsql18`) is installed at the OS layer while `dbt-fabric` lives in `/opt/airflow/dbt_venv` and is invoked by Astronomer Cosmos via `ExecutionMode.LOCAL` + `InvocationMode.SUBPROCESS`, preventing dependency conflicts with Airflow 3.
- **Compliance Audits as Persisted Tests (`store_failures`):** business compliance assertions (`assert_no_sales_above_pmc` and `assert_no_discontinued_ean_sales`) run with `severity: warn` and `store_failures: true` targeting `audit_cmed` — capturing and persisting every non-compliant transaction without breaking the analytical pipeline.
- **Least-Privilege Fabric Access:** Entra ID Service Principal assigned only `Contributor` on the target Fabric Workspace (see [FABRIC_SETUP.md](FABRIC_SETUP.md) for the full setup guide).

---

## Orchestration (Airflow 3.4.1 + Astronomer Cosmos)

### 1. Monthly DAG — `cmed_catalog_ingestion`

Ingests the monthly CMED competence (`live` download from ANVISA using `Last-Modified`, or `backfill`), loads the current snapshot into Fabric Warehouse Bronze via `COPY INTO`, and updates SCD Type 2 history + Silver models via Astronomer Cosmos.

```mermaid
flowchart LR
    A["prepare_cmed_bronze_object (Python / Polars -> OneLake)"] --> B["load_cmed_to_fabric_bronze (TRUNCATE + COPY INTO)"]
    subgraph Cosmos ["DbtTaskGroup: dbt_cmed_scd2 (Astronomer Cosmos + dbt-fabric)"]
        C["snp_cmed_prices (SCD Type 2 Snapshot)"] --> D["stg_cmed_prices (Silver View)"]
        D --> E["int_cmed_prices_by_icms (Unpivot 17/18/20/22%)"]
    end
    B --> C
```

### 2. Daily DAG — `pos_sales_compliance_daily`

Waits for the daily POS sales Parquet in OneLake, performs an idempotent **DELETE + COPY INTO** load by `sale_date` into Fabric Warehouse Bronze, and runs point-in-time Gold compliance models + persisted audit tests into `audit_cmed`.

```mermaid
flowchart LR
    S["wait_for_daily_sales_file (OneLake @task.sensor)"] --> L["load_daily_sales_to_fabric_bronze (DELETE + COPY INTO)"]
    subgraph Cosmos ["DbtTaskGroup: dbt_sales_compliance (Astronomer Cosmos + dbt-fabric)"]
        M1["stg_pos_sales (Silver View)"] --> M2["fct_sales_price_compliance (Point-in-Time Join)"]
        M2 --> M3["mart_compliance_summary_by_store (Gold Mart)"]
        M2 --> T1["assert_no_sales_above_pmc (store_failures -> audit_cmed)"]
        M2 --> T2["assert_no_discontinued_ean_sales (store_failures -> audit_cmed)"]
    end
    L --> M1
```

---

## Repository Structure

```text
pharma-price-compliance/
├── README.md                               # Main project documentation (English)
├── README.pt.md                            # Portuguese documentation
├── FABRIC_SETUP.md                         # Step-by-step Microsoft Fabric, Entra ID, ODBC 18, and .env guide
├── pyproject.toml                          # Python 3.12 dependencies (uv), Ruff, and Pytest config
├── Dockerfile                              # apache/airflow:3.4.1-python3.12 + msodbcsql18 + Cosmos + dbt-fabric venv
├── docker-compose.yml                      # Local Airflow 3 stack (Postgres, API server, Scheduler, DAG Processor)
├── .env.example                            # Environment variable template (AZURE_* and FABRIC_*)
├── src/cmed_compliance/
│   ├── config.py                           # Typed settings via pydantic-settings
│   ├── schemas.py                          # STATE_ICMS_RATE mapping and Polars schema contracts
│   ├── cli.py                              # CLI: fetch-cmed, generate-all, upload-onelake
│   └── ingestion/
│       ├── cmed_fetcher.py                 # Streaming ANVISA HTTP fetcher (Last-Modified + local fallback)
│       ├── cmed_cleaner.py                 # Vectorized edge cleaner using Polars
│       ├── cmed_simulator.py               # Deterministic monthly CMED competence simulator (SCD2)
│       ├── sales_simulator.py              # Deterministic daily POS sales simulator with anomalies
│       ├── onelake_uploader.py             # OneLake ADLS Gen2 uploader (Files/landing/ CSV + Files/bronze/ Parquet)
│       └── fabric_warehouse_loader.py      # pyodbc + Entra ID token + native OneLake COPY INTO loader
├── dags/
│   ├── common/cosmos_config.py             # Shared Astronomer Cosmos + dbt-fabric configuration
│   ├── cmed_catalog_ingestion.py           # Monthly CMED DAG
│   └── pos_sales_compliance_daily.py       # Daily POS sales & compliance audit DAG
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml                        # dbt-fabric ServicePrincipal profile driven by env_var
│   ├── macros/generate_schema_name.sql     # Exact schema routing macro
│   ├── snapshots/snp_cmed_prices.sql       # SCD Type 2 snapshot (T-SQL timestamp + hard_deletes='invalidate')
│   ├── models/
│   │   ├── overview.md                     # Custom dbt docs landing page
│   │   ├── bronze/sources.yml              # 100% documented Bronze sources
│   │   ├── silver/                         # stg_cmed_prices, stg_pos_sales, int_cmed_prices_by_icms (T-SQL)
│   │   └── gold/                           # dim_medication_history, fct_sales_price_compliance, mart_compliance_summary_by_store (T-SQL)
│   └── tests/                              # assert_no_sales_above_pmc, assert_no_discontinued_ean_sales
└── tests/
    ├── unit/                               # Python unit tests (cleaner, fetcher, simulators, OneLake, Fabric loader, config)
    └── dags/test_dag_integrity.py          # Static AST contract and DagBag integrity tests
```

---

## Quickstart (Reproduce from Scratch)

### 1. Configure Microsoft Fabric, Entra ID & `.env`
Follow **[FABRIC_SETUP.md](FABRIC_SETUP.md)** to create the Fabric Workspace, Lakehouse, Data Warehouse, Entra ID Service Principal (`Contributor`), install ODBC Driver 18, and fill in `.env`.

### 2. Install Dependencies & Run Local Checks

```powershell
uv sync --all-extras
uv run ruff check src tests dags
uv run pytest -v
```

### 3. Fetch Official ANVISA CSV, Generate Backfill (Mar–May 2026), and Upload to OneLake

```powershell
uv run python -m cmed_compliance.cli fetch-cmed --output data/raw/TA_PRECO_MEDICAMENTO.csv
uv run python -m cmed_compliance.cli generate-all --source-csv data/raw/TA_PRECO_MEDICAMENTO.csv --months 2026-03 2026-04 2026-05 --seed 42
uv run --env-file .env python -m cmed_compliance.cli upload-onelake
```

### 4. Start Apache Airflow 3.4.1 via Docker

```powershell
docker compose build
docker compose up -d
docker compose ps
```

Open the Airflow UI at **http://localhost:8080**:
1. Unpause **`cmed_catalog_ingestion`** and trigger sequentially with `{"mode": "backfill", "reference_month": "2026-03"}`, then `"2026-04"`, then `"2026-05"` to populate the SCD Type 2 history in Fabric Warehouse (or trigger with `{"mode": "live"}` to ingest directly from ANVISA using HTTP `Last-Modified`).
2. Unpause **`pos_sales_compliance_daily`** and trigger with `{"sale_date": "2026-04-15"}` (or any date from `2026-03-01` through `2026-05-31`).

### 5. Run `dbt-fabric` Directly & Browse `dbt docs`

```powershell
uv run --env-file .env dbt debug --project-dir dbt_project --profiles-dir dbt_project
uv run --env-file .env dbt test --store-failures --project-dir dbt_project --profiles-dir dbt_project
uv run --env-file .env dbt docs generate --project-dir dbt_project --profiles-dir dbt_project
uv run --env-file .env dbt docs serve --project-dir dbt_project --profiles-dir dbt_project
```

---

## Expected Audit Outputs (Backfill `--seed 42`)

- **`snapshots_cmed.snp_cmed_prices`:** preserves 3 monthly CMED historical versions (~26.5k real ANVISA EANs) and automatically closes validity (`dbt_valid_to`) for ~442 EANs discontinued between March and April.
- **`gold_cmed.fct_sales_price_compliance`:** fact table applying the exact PMC and PF effective on the sale date and branch ICMS rate (`SC` 17%, `SP` 18%, `RJ` 20%, `MA` 22%) via T-SQL point-in-time join with zero row fan-out (`sale_id` unique).
- **`audit_cmed.assert_no_sales_above_pmc` & `audit_cmed.assert_no_discontinued_ean_sales`:** persist every violating POS transaction (including `total_overcharge_amount`) ready for compliance investigation.
