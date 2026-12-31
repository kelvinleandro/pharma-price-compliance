> 🇧🇷 [Leia em Português](README.pt.md)
>
> ☁️ **Looking for the Microsoft Fabric implementation?** Check out the [`azure-fabric`](https://github.com/kelvinleandro/pharma-price-compliance/tree/azure-fabric) branch (OneLake + Fabric Data Warehouse + `dbt-fabric`).

# Pharma Price Compliance Audit (CMED / ANVISA) — SCD Type 2

End-to-end **Data Engineering** portfolio project auditing whether retail pharmacy branches sold regulated medications above Brazil's official **CMED/ANVISA Maximum Consumer Price (PMC — *Preço Máximo ao Consumidor*)** effective **on the exact date of each sale**, while tracking gross margin against the **Factory Price (PF — *Preço Fábrica*)** across state **ICMS** tax rates.

---

## Business Problem

In Brazil, **CMED/ANVISA** sets legal retail price ceilings (**PMC**) for medications, varying by each state's **ICMS** tax rate. Because the CMED catalog changes over time — most notably during the **annual April 1st price adjustment** and monthly catalog revisions (price updates and discontinued presentations) — joining historical POS sales only against the *latest* price table produces **false negatives and false positives** (e.g., an illegal March sale appearing compliant when compared against April's adjusted ceiling).

This pipeline solves that problem using **SCD Type 2 (`dbt snapshot`)** and **point-in-time joins** in BigQuery.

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
| **Data Lake (GCS)** | Google Cloud Storage (`southamerica-east1`) | Clear separation between immutable **`landing/`** (raw CSV) and typed, partitioned **`bronze/`** (Parquet) zones |
| **Data Warehouse** | Google BigQuery (`southamerica-east1`) | 5 dedicated datasets: `bronze_cmed`, `snapshots_cmed`, `silver_cmed`, `gold_cmed`, and `audit_cmed` |
| **Transformation & Quality** | **`dbt` v2 (`dbt>=2.0.0`)** | `dbt snapshot` (SCD Type 2), Silver/Gold layers, structural tests, compliance audit via `store_failures` into `audit_cmed`, and `dbt docs` |
| **Orchestration** | **Apache Airflow `3.4.1`** (local Docker) + **Astronomer Cosmos** | `LocalExecutor`, `GCSObjectExistenceSensor`, idempotent loads, and granular dbt model/test expansion via `DbtTaskGroup` |
| **Code Quality & Tests** | `pytest` + `ruff` | Python unit tests, Airflow DAG integrity tests, and linting/formatting |

### Key Architectural Decisions

- **Immutable Landing + Typed Bronze in GCS:** ANVISA's raw CSV (`TA_PRECO_MEDICAMENTO.csv`) contains BigQuery-incompatible headers (accents, `%`, spaces) and Brazilian decimal formatting (`27,44`). The pipeline archives the untouched CSV under `landing/cmed/` for auditability/reprocessing and writes typed, columnar Parquet files under `bronze/` for efficient BigQuery loading.
- **Live Source Ingestion + Deterministic Backfill:** the monthly DAG supports **`live`** mode (downloading directly from ANVISA and deriving `reference_month` from the HTTP **`Last-Modified`** header) and **`backfill`** mode, which uses ANVISA's real CSV as M1 (`2026-03`) and deterministically (`seed=42`) simulates April's annual adjustment (`2026-04`, `+4.5%` + ~2% discontinued EANs) and May's revision (`2026-05`, upward and downward adjustments) so SCD Type 2 behavior can be demonstrated immediately.
- **Isolated `dbt v2` Virtualenv in Docker:** inside the `Dockerfile` (`apache/airflow:3.4.1-python3.12`), `dbt>=2.0.0` is installed in `/opt/airflow/dbt_venv` and invoked by Astronomer Cosmos via `ExecutionMode.LOCAL` + `InvocationMode.SUBPROCESS`, eliminating dependency conflicts with Airflow 3.
- **Compliance Audits as Persisted Tests (`store_failures`):** business compliance assertions (`assert_no_sales_above_pmc` and `assert_no_discontinued_ean_sales`) run with `severity: warn` and `store_failures: true` targeting `audit_cmed` — capturing and persisting every non-compliant transaction without breaking the analytical pipeline.
- **Local GCP Authentication:** least-privilege Service Account JSON mounted read-only (`:ro`) in Docker (see [GCP_SETUP.md](GCP_SETUP.md) for the full IAM guide and security tradeoff note comparing static keys vs. ADC + Service Account Impersonation).

---

## Orchestration (Airflow 3.4.1 + Astronomer Cosmos)

### 1. Monthly DAG — `cmed_catalog_ingestion`

Ingests the monthly CMED competence (`live` download from ANVISA using `Last-Modified`, or `backfill`), loads the current snapshot into Bronze, and updates SCD Type 2 history + Silver models via Astronomer Cosmos.

```mermaid
flowchart LR
    A["prepare_cmed_bronze_object (Python / Polars -> GCS)"] --> B["load_cmed_to_bigquery_bronze (GCSToBigQueryOperator)"]
    subgraph Cosmos ["DbtTaskGroup: dbt_cmed_scd2 (Astronomer Cosmos + dbt v2)"]
        C["snp_cmed_prices (SCD Type 2 Snapshot)"] --> D["stg_cmed_prices (Silver View)"]
        D --> E["int_cmed_prices_by_icms (Unpivot 17/18/20/22%)"]
    end
    B --> C
```

### 2. Daily DAG — `pos_sales_compliance_daily`

Waits for the daily POS sales Parquet in GCS, performs an idempotent **DELETE + APPEND** load by `sale_date` into Bronze, and runs point-in-time Gold compliance models + persisted audit tests into `audit_cmed`.

```mermaid
flowchart LR
    S["wait_for_daily_sales_file (GCSObjectExistenceSensor)"] --> D["delete_existing_sales_partition (BigQuery DELETE)"]
    D --> L["load_daily_sales_to_bronze (GCSToBigQueryOperator APPEND)"]
    subgraph Cosmos ["DbtTaskGroup: dbt_sales_compliance (Astronomer Cosmos + dbt v2)"]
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
├── GCP_SETUP.md                            # Step-by-step GCS, BigQuery, IAM, and .env guide
├── pyproject.toml                          # Python 3.12 dependencies (uv), Ruff, and Pytest config
├── Dockerfile                              # apache/airflow:3.4.1-python3.12 + Cosmos + isolated dbt v2 venv
├── docker-compose.yml                      # Local Airflow 3 stack (Postgres, API server, Scheduler, DAG Processor)
├── .env.example                            # Environment variable template
├── src/cmed_compliance/
│   ├── config.py                           # Typed settings via pydantic-settings
│   ├── schemas.py                          # STATE_ICMS_RATE mapping and Polars schema contracts
│   ├── cli.py                              # CLI: fetch-cmed, generate-all, upload-gcs
│   └── ingestion/
│       ├── cmed_fetcher.py                 # Streaming ANVISA HTTP fetcher (Last-Modified + local fallback)
│       ├── cmed_cleaner.py                 # Vectorized edge cleaner using Polars
│       ├── cmed_simulator.py               # Deterministic monthly CMED competence simulator (SCD2)
│       ├── sales_simulator.py              # Deterministic daily POS sales simulator with anomalies
│       └── gcs_uploader.py                 # Partitioned uploader (landing/ CSV + bronze/ Parquet)
├── dags/
│   ├── common/cosmos_config.py             # Shared Astronomer Cosmos + dbt v2 configuration
│   ├── cmed_catalog_ingestion.py           # Monthly CMED DAG
│   └── pos_sales_compliance_daily.py       # Daily POS sales & compliance audit DAG
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml                        # BigQuery profile driven by env_var (zero hardcoded secrets)
│   ├── macros/generate_schema_name.sql     # Exact dataset routing macro
│   ├── snapshots/snp_cmed_prices.sql       # SCD Type 2 snapshot (timestamp + hard_deletes='invalidate')
│   ├── models/
│   │   ├── overview.md                     # Custom dbt docs landing page
│   │   ├── bronze/sources.yml              # 100% documented Bronze sources
│   │   ├── silver/                         # stg_cmed_prices, stg_pos_sales, int_cmed_prices_by_icms
│   │   └── gold/                           # dim_medication_history, fct_sales_price_compliance, mart_compliance_summary_by_store
│   └── tests/                              # assert_no_sales_above_pmc, assert_no_discontinued_ean_sales
└── tests/
    ├── unit/                               # Python unit tests (cleaner, fetcher, simulators, uploader, config)
    └── dags/test_dag_integrity.py          # Static AST contract and DagBag integrity tests
```

---

## Quickstart (Reproduce from Scratch)

### 1. Configure GCP & `.env`
Follow **[GCP_SETUP.md](GCP_SETUP.md)** to create the GCS bucket in `southamerica-east1`, provision the least-privilege Service Account, save `secrets/gcp-sa.json`, and configure `.env`.

### 2. Install Dependencies & Run Local Checks

```powershell
uv sync --all-extras
uv run ruff check src tests dags
uv run pytest -v
```

### 3. Fetch Official ANVISA CSV, Generate Backfill (Mar–May 2026), and Upload to GCS

```powershell
uv run python -m cmed_compliance.cli fetch-cmed --output data/raw/TA_PRECO_MEDICAMENTO.csv
uv run python -m cmed_compliance.cli generate-all --source-csv data/raw/TA_PRECO_MEDICAMENTO.csv --months 2026-03 2026-04 2026-05 --seed 42
uv run --env-file .env python -m cmed_compliance.cli upload-gcs
```

### 4. Start Apache Airflow 3.4.1 via Docker

```powershell
docker compose build
docker compose up -d
docker compose ps
```

Open the Airflow UI at **http://localhost:8080**:
1. Unpause **`cmed_catalog_ingestion`** and trigger sequentially with `{"mode": "backfill", "reference_month": "2026-03"}`, then `"2026-04"`, then `"2026-05"` to populate the SCD Type 2 history in BigQuery (or trigger with `{"mode": "live"}` to ingest directly from ANVISA using HTTP `Last-Modified`).
2. Unpause **`pos_sales_compliance_daily`** and trigger with `{"sale_date": "2026-04-15"}` (or any date from `2026-03-01` through `2026-05-31`).

### 5. Run `dbt` Directly & Browse `dbt docs`

```powershell
uv run --env-file .env dbt debug --project-dir dbt_project --profiles-dir dbt_project
uv run --env-file .env dbt test --store-failures --project-dir dbt_project --profiles-dir dbt_project
uv run --env-file .env dbt docs generate --project-dir dbt_project --profiles-dir dbt_project
uv run --env-file .env dbt docs serve --project-dir dbt_project --profiles-dir dbt_project
```

---

## Expected Audit Outputs (Backfill `--seed 42`)

- **`snapshots_cmed.snp_cmed_prices`:** preserves 3 monthly CMED historical versions (~26.5k real ANVISA EANs) and automatically closes validity (`dbt_valid_to`) for ~442 EANs discontinued between March and April.
- **`gold_cmed.fct_sales_price_compliance`:** daily-partitioned (`sale_date`) and clustered (`store_state`, `is_above_pmc`, `is_discontinued_ean`) fact table applying the exact PMC and PF effective on the sale date and branch ICMS rate (`SC` 17%, `SP` 18%, `RJ` 20%, `MA` 22%) with zero temporal join fan-out (`sale_id` unique).
- **`audit_cmed.assert_no_sales_above_pmc` & `audit_cmed.assert_no_discontinued_ean_sales`:** persist every violating POS transaction (including `total_overcharge_amount`) ready for compliance investigation.
