# Google Cloud Platform (GCP) Setup Guide

This guide walks through the minimal **Google Cloud Platform** setup required to run the **Pharma Price Compliance Audit** pipeline locally with **minimal/zero cost** and **least-privilege IAM**.

All cloud resources (GCS bucket and BigQuery datasets) must be provisioned in the same region: **`southamerica-east1` (São Paulo)**.

---

## 1. Prerequisites

- Active GCP account and project.
- Enabled APIs (typically enabled by default):
  - **Cloud Storage API**
  - **BigQuery API**
  - **BigQuery Storage API** *(required by dbt v2)*

---

## 2. Create the Cloud Storage Bucket (`southamerica-east1`)

1. Open [Google Cloud Console](https://console.cloud.google.com/) → **Cloud Storage → Buckets → Create**.
2. **Name:** choose a globally unique name (e.g., `pharma-cmed-compliance-yourname`).
3. **Location type:** select **Region** → **`southamerica-east1` (São Paulo)**.
4. **Storage class:** `Standard`.
5. **Access control:** `Uniform` + keep **Enforce public access prevention** enabled.
6. Click **Create**.

Partition layout written automatically by the pipeline:

```text
gs://<YOUR-BUCKET>/
├── landing/cmed/reference_month=YYYY-MM/TA_PRECO_MEDICAMENTO.csv   # Immutable raw ANVISA CSV
├── bronze/cmed/reference_month=YYYY-MM/cmed.parquet                # Cleaned, typed CMED Parquet
└── bronze/sales/sale_date=YYYY-MM-DD/sales.parquet                 # Daily POS sales Parquet partitions
```

---

## 3. Provision a Least-Privilege Service Account

Avoid broad project roles (`Owner` or `Editor`). Grant only the exact roles needed:

### 3.1. BigQuery Roles (Project Scope)

1. Go to **IAM & Admin → Service Accounts → Create Service Account**.
2. Name it (e.g., `sa-cmed-pipeline`) and click **Create and Continue**.
3. Assign these **3 roles**:
   - **`BigQuery Data Editor`** (`roles/bigquery.dataEditor`) — creates/updates pipeline datasets and tables.
   - **`BigQuery Job User`** (`roles/bigquery.jobUser`) — runs BigQuery load jobs and dbt queries.
   - **`BigQuery Read Session User`** (`roles/bigquery.readSessionUser`) — required by **dbt v2** for the BigQuery Storage Read API.
4. Click **Done**.

### 3.2. Cloud Storage Role (Bucket Scope Only)

1. Navigate to **Cloud Storage → Buckets → select your bucket → Permissions → Grant Access**.
2. **New principals:** paste the Service Account email (`sa-cmed-pipeline@<YOUR-PROJECT-ID>.iam.gserviceaccount.com`).
3. **Role:** **`Storage Object User`** (`roles/storage.objectUser`).
4. Click **Save**.

---

## 4. Download the JSON Key & Configure `.env`

1. Under **IAM & Admin → Service Accounts**, open `sa-cmed-pipeline` → **Keys → Add Key → Create new key → JSON**.
2. Create a `secrets/` directory at the repository root and save the downloaded file as:
   ```text
   secrets/gcp-sa.json
   ```
   > **Security:** both `secrets/` and `.env` are ignored in `.gitignore` and must never be committed. Docker Compose mounts the key as a **read-only (`:ro`)** volume.

3. Copy `.env.example` to `.env` at the repository root and fill in your project and bucket values:

```env
GCP_PROJECT_ID=your-gcp-project-id
GCP_GCS_BUCKET=your-cmed-compliance-bucket
BQ_LOCATION=southamerica-east1
GOOGLE_APPLICATION_CREDENTIALS=secrets/gcp-sa.json

BQ_DATASET_BRONZE=bronze_cmed
BQ_DATASET_SNAPSHOTS=snapshots_cmed
BQ_DATASET_SILVER=silver_cmed
BQ_DATASET_GOLD=gold_cmed
BQ_DATASET_AUDIT=audit_cmed

CMED_ANVISA_URL=https://dados.anvisa.gov.br/dados/TA_PRECO_MEDICAMENTO.csv
SIMULATION_SEED=42
AIRFLOW_UID=50000
```

---

## 5. Verify Local Connectivity

After installing dependencies (`uv sync --all-extras`), verify BigQuery connectivity:

```powershell
uv run --env-file .env dbt debug --project-dir dbt_project --profiles-dir dbt_project
```

The command should succeed with zero errors against target `dev` in `southamerica-east1`.

---

## Security Note (Local Portfolio vs. Production/Enterprise)

This local portfolio setup uses a static Service Account JSON key mounted `:ro` for straightforward Docker Compose onboarding. In enterprise environments (where Organization Policies often enforce `iam.disableServiceAccountKeyCreation`), Google Cloud's recommended local authentication pattern is **Application Default Credentials (ADC) with Service Account Impersonation** (`gcloud auth application-default login --impersonate-service-account=...`), which eliminates static private keys on disk and issues short-lived (~1 hour) tokens audited per human identity in Cloud Audit Logs.
