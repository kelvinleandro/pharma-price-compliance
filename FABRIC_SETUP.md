# Microsoft Fabric Setup Guide

This guide walks through the **Microsoft Fabric** and **Microsoft Entra ID** setup required to run the `azure-fabric` variant of the **Pharma Price Compliance Audit** pipeline locally using **OneLake**, **Fabric Data Warehouse**, **`dbt-fabric`**, and **Apache Airflow 3.4.1**.

---

## 1. Prerequisites

- An active **Microsoft Fabric** capacity (60-day free Trial or F2+ capacity).
- Permission to create a **Fabric Workspace**, **Lakehouse**, and **Data Warehouse**.
- Permission in **Microsoft Entra ID** to register an App Registration (Service Principal) and a Fabric Tenant Admin able to enable Service Principal API access.
- **Microsoft ODBC Driver 18 for SQL Server** installed on your local machine (required by `pyodbc` and `dbt-fabric`):
  - Windows: download and install *Microsoft ODBC Driver 18 for SQL Server* from Microsoft Learn (or via `winget install Microsoft.msodbcsql.18`).
  - Docker/Linux: installed automatically by this repository's `Dockerfile`.

---

## 2. Create Workspace, Lakehouse, and Data Warehouse in Fabric

1. Open [app.fabric.microsoft.com](https://app.fabric.microsoft.com/) and create a new **Workspace** attached to your Fabric capacity (e.g., `pharma-price-compliance`).
2. Inside the Workspace, create a **Lakehouse** (e.g., `lh_cmed_compliance`).
   - OneLake automatically exposes its `Files/` section over the ADLS Gen2 endpoint:
     ```text
     https://onelake.dfs.fabric.microsoft.com/<WORKSPACE_NAME>/<LAKEHOUSE_NAME>.Lakehouse/Files/
     ├── landing/cmed/reference_month=YYYY-MM/TA_PRECO_MEDICAMENTO.csv   # Immutable raw ANVISA CSV
     ├── bronze/cmed/reference_month=YYYY-MM/cmed.parquet                # Cleaned, typed CMED Parquet
     └── bronze/sales/sale_date=YYYY-MM-DD/sales.parquet                 # Daily POS sales Parquet partitions
     ```
3. Inside the same Workspace, create a **Data Warehouse** (e.g., `wh_cmed_compliance`).
   - Open the Warehouse **Settings → SQL endpoint** and copy the **SQL connection string** (`<id>.datawarehouse.fabric.microsoft.com`).
   - The pipeline will manage 5 schemas inside this Warehouse: `bronze_cmed`, `snapshots_cmed`, `silver_cmed`, `gold_cmed`, and `audit_cmed`.
4. **Create a Workspace Identity (required for `COPY INTO` from OneLake):**
   - Open your Fabric Workspace → **Workspace settings → Workspace identity → + Workspace identity**.
   - Grant that newly created Workspace Identity the **`Contributor`** role in **Manage access** of the same workspace so `COPY INTO ... WITH (CREDENTIAL = (IDENTITY = 'Workspace Identity'))` can read OneLake Parquet files securely.
   - Copy the **Workspace GUID** (`FABRIC_WORKSPACE_ID`) and **Lakehouse GUID** (`FABRIC_LAKEHOUSE_ID`) from the browser URL when opening your Lakehouse:
     `https://app.fabric.microsoft.com/groups/<FABRIC_WORKSPACE_ID>/lakehouses/<FABRIC_LAKEHOUSE_ID>`

---

## 3. Provision a Microsoft Entra ID Service Principal

1. Go to [Azure Portal](https://portal.azure.com/) → **Microsoft Entra ID → App registrations → New registration**.
2. Name it (e.g., `sp-pharma-cmed-pipeline`), keep **Accounts in this organizational directory only**, and click **Register**.
3. Copy the **Application (client) ID** (`AZURE_CLIENT_ID`) and **Directory (tenant) ID** (`AZURE_TENANT_ID`).
4. Go to **Certificates & secrets → New client secret**, create a secret, and copy its **Value** (`AZURE_CLIENT_SECRET`).
5. **Enable Service Principals in Fabric Tenant Settings:**
   - In Microsoft Fabric → **Settings (gear icon) → Admin portal → Tenant settings → Developer settings**.
   - Enable **`Service principals can use Fabric APIs`** (and optionally scope it to a security group containing your Service Principal).
6. **Grant Workspace Access (Least Privilege):**
   - Open your Fabric Workspace → **Manage access → + Add people or groups**.
   - Search for `sp-pharma-cmed-pipeline` and assign the **`Contributor`** role (grants read/write access to OneLake files and the Fabric Data Warehouse without Workspace Admin privileges).

---

## 4. Configure `.env`

Copy `.env.example` to `.env` at the repository root and fill in your values:

```env
AZURE_TENANT_ID=your-azure-tenant-id
AZURE_CLIENT_ID=your-service-principal-client-id
AZURE_CLIENT_SECRET=your-service-principal-client-secret

FABRIC_WORKSPACE_NAME=pharma-price-compliance
FABRIC_WORKSPACE_ID=your-fabric-workspace-guid
FABRIC_LAKEHOUSE_NAME=lh_cmed_compliance
FABRIC_LAKEHOUSE_ID=your-fabric-lakehouse-guid
FABRIC_WAREHOUSE_SERVER=your-endpoint.datawarehouse.fabric.microsoft.com
FABRIC_WAREHOUSE_DB=wh_cmed_compliance
FABRIC_ODBC_DRIVER="ODBC Driver 18 for SQL Server"

FABRIC_SCHEMA_BRONZE=bronze_cmed
FABRIC_SCHEMA_SNAPSHOTS=snapshots_cmed
FABRIC_SCHEMA_SILVER=silver_cmed
FABRIC_SCHEMA_GOLD=gold_cmed
FABRIC_SCHEMA_AUDIT=audit_cmed

CMED_ANVISA_URL=https://dados.anvisa.gov.br/dados/TA_PRECO_MEDICAMENTO.csv
SIMULATION_SEED=42
AIRFLOW_UID=50000
```

> **Security:** `.env` is ignored by `.gitignore` and must never be committed.

---

## 5. Verify Local Connectivity

Once Phase 3 (`profiles.yml` for `dbt-fabric`) is in place, verify connectivity from your terminal:

```powershell
uv run --env-file .env dbt debug --project-dir dbt_project --profiles-dir dbt_project
```

The command should pass all checks against your Fabric Data Warehouse using `ODBC Driver 18 for SQL Server` and Service Principal authentication.
