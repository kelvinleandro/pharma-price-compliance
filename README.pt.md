> 🇺🇸 [Read in English](README.md) | ☁️ **Branch:** `azure-fabric` (variante Microsoft Fabric — veja a `main` para a variante GCP BigQuery/GCS)

# Pharma Price Compliance Audit (CMED / ANVISA) — Microsoft Fabric & SCD Type 2

Projeto de portfólio de **Engenharia de Dados** ponta a ponta para auditar se filiais de uma rede de farmácias venderam medicamentos acima do **PMC (Preço Máximo ao Consumidor)** vigente **na data exata da venda**, além de monitorar a margem bruta frente ao **PF (Preço Fábrica)** considerando a alíquota de **ICMS** de cada estado — construído sobre **Microsoft Fabric (OneLake + Data Warehouse)**, **`dbt-fabric`** e **Apache Airflow 3.4.1 + Astronomer Cosmos**.

---

## Problema de Negócio

No Brasil, a **CMED/ANVISA** regula o teto de preço de medicamentos comercializados no varejo por meio do **PMC**, que varia conforme a alíquota de **ICMS** do estado da filial. Além disso, a tabela CMED muda ao longo do tempo — especialmente no **reajuste anual de 1º de abril** e em revisões mensais (novos preços e apresentações descontinuadas).

Cruzar vendas históricas apenas com a tabela CMED mais recente gera **falsos negativos e falsos positivos** (por exemplo, uma venda acima do teto em março pode parecer regular se comparada ao PMC reajustado de abril). Este pipeline resolve o problema utilizando **SCD Type 2 (`dbt snapshot`)** e ***point-in-time joins*** em T-SQL no **Microsoft Fabric Data Warehouse**.

### Estados e Alíquotas de ICMS Cobertos

| UF | Alíquota de ICMS | Colunas CMED Aplicáveis |
|---|---|---|
| **SC** | `17%` | `pf_17`, `pmc_17` |
| **SP** | `18%` | `pf_18`, `pmc_18` |
| **RJ** | `20%` | `pf_20`, `pmc_20` |
| **MA** | `22%` | `pf_22`, `pmc_22` |

---

## Arquitetura & Stack

| Camada | Tecnologia | Papel no Projeto |
|---|---|---|
| **Linguagem & Pacotes** | Python `3.12` + `uv` | Gerenciamento rápido e determinístico do ambiente |
| **Ingestão na Borda** | `polars` + `httpx` + `pydantic` | Download streaming do CSV oficial da ANVISA (`utf-8-sig`), limpeza/tipagem na borda, simulação determinística e escrita Parquet nativa |
| **Data Lake (OneLake)** | Microsoft Fabric Lakehouse (`Files/`) via API ADLS Gen2 | Separação entre zona **`Files/landing/`** (CSV bruto imutável) e **`Files/bronze/`** (Parquet tipado e particionado) |
| **Data Warehouse** | Microsoft Fabric Data Warehouse (T-SQL) | 5 schemas dedicados: `bronze_cmed`, `snapshots_cmed`, `silver_cmed`, `gold_cmed` e `audit_cmed`, carregados via `COPY INTO` nativo |
| **Transformação & Qualidade** | **`dbt-fabric`** (T-SQL + ODBC Driver 18) | `dbt snapshot` (SCD Type 2), camadas Silver/Gold, testes estruturais, auditoria com `store_failures` em `audit_cmed` e `dbt docs` |
| **Orquestração** | **Apache Airflow `3.4.1`** (Docker local) + **Astronomer Cosmos** | `LocalExecutor`, `@task.sensor` no OneLake, cargas idempotentes via `COPY INTO` e expansão granular de modelos/testes dbt via `DbtTaskGroup` |
| **Autenticação** | Microsoft Entra ID (Service Principal) | Autenticação unificada via `AZURE_TENANT_ID` / `AZURE_CLIENT_ID` / `AZURE_CLIENT_SECRET` para OneLake, `pyodbc` e `dbt-fabric` |
| **Qualidade & Testes** | `pytest` + `ruff` | Testes unitários Python, testes de integridade de DAGs e lint/formatação |

### Decisões Arquiteturais Chave

- **Landing imutável + Bronze tipada no OneLake:** o CSV original da ANVISA (`TA_PRECO_MEDICAMENTO.csv`) possui cabeçalhos incompatíveis com Data Warehouses (acentos, `%`, espaços) e decimais no padrão brasileiro (`27,44`). Arquivamos o CSV intocado em `Files/landing/cmed/` para rastreabilidade/reprocessamento e gravamos o Parquet limpo e tipado em `Files/bronze/` para carga de alta performance via `COPY INTO`.
- **Ingestão real + Backfill determinístico:** a DAG mensal suporta modo **`live`** (download direto da URL oficial da ANVISA derivando `reference_month` do header HTTP **`Last-Modified`**) e modo **`backfill`**, que utiliza o CSV real da ANVISA como M1 (`2026-03`) e simula deterministamente (`seed=42`) o reajuste anual em M2 (`2026-04`, `+4,5%` + descontinuação de ~2% dos EANs) e revisão em M3 (`2026-05`, aumentos e reduções pontuais), permitindo demonstrar o SCD Type 2 imediatamente.
- **Virtualenv isolado para `dbt-fabric` + ODBC Driver 18 no Docker:** no `Dockerfile` (`apache/airflow:3.4.1-python3.12`), o Microsoft ODBC Driver 18 (`msodbcsql18`) é instalado no sistema operacional, enquanto o `dbt-fabric` fica isolado em `/opt/airflow/dbt_venv` e é acionado pelo Astronomer Cosmos via `ExecutionMode.LOCAL` + `InvocationMode.SUBPROCESS`, evitando conflitos de dependências com o Airflow 3.
- **Auditoria como testes persistidos (`store_failures`):** violações de negócio (`assert_no_sales_above_pmc` e `assert_no_discontinued_ean_sales`) rodam com `severity: warn` e `store_failures: true` no schema `audit_cmed` — o pipeline registra e persiste os registros infratores sem interromper a carga analítica.
- **Menor privilégio no Fabric:** Service Principal no Entra ID com role `Contributor` restrita ao Workspace do projeto (veja o passo a passo completo em [FABRIC_SETUP.md](FABRIC_SETUP.md)).

---

## Orquestração (Airflow 3.4.1 + Astronomer Cosmos)

### 1. DAG Mensal — `cmed_catalog_ingestion`

Ingere a competência mensal da CMED (modo `live` direto da ANVISA com `Last-Modified` ou modo `backfill`), carrega a foto vigente na Bronze do Fabric Warehouse via `COPY INTO` e atualiza o histórico SCD Type 2 + Silver via Astronomer Cosmos.

```mermaid
flowchart LR
    A["prepare_cmed_bronze_object (Python / Polars -> OneLake)"] --> B["load_cmed_to_fabric_bronze (TRUNCATE + COPY INTO)"]
    subgraph Cosmos ["DbtTaskGroup: dbt_cmed_scd2 (Astronomer Cosmos + dbt-fabric)"]
        C["snp_cmed_prices (SCD Type 2 Snapshot)"] --> D["stg_cmed_prices (Silver View)"]
        D --> E["int_cmed_prices_by_icms (Unpivot 17/18/20/22%)"]
    end
    B --> C
```

### 2. DAG Diária — `pos_sales_compliance_daily`

Aguarda o arquivo diário de vendas no OneLake, realiza carga idempotente (**DELETE + COPY INTO** por `sale_date`) na Bronze do Fabric Warehouse e executa a auditoria *point-in-time* na Gold + testes de compliance persistidos em `audit_cmed`.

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

## Estrutura do Repositório

```text
pharma-price-compliance/
├── README.md                               # Documentação principal (English)
├── README.pt.md                            # Documentação em Português
├── FABRIC_SETUP.md                         # Guia passo a passo de Microsoft Fabric, Entra ID, ODBC 18 e .env
├── pyproject.toml                          # Dependências Python 3.12 (uv), Ruff e Pytest
├── Dockerfile                              # apache/airflow:3.4.1-python3.12 + msodbcsql18 + Cosmos + dbt-fabric venv
├── docker-compose.yml                      # Stack Airflow 3 local (Postgres, API server, Scheduler, DAG Processor)
├── .env.example                            # Template de variáveis de ambiente (AZURE_* e FABRIC_*)
├── src/cmed_compliance/
│   ├── config.py                           # Settings tipados via pydantic-settings
│   ├── schemas.py                          # Mapa STATE_ICMS_RATE e contratos Polars
│   ├── cli.py                              # CLI: fetch-cmed, generate-all, upload-onelake
│   └── ingestion/
│       ├── cmed_fetcher.py                 # Download HTTP streaming da ANVISA (com Last-Modified e fallback)
│       ├── cmed_cleaner.py                 # Limpeza vetorizada na borda com Polars
│       ├── cmed_simulator.py               # Simulação determinística de competências CMED (SCD2)
│       ├── sales_simulator.py              # Simulação determinística de vendas PDV + anomalias
│       ├── onelake_uploader.py             # Upload ADLS Gen2 no OneLake (Files/landing/ CSV + Files/bronze/ Parquet)
│       └── fabric_warehouse_loader.py      # pyodbc + token Entra ID + COPY INTO nativo do OneLake
├── dags/
│   ├── common/cosmos_config.py             # Config compartilhada Astronomer Cosmos + dbt-fabric
│   ├── cmed_catalog_ingestion.py           # DAG mensal CMED
│   └── pos_sales_compliance_daily.py       # DAG diária PDV + auditoria
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml                        # Profile dbt-fabric (ServicePrincipal) via env_var
│   ├── macros/generate_schema_name.sql     # Roteamento exato por schema
│   ├── snapshots/snp_cmed_prices.sql       # Histórico SCD Type 2 (T-SQL timestamp + hard_deletes='invalidate')
│   ├── models/
│   │   ├── overview.md                     # Home customizada do dbt docs
│   │   ├── bronze/sources.yml              # Fontes Bronze 100% documentadas
│   │   ├── silver/                         # stg_cmed_prices, stg_pos_sales, int_cmed_prices_by_icms (T-SQL)
│   │   └── gold/                           # dim_medication_history, fct_sales_price_compliance, mart_compliance_summary_by_store (T-SQL)
│   └── tests/                              # assert_no_sales_above_pmc, assert_no_discontinued_ean_sales
└── tests/
    ├── unit/                               # Testes unitários Python (cleaner, fetcher, simulators, OneLake, Fabric loader, config)
    └── dags/test_dag_integrity.py          # Testes estáticos e DagBag de integridade das DAGs
```

---

## Como Reproduzir do Zero

### 1. Configurar Microsoft Fabric, Entra ID e `.env`
Siga o passo a passo completo em **[FABRIC_SETUP.md](FABRIC_SETUP.md)** para criar o Workspace, Lakehouse, Data Warehouse, Service Principal (`Contributor`), instalar o ODBC Driver 18 e preencher o `.env`.

### 2. Instalar Dependências e Rodar Testes Locais

```powershell
uv sync --all-extras
uv run ruff check src tests dags
uv run pytest -v
```

### 3. Baixar CSV Oficial da ANVISA, Simular Histórico (Mar–Mai 2026) e Subir no OneLake

```powershell
uv run python -m cmed_compliance.cli fetch-cmed --output data/raw/TA_PRECO_MEDICAMENTO.csv
uv run python -m cmed_compliance.cli generate-all --source-csv data/raw/TA_PRECO_MEDICAMENTO.csv --months 2026-03 2026-04 2026-05 --seed 42
uv run --env-file .env python -m cmed_compliance.cli upload-onelake
```

### 4. Subir o Apache Airflow 3.4.1 via Docker

```powershell
docker compose build
docker compose up -d
docker compose ps
```

Acesse a UI em **http://localhost:8080**:
1. Em **`cmed_catalog_ingestion`**, despause e acione sequencialmente com `{"mode": "backfill", "reference_month": "2026-03"}`, depois `"2026-04"` e `"2026-05"` para construir o histórico SCD Type 2 no Fabric Warehouse (ou use `{"mode": "live"}` para ingerir diretamente da ANVISA usando o `Last-Modified`).
2. Em **`pos_sales_compliance_daily`**, despause e acione com `{"sale_date": "2026-04-15"}` (ou qualquer data de `2026-03-01` a `2026-05-31`).

### 5. Executar `dbt-fabric` Diretamente e Visualizar o `dbt docs`

```powershell
uv run --env-file .env dbt debug --project-dir dbt_project --profiles-dir dbt_project
uv run --env-file .env dbt test --store-failures --project-dir dbt_project --profiles-dir dbt_project
uv run --env-file .env dbt docs generate --project-dir dbt_project --profiles-dir dbt_project
uv run --env-file .env dbt docs serve --project-dir dbt_project --profiles-dir dbt_project
```

---

## Resultados Esperados da Auditoria (Backfill `--seed 42`)

- **`snapshots_cmed.snp_cmed_prices`:** preserva as 3 versões mensais históricas da CMED (~26,5 mil EANs reais da ANVISA), fechando automaticamente a vigência (`dbt_valid_to`) dos ~442 EANs descontinuados na virada de março para abril.
- **`gold_cmed.fct_sales_price_compliance`:** tabela fato aplicando exatamente o PMC e PF vigentes na data da venda e na alíquota de ICMS do estado (`SC` 17%, `SP` 18%, `RJ` 20%, `MA` 22%) via *point-in-time join* em T-SQL sem duplicação de linhas (`sale_id` único).
- **`audit_cmed.assert_no_sales_above_pmc` e `audit_cmed.assert_no_discontinued_ean_sales`:** persistem todas as vendas infratoras detectadas (com valor cobrado acima do teto legal `total_overcharge_amount`), prontas para atuação da equipe de compliance.
