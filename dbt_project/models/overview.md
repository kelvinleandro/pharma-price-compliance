{% docs __overview__ %}

# Pharma Price Compliance Audit (CMED / ANVISA) — Microsoft Fabric

End-to-end **Data Engineering & Analytics Engineering** project auditing pharmaceutical retail POS sales against Brazil's official **CMED/ANVISA** medication price ceilings (**PMC — Preço Máximo ao Consumidor**) and factory reference prices (**PF — Preço Fábrica**), preserving full historical pricing via **SCD Type 2** on **Microsoft Fabric Data Warehouse**.

---

## Business Problem

In Brazil, retail pharmacies are legally prohibited from selling regulated medications above the **PMC** effective **on the exact date of the sale**, adjusted for the **ICMS tax rate** of the state where the branch operates.

Because ANVISA updates the CMED table (notably during the annual April 1st price adjustment and monthly catalog revisions), joining sales against only the *latest* price table produces false positives and false negatives. This warehouse solves that using **SCD Type 2 snapshots** and **point-in-time joins** in T-SQL.

---

## Warehouse Architecture (Microsoft Fabric Data Warehouse)

| Layer / Schema | Purpose | Key Assets |
|---|---|---|
| **Bronze (`bronze_cmed`)** | Typed raw tables loaded from OneLake Parquet partitions via `COPY INTO` | `raw_cmed_prices`, `raw_pos_sales` |
| **Snapshots (`snapshots_cmed`)** | SCD Type 2 price history (`dbt_valid_from` / `dbt_valid_to`) with hard-delete invalidation for discontinued EANs | `snp_cmed_prices` |
| **Silver (`silver_cmed`)** | Cleaned financial types (`DECIMAL(18, 2)`), deduplication, validity normalization, and ICMS unpivot (`17%`, `18%`, `20%`, `22%`) | `stg_cmed_prices`, `stg_pos_sales`, `int_cmed_prices_by_icms` |
| **Gold (`gold_cmed`)** | Point-in-time compliance fact, medication history dimension, and executive store summary | `dim_medication_history`, `fct_sales_price_compliance`, `mart_compliance_summary_by_store` |
| **Audit (`audit_cmed`)** | Non-compliant transactions persisted automatically via `dbt test --store-failures` (`severity: warn`) | `assert_no_sales_above_pmc`, `assert_no_discontinued_ean_sales` |

---

## State ICMS Mapping

| State (UF) | Applied ICMS Rate | CMED Price Columns |
|---|---|---|
| **SC** | `17%` | `pf_17`, `pmc_17` |
| **SP** | `18%` | `pf_18`, `pmc_18` |
| **RJ** | `20%` | `pf_20`, `pmc_20` |
| **MA** | `22%` | `pf_22`, `pmc_22` |

---

## Compliance Audit Rules

1. **Above-PMC Violation (`assert_no_sales_above_pmc`):** Flags and persists every sale where `unit_sale_price > pmc_applicable` on the exact `sale_date` and state `icms_rate`.
2. **Discontinued EAN Sale (`assert_no_discontinued_ean_sales`):** Flags and persists every sale of an EAN whose CMED validity window had already closed prior to `sale_date`.

Explore the **Lineage Graph** (bottom-right icon) to inspect the full data flow from `bronze_cmed` through `snp_cmed_prices` to `gold_cmed` and `audit_cmed`.

{% enddocs %}
