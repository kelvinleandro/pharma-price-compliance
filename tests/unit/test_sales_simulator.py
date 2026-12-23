"""Unit tests for the deterministic daily POS sales simulator."""

from datetime import date

import polars as pl
import pytest

from cmed_compliance.ingestion.cmed_simulator import simulate_cmed_competences
from cmed_compliance.ingestion.sales_simulator import simulate_daily_sales
from cmed_compliance.schemas import (
    CMED_SCHEMA,
    POS_SALES_SCHEMA,
    STATE_ICMS_RATE,
    validate_dataframe_schema,
)


def _make_base_cmed_df(num_rows: int = 100) -> pl.DataFrame:
    rows = [
        {
            "ean": f"789100000{i:04d}",
            "substancia": f"SUB_{i}",
            "laboratorio": "LAB DEMO",
            "produto": f"PROD_{i}",
            "apresentacao": "500 MG",
            "classe_terapeutica": "ANALGESICO",
            "tipo_produto": "Genérico",
            "regime_preco": "Regulado",
            "pf_sem_impostos": 10.0 + i * 0.5,
            "pf_17": 12.0 + i * 0.5,
            "pf_18": 12.5 + i * 0.5,
            "pf_20": 13.0 + i * 0.5,
            "pf_22": 13.5 + i * 0.5,
            "pmc_17": 16.0 + i * 0.5,
            "pmc_18": 16.5 + i * 0.5,
            "pmc_20": 17.0 + i * 0.5,
            "pmc_22": 17.5 + i * 0.5,
            "restricao_hospitalar": False,
            "reference_month": "2025-01",
            "reference_date": date(2025, 1, 1),
            "is_active": True,
        }
        for i in range(num_rows)
    ]
    return pl.DataFrame(rows, schema=CMED_SCHEMA)


def test_simulate_daily_sales_is_deterministic() -> None:
    cmed_result = simulate_cmed_competences(
        _make_base_cmed_df(100),
        months=("2025-01", "2025-02", "2025-03"),
        seed=42,
    )

    run1 = simulate_daily_sales(cmed_result, sales_per_day=30, seed=42)
    run2 = simulate_daily_sales(cmed_result, sales_per_day=30, seed=42)

    assert run1.expected_above_pmc_sale_ids == run2.expected_above_pmc_sale_ids
    assert run1.expected_discontinued_sale_ids == run2.expected_discontinued_sale_ids
    assert set(run1.daily_sales.keys()) == set(run2.daily_sales.keys())

    for day, df1 in run1.daily_sales.items():
        assert df1.equals(run2.daily_sales[day])


def test_simulate_daily_sales_enforces_states_icms_and_anomalies() -> None:
    cmed_result = simulate_cmed_competences(
        _make_base_cmed_df(100),
        months=("2025-01", "2025-02", "2025-03"),
        seed=42,
    )

    sales_result = simulate_daily_sales(
        cmed_result,
        sales_per_day=50,
        above_pmc_rate=0.04,
        discontinued_sale_rate=0.015,
        seed=42,
    )

    # Jan (31) + Feb 2025 (28) + Mar (31) = 90 daily partitions
    assert len(sales_result.daily_sales) == 90

    all_sales = pl.concat(list(sales_result.daily_sales.values()))
    validate_dataframe_schema(all_sales, POS_SALES_SCHEMA)
    assert all_sales.height == 90 * 50
    assert all_sales["sale_id"].n_unique() == all_sales.height

    # Only SC, SP, RJ, MA with exact ICMS mapping
    state_pairs = (
        all_sales.select(["store_state", "icms_rate"]).unique().sort("store_state").to_dicts()
    )
    assert {row["store_state"]: row["icms_rate"] for row in state_pairs} == STATE_ICMS_RATE

    # Both anomaly types are present and disjoint
    assert sales_result.expected_above_pmc_sale_ids
    assert sales_result.expected_discontinued_sale_ids
    assert sales_result.expected_above_pmc_sale_ids.isdisjoint(
        sales_result.expected_discontinued_sale_ids
    )

    # Discontinued sales occur only after M2 discontinuation (Feb/Mar)
    disc_sales = all_sales.filter(
        pl.col("sale_id").is_in(list(sales_result.expected_discontinued_sale_ids))
    )
    assert disc_sales["sale_date"].min() >= date(2025, 2, 1)
    assert set(disc_sales["ean"].to_list()).issubset(cmed_result.discontinued_by_month["2025-02"])

    # Every flagged above-PMC sale strictly exceeds the vigente PMC for its month and state ICMS
    for month, cmed_df in cmed_result.competences.items():
        month_prefix = f"SALE-{month.replace('-', '')}"
        month_sales = all_sales.filter(pl.col("sale_id").str.starts_with(month_prefix))
        pmc_lookup = {
            row["ean"]: {r: row[f"pmc_{r}"] for r in (17, 18, 20, 22)}
            for row in cmed_df.select(["ean", "pmc_17", "pmc_18", "pmc_20", "pmc_22"]).to_dicts()
        }
        for row in month_sales.to_dicts():
            sale_id = row["sale_id"]
            if sale_id in sales_result.expected_discontinued_sale_ids:
                continue
            pmc_vigente = pmc_lookup[row["ean"]][row["icms_rate"]]
            if sale_id in sales_result.expected_above_pmc_sale_ids:
                assert row["unit_sale_price"] > pmc_vigente
            else:
                assert row["unit_sale_price"] <= pmc_vigente


def test_simulate_daily_sales_rejects_invalid_params() -> None:
    cmed_result = simulate_cmed_competences(_make_base_cmed_df(20), months=("2025-01",), seed=42)

    with pytest.raises(ValueError, match="sales_per_day must be positive"):
        simulate_daily_sales(cmed_result, sales_per_day=0)

    with pytest.raises(ValueError, match="Combined anomaly rates"):
        simulate_daily_sales(cmed_result, above_pmc_rate=0.7, discontinued_sale_rate=0.5)
