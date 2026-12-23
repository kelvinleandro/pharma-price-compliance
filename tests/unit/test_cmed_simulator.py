"""Unit tests for the deterministic monthly CMED competence simulator."""

from datetime import date

import polars as pl
import pytest

from cmed_compliance.ingestion.cmed_simulator import simulate_cmed_competences
from cmed_compliance.schemas import CMED_SCHEMA, validate_dataframe_schema


def _make_base_cmed_df(num_rows: int = 100) -> pl.DataFrame:
    rows = [
        {
            "ean": f"789000000{i:04d}",
            "substancia": f"SUBSTANCIA_{i}",
            "laboratorio": "LAB DEMO",
            "produto": f"PRODUTO_{i}",
            "apresentacao": "500 MG",
            "classe_terapeutica": "ANALGESICO",
            "tipo_produto": "Genérico",
            "regime_preco": "Regulado",
            "pf_sem_impostos": 10.0 + i,
            "pf_17": 12.0 + i,
            "pf_18": 12.5 + i,
            "pf_20": 13.0 + i,
            "pf_22": 13.5 + i,
            "pmc_17": 16.0 + i,
            "pmc_18": 16.5 + i,
            "pmc_20": 17.0 + i,
            "pmc_22": 17.5 + i,
            "restricao_hospitalar": False,
            "reference_month": "2025-01",
            "reference_date": date(2025, 1, 1),
            "is_active": True,
        }
        for i in range(num_rows)
    ]
    return pl.DataFrame(rows, schema=CMED_SCHEMA)


def test_simulate_cmed_competences_is_deterministic() -> None:
    base_df = _make_base_cmed_df(100)

    run1 = simulate_cmed_competences(base_df, months=("2025-01", "2025-02", "2025-03"), seed=42)
    run2 = simulate_cmed_competences(base_df, months=("2025-01", "2025-02", "2025-03"), seed=42)

    assert run1.discontinued_by_month == run2.discontinued_by_month
    assert run1.increased_by_month == run2.increased_by_month
    assert run1.decreased_by_month == run2.decreased_by_month

    for month in ("2025-01", "2025-02", "2025-03"):
        assert run1.competences[month].equals(run2.competences[month])


def test_simulate_cmed_competences_applies_m2_and_m3_changes() -> None:
    base_df = _make_base_cmed_df(100)
    result = simulate_cmed_competences(base_df, months=("2025-01", "2025-02", "2025-03"), seed=42)

    m1 = result.competences["2025-01"]
    m2 = result.competences["2025-02"]
    m3 = result.competences["2025-03"]

    for df, expected_date in (
        (m1, date(2025, 1, 1)),
        (m2, date(2025, 2, 1)),
        (m3, date(2025, 3, 1)),
    ):
        validate_dataframe_schema(df, CMED_SCHEMA)
        assert df["reference_date"].unique().to_list() == [expected_date]

    # M2 discontinues ~2% (2 of 100) and increases ~15% of surviving
    discontinued_m2 = result.discontinued_by_month["2025-02"]
    assert len(discontinued_m2) == 2
    assert m2.height == 98
    assert m3.height == 98
    assert set(m2["ean"].to_list()).isdisjoint(discontinued_m2)
    assert set(m3["ean"].to_list()).isdisjoint(discontinued_m2)

    # Verify M2 +4.5% price increase on sampled EAN
    inc_m2_ean = next(iter(result.increased_by_month["2025-02"]))
    m1_price = m1.filter(pl.col("ean") == inc_m2_ean)["pmc_18"].item()
    m2_price = m2.filter(pl.col("ean") == inc_m2_ean)["pmc_18"].item()
    assert m2_price == pytest.approx(round(m1_price * 1.045, 2))

    # Verify M3 has both upward (+3%) and downward (-5%) adjustments
    inc_m3_ean = next(iter(result.increased_by_month["2025-03"]))
    dec_m3_ean = next(iter(result.decreased_by_month["2025-03"]))
    assert result.increased_by_month["2025-03"].isdisjoint(result.decreased_by_month["2025-03"])

    m2_inc_price = m2.filter(pl.col("ean") == inc_m3_ean)["pmc_20"].item()
    m3_inc_price = m3.filter(pl.col("ean") == inc_m3_ean)["pmc_20"].item()
    assert m3_inc_price == pytest.approx(round(m2_inc_price * 1.03, 2))

    m2_dec_price = m2.filter(pl.col("ean") == dec_m3_ean)["pmc_22"].item()
    m3_dec_price = m3.filter(pl.col("ean") == dec_m3_ean)["pmc_22"].item()
    assert m3_dec_price == pytest.approx(round(m2_dec_price * 0.95, 2))


def test_simulate_cmed_competences_rejects_invalid_months() -> None:
    base_df = _make_base_cmed_df(10)

    with pytest.raises(ValueError, match="At least one reference month"):
        simulate_cmed_competences(base_df, months=())

    with pytest.raises(ValueError, match="strictly ascending"):
        simulate_cmed_competences(base_df, months=("2025-02", "2025-01"))
