"""Shared domain constants and Polars DataFrame schema contracts."""

from collections.abc import Mapping
from typing import Final

import polars as pl

STATE_ICMS_RATE: Final[dict[str, int]] = {
    "SC": 17,
    "SP": 18,
    "RJ": 20,
    "MA": 22,
}

ICMS_RATES: Final[tuple[int, ...]] = (17, 18, 20, 22)

CMED_SCHEMA: Final[dict[str, pl.DataType]] = {
    "ean": pl.String(),
    "substancia": pl.String(),
    "laboratorio": pl.String(),
    "produto": pl.String(),
    "apresentacao": pl.String(),
    "classe_terapeutica": pl.String(),
    "tipo_produto": pl.String(),
    "regime_preco": pl.String(),
    "pf_sem_impostos": pl.Float64(),
    "pf_17": pl.Float64(),
    "pf_18": pl.Float64(),
    "pf_20": pl.Float64(),
    "pf_22": pl.Float64(),
    "pmc_17": pl.Float64(),
    "pmc_18": pl.Float64(),
    "pmc_20": pl.Float64(),
    "pmc_22": pl.Float64(),
    "restricao_hospitalar": pl.Boolean(),
    "reference_month": pl.String(),
    "reference_date": pl.Date(),
    "is_active": pl.Boolean(),
}

POS_SALES_SCHEMA: Final[dict[str, pl.DataType]] = {
    "sale_id": pl.String(),
    "sale_timestamp": pl.Datetime("us", time_zone="UTC"),
    "sale_date": pl.Date(),
    "store_id": pl.String(),
    "store_state": pl.String(),
    "icms_rate": pl.Int64(),
    "ean": pl.String(),
    "quantity": pl.Int64(),
    "unit_sale_price": pl.Float64(),
}


def validate_dataframe_schema(
    df: pl.DataFrame,
    expected_schema: Mapping[str, pl.DataType],
) -> None:
    """Validate that a Polars DataFrame matches the expected column names and dtypes."""
    expected_cols = list(expected_schema.keys())
    actual_cols = df.columns

    if actual_cols != expected_cols:
        missing = [c for c in expected_cols if c not in actual_cols]
        extra = [c for c in actual_cols if c not in expected_cols]
        raise ValueError(
            f"DataFrame columns mismatch. Missing={missing}, Extra={extra}, "
            f"Expected order={expected_cols}, Actual={actual_cols}"
        )

    dtype_mismatches = [
        f"{col}: expected {expected_dtype}, got {df.schema[col]}"
        for col, expected_dtype in expected_schema.items()
        if df.schema[col] != expected_dtype
    ]
    if dtype_mismatches:
        raise ValueError(f"DataFrame dtype mismatch: {'; '.join(dtype_mismatches)}")
