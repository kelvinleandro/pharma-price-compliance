"""Deterministic simulator for monthly CMED price competences (SCD Type 2 backfill)."""

import random
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

import polars as pl

from cmed_compliance.ingestion.cmed_cleaner import PRICE_COLUMNS, parse_reference_month
from cmed_compliance.schemas import CMED_SCHEMA, validate_dataframe_schema

DEFAULT_MONTHS: Final[tuple[str, ...]] = ("2025-01", "2025-02", "2025-03")
M2_DISCONTINUE_RATE: Final[float] = 0.02
M2_INCREASE_RATE: Final[float] = 0.15
M2_INCREASE_MULTIPLIER: Final[float] = 1.045
M3_INCREASE_RATE: Final[float] = 0.10
M3_INCREASE_MULTIPLIER: Final[float] = 1.03
M3_DECREASE_RATE: Final[float] = 0.05
M3_DECREASE_MULTIPLIER: Final[float] = 0.95


@dataclass(frozen=True)
class CmedSimulationResult:
    """Output of a deterministic multi-month CMED simulation."""

    competences: dict[str, pl.DataFrame]
    discontinued_by_month: dict[str, set[str]]
    increased_by_month: dict[str, set[str]]
    decreased_by_month: dict[str, set[str]]


def _sample_count(total: int, rate: float) -> int:
    if total <= 0 or rate <= 0:
        return 0
    return min(total, max(1, round(total * rate)))


def _apply_price_multipliers(
    df: pl.DataFrame,
    increase_eans: set[str],
    increase_factor: float,
    decrease_eans: set[str] | None = None,
    decrease_factor: float = 1.0,
) -> pl.DataFrame:
    decrease_set = decrease_eans or set()
    multiplier_expr = (
        pl.when(pl.col("ean").is_in(list(increase_eans)))
        .then(pl.lit(increase_factor))
        .when(pl.col("ean").is_in(list(decrease_set)))
        .then(pl.lit(decrease_factor))
        .otherwise(pl.lit(1.0))
    )

    adjusted_exprs = [
        (pl.col(col) * multiplier_expr).round(2).cast(pl.Float64).alias(col)
        for col in PRICE_COLUMNS
    ]
    return df.with_columns(adjusted_exprs)


def _with_reference_month(df: pl.DataFrame, reference_month: str) -> pl.DataFrame:
    reference_date = parse_reference_month(reference_month)
    updated = df.with_columns(
        pl.lit(reference_month).cast(pl.String).alias("reference_month"),
        pl.lit(reference_date).cast(pl.Date).alias("reference_date"),
        pl.lit(True).cast(pl.Boolean).alias("is_active"),
    ).select(list(CMED_SCHEMA.keys()))
    validate_dataframe_schema(updated, CMED_SCHEMA)
    return updated


def simulate_cmed_competences(
    base_df: pl.DataFrame,
    months: Sequence[str] = DEFAULT_MONTHS,
    seed: int = 42,
) -> CmedSimulationResult:
    """Generate deterministic monthly CMED competences from a cleaned base DataFrame.

    - Month 1 (M1): Cleaned ANVISA base as-is.
    - Month 2 (M2): Discontinues ~2% of active EANs (removed from catalog so dbt snapshot
      closes validity via `invalidate_hard_deletes`) and applies +4.5% to ~15% of active EANs.
    - Month 3+ (M3+): Applies +3.0% to ~10% of active EANs and -5.0% to a disjoint ~5% subset.
    """
    if not months:
        raise ValueError("At least one reference month must be provided.")

    parsed_dates = [parse_reference_month(month) for month in months]
    if parsed_dates != sorted(parsed_dates) or len(set(months)) != len(months):
        raise ValueError(f"Months must be unique and strictly ascending. Got: {list(months)}")

    validate_dataframe_schema(base_df, CMED_SCHEMA)

    rng = random.Random(seed)
    current_df = _with_reference_month(base_df.sort("ean"), months[0])

    competences: dict[str, pl.DataFrame] = {months[0]: current_df}
    discontinued_by_month: dict[str, set[str]] = {months[0]: set()}
    increased_by_month: dict[str, set[str]] = {months[0]: set()}
    decreased_by_month: dict[str, set[str]] = {months[0]: set()}

    for idx, month in enumerate(months[1:], start=1):
        active_eans = current_df["ean"].to_list()
        retail_eans = (
            current_df.filter(~pl.col("restricao_hospitalar") & pl.col("pmc_18").is_not_null())[
                "ean"
            ].to_list()
            or active_eans
        )

        if idx == 1:
            n_discontinue = _sample_count(len(retail_eans), M2_DISCONTINUE_RATE)
            discontinued = set(rng.sample(retail_eans, k=n_discontinue)) if n_discontinue else set()
            surviving_df = current_df.filter(~pl.col("ean").is_in(list(discontinued)))

            surviving_retail = [e for e in retail_eans if e not in discontinued]
            n_increase = _sample_count(len(surviving_retail), M2_INCREASE_RATE)
            increased = set(rng.sample(surviving_retail, k=n_increase)) if n_increase else set()
            decreased: set[str] = set()

            next_df = _apply_price_multipliers(
                surviving_df,
                increase_eans=increased,
                increase_factor=M2_INCREASE_MULTIPLIER,
            )
        else:
            discontinued = set()
            n_increase = _sample_count(len(retail_eans), M3_INCREASE_RATE)
            increased = set(rng.sample(retail_eans, k=n_increase)) if n_increase else set()

            remaining_for_decrease = [e for e in retail_eans if e not in increased]
            n_decrease = _sample_count(len(remaining_for_decrease), M3_DECREASE_RATE)
            decreased = (
                set(rng.sample(remaining_for_decrease, k=n_decrease)) if n_decrease else set()
            )

            next_df = _apply_price_multipliers(
                current_df,
                increase_eans=increased,
                increase_factor=M3_INCREASE_MULTIPLIER,
                decrease_eans=decreased,
                decrease_factor=M3_DECREASE_MULTIPLIER,
            )

        current_df = _with_reference_month(next_df, month)
        competences[month] = current_df
        discontinued_by_month[month] = discontinued
        increased_by_month[month] = increased
        decreased_by_month[month] = decreased

    return CmedSimulationResult(
        competences=competences,
        discontinued_by_month=discontinued_by_month,
        increased_by_month=increased_by_month,
        decreased_by_month=decreased_by_month,
    )
