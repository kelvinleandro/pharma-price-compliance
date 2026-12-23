"""Deterministic daily POS sales simulator with intentional compliance anomalies."""

import calendar
import random
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Final

import polars as pl

from cmed_compliance.ingestion.cmed_cleaner import parse_reference_month
from cmed_compliance.ingestion.cmed_simulator import CmedSimulationResult
from cmed_compliance.schemas import (
    ICMS_RATES,
    POS_SALES_SCHEMA,
    STATE_ICMS_RATE,
    validate_dataframe_schema,
)

STORES: Final[tuple[tuple[str, str], ...]] = (
    ("SC-001", "SC"),
    ("SC-002", "SC"),
    ("SP-001", "SP"),
    ("SP-002", "SP"),
    ("RJ-001", "RJ"),
    ("RJ-002", "RJ"),
    ("MA-001", "MA"),
    ("MA-002", "MA"),
)

DEFAULT_SALES_PER_DAY: Final[int] = 120
DEFAULT_ABOVE_PMC_RATE: Final[float] = 0.04
DEFAULT_DISCONTINUED_SALE_RATE: Final[float] = 0.015


@dataclass(frozen=True)
class SalesSimulationResult:
    """Output of deterministic daily POS sales simulation across simulated months."""

    daily_sales: dict[date, pl.DataFrame]
    expected_above_pmc_sale_ids: set[str]
    expected_discontinued_sale_ids: set[str]


def _extract_retail_catalog(cmed_df: pl.DataFrame) -> list[dict[str, object]]:
    retail_df = cmed_df.filter(
        ~pl.col("restricao_hospitalar")
        & pl.all_horizontal([pl.col(f"pmc_{rate}").is_not_null() for rate in ICMS_RATES])
        & pl.all_horizontal([pl.col(f"pf_{rate}").is_not_null() for rate in ICMS_RATES])
        & pl.all_horizontal([pl.col(f"pmc_{rate}") > 0 for rate in ICMS_RATES])
    ).select(
        [
            "ean",
            *[f"pf_{rate}" for rate in ICMS_RATES],
            *[f"pmc_{rate}" for rate in ICMS_RATES],
        ]
    )
    return retail_df.to_dicts()


def _month_dates(reference_month: str) -> list[date]:
    first_day = parse_reference_month(reference_month)
    _, last_day_num = calendar.monthrange(first_day.year, first_day.month)
    return [date(first_day.year, first_day.month, day) for day in range(1, last_day_num + 1)]


def _compliant_unit_price(rng: random.Random, pf: float, pmc: float) -> float:
    low = min(max(pf, pmc * 0.72), pmc * 0.95)
    high = max(low, pmc * 0.99)
    price = round(rng.uniform(low, high), 2)
    return min(price, round(pmc, 2))


def _above_pmc_unit_price(rng: random.Random, pmc: float) -> float:
    inflated = round(pmc * rng.uniform(1.03, 1.18), 2)
    return max(inflated, round(pmc + 0.05, 2))


def simulate_daily_sales(
    cmed_result: CmedSimulationResult,
    sales_per_day: int = DEFAULT_SALES_PER_DAY,
    above_pmc_rate: float = DEFAULT_ABOVE_PMC_RATE,
    discontinued_sale_rate: float = DEFAULT_DISCONTINUED_SALE_RATE,
    seed: int = 42,
) -> SalesSimulationResult:
    """Generate deterministic daily POS sales across all months in `cmed_result`.

    - Stores belong exclusively to SC (17%), SP (18%), RJ (20%), and MA (22%).
    - Normal sales are priced at or below the vigente PMC for the sale date and state ICMS.
    - Injects reproducible above-PMC violations and post-discontinuation EAN sales.
    """
    if sales_per_day <= 0:
        raise ValueError("sales_per_day must be positive.")
    if not (0.0 <= above_pmc_rate <= 1.0) or not (0.0 <= discontinued_sale_rate <= 1.0):
        raise ValueError("Anomaly rates must be between 0.0 and 1.0.")
    if above_pmc_rate + discontinued_sale_rate > 1.0:
        raise ValueError("Combined anomaly rates cannot exceed 1.0.")

    rng = random.Random(seed)
    daily_sales: dict[date, pl.DataFrame] = {}
    expected_above_pmc_sale_ids: set[str] = set()
    expected_discontinued_sale_ids: set[str] = set()

    historical_lookup: dict[str, dict[str, object]] = {}
    cumulative_discontinued: list[dict[str, object]] = []

    for month in sorted(cmed_result.competences.keys()):
        month_df = cmed_result.competences[month]
        active_catalog = _extract_retail_catalog(month_df)
        if not active_catalog:
            raise ValueError(f"No retail-eligible CMED products available for month {month}.")

        for item in active_catalog:
            historical_lookup[str(item["ean"])] = item

        newly_discontinued = sorted(cmed_result.discontinued_by_month.get(month, set()))
        for ean in newly_discontinued:
            if ean in historical_lookup:
                cumulative_discontinued.append(historical_lookup[ean])

        for sale_date in _month_dates(month):
            rows: list[dict[str, object]] = []
            for seq in range(1, sales_per_day + 1):
                sale_id = f"SALE-{sale_date:%Y%m%d}-{seq:05d}"
                store_id, store_state = rng.choice(STORES)
                icms_rate = STATE_ICMS_RATE[store_state]
                quantity = rng.randint(1, 5)
                sale_ts = datetime(
                    sale_date.year,
                    sale_date.month,
                    sale_date.day,
                    rng.randint(8, 21),
                    rng.randint(0, 59),
                    rng.randint(0, 59),
                    tzinfo=UTC,
                )

                roll = rng.random()
                if cumulative_discontinued and roll < discontinued_sale_rate:
                    item = rng.choice(cumulative_discontinued)
                    pf = float(item[f"pf_{icms_rate}"])
                    pmc = float(item[f"pmc_{icms_rate}"])
                    unit_price = _compliant_unit_price(rng, pf, pmc)
                    expected_discontinued_sale_ids.add(sale_id)
                else:
                    item = rng.choice(active_catalog)
                    pf = float(item[f"pf_{icms_rate}"])
                    pmc = float(item[f"pmc_{icms_rate}"])
                    if roll < discontinued_sale_rate + above_pmc_rate:
                        unit_price = _above_pmc_unit_price(rng, pmc)
                        expected_above_pmc_sale_ids.add(sale_id)
                    else:
                        unit_price = _compliant_unit_price(rng, pf, pmc)

                rows.append(
                    {
                        "sale_id": sale_id,
                        "sale_timestamp": sale_ts,
                        "sale_date": sale_date,
                        "store_id": store_id,
                        "store_state": store_state,
                        "icms_rate": icms_rate,
                        "ean": str(item["ean"]),
                        "quantity": quantity,
                        "unit_sale_price": unit_price,
                    }
                )

            day_df = pl.DataFrame(rows, schema=POS_SALES_SCHEMA)
            validate_dataframe_schema(day_df, POS_SALES_SCHEMA)
            daily_sales[sale_date] = day_df

    return SalesSimulationResult(
        daily_sales=daily_sales,
        expected_above_pmc_sale_ids=expected_above_pmc_sale_ids,
        expected_discontinued_sale_ids=expected_discontinued_sale_ids,
    )
