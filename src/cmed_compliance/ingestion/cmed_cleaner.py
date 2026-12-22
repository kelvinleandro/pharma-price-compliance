"""Edge cleaning and schema normalization for the official ANVISA CMED CSV using Polars."""

import io
import re
from datetime import date
from pathlib import Path
from typing import Final

import polars as pl

from cmed_compliance.schemas import CMED_SCHEMA, validate_dataframe_schema

REFERENCE_MONTH_PATTERN: Final[re.Pattern[str]] = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
EAN_13_PATTERN: Final[str] = r"^\d{13}$"

RAW_TO_CLEAN_COLUMNS: Final[dict[str, str]] = {
    "EAN 1": "ean",
    "SUBSTÂNCIA": "substancia",
    "LABORATÓRIO": "laboratorio",
    "PRODUTO": "produto",
    "APRESENTAÇÃO": "apresentacao",
    "CLASSE TERAPÊUTICA": "classe_terapeutica",
    "TIPO DE PRODUTO (STATUS DO PRODUTO)": "tipo_produto",
    "REGIME DE PREÇO": "regime_preco",
    "PF Sem Impostos": "pf_sem_impostos",
    "PF 17 %": "pf_17",
    "PF 18 %": "pf_18",
    "PF 20 %": "pf_20",
    "PF 22 %": "pf_22",
    "PMC 17 %": "pmc_17",
    "PMC 18 %": "pmc_18",
    "PMC 20 %": "pmc_20",
    "PMC 22 %": "pmc_22",
    "RESTRIÇÃO HOSPITALAR": "restricao_hospitalar",
}

TEXT_COLUMNS: Final[tuple[str, ...]] = (
    "ean",
    "substancia",
    "laboratorio",
    "produto",
    "apresentacao",
    "classe_terapeutica",
    "tipo_produto",
    "regime_preco",
)

PRICE_COLUMNS: Final[tuple[str, ...]] = (
    "pf_sem_impostos",
    "pf_17",
    "pf_18",
    "pf_20",
    "pf_22",
    "pmc_17",
    "pmc_18",
    "pmc_20",
    "pmc_22",
)


def parse_reference_month(reference_month: str) -> date:
    """Validate 'YYYY-MM' and return the first day of that month."""
    if not REFERENCE_MONTH_PATTERN.match(reference_month):
        raise ValueError(f"Invalid reference_month '{reference_month}'. Expected format: YYYY-MM.")
    year_str, month_str = reference_month.split("-")
    return date(int(year_str), int(month_str), 1)


def _clean_text_expr(column: str) -> pl.Expr:
    stripped = pl.col(column).cast(pl.String).str.strip_chars()
    return (
        pl.when(stripped.is_in(["", "-"]))
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(stripped)
        .alias(column)
    )


def _parse_br_price_expr(column: str) -> pl.Expr:
    stripped = pl.col(column).cast(pl.String).str.strip_chars()
    normalized = (
        pl.when(stripped.is_in(["", "-"]))
        .then(pl.lit(None, dtype=pl.String))
        .otherwise(
            stripped.str.replace_all(".", "", literal=True).str.replace_all(",", ".", literal=True)
        )
    )
    return normalized.cast(pl.Float64, strict=False).alias(column)


def clean_cmed_dataframe(raw_df: pl.DataFrame, reference_month: str) -> pl.DataFrame:
    """Clean and normalize a raw ANVISA CMED Polars DataFrame to match CMED_SCHEMA."""
    reference_date = parse_reference_month(reference_month)

    cleaned_headers = {
        col: col.lstrip("\ufeff").replace("\xa0", " ").strip() for col in raw_df.columns
    }
    normalized_df = raw_df.rename(cleaned_headers)

    missing_cols = [col for col in RAW_TO_CLEAN_COLUMNS if col not in normalized_df.columns]
    if missing_cols:
        raise ValueError(f"Raw CMED CSV is missing required columns: {missing_cols}")

    selected_df = normalized_df.select(list(RAW_TO_CLEAN_COLUMNS.keys())).rename(
        RAW_TO_CLEAN_COLUMNS
    )

    cleaned_df = (
        selected_df.with_columns(
            *[_clean_text_expr(col) for col in TEXT_COLUMNS],
            *[_parse_br_price_expr(col) for col in PRICE_COLUMNS],
            pl.col("restricao_hospitalar")
            .cast(pl.String)
            .str.strip_chars()
            .str.to_lowercase()
            .eq("sim")
            .fill_null(False)
            .cast(pl.Boolean)
            .alias("restricao_hospitalar"),
        )
        .filter(pl.col("ean").is_not_null() & pl.col("ean").str.contains(EAN_13_PATTERN))
        .unique(subset=["ean"], keep="first", maintain_order=True)
        .with_columns(
            pl.lit(reference_month).cast(pl.String).alias("reference_month"),
            pl.lit(reference_date).cast(pl.Date).alias("reference_date"),
            pl.lit(True).cast(pl.Boolean).alias("is_active"),
        )
        .select(list(CMED_SCHEMA.keys()))
    )

    validate_dataframe_schema(cleaned_df, CMED_SCHEMA)
    return cleaned_df


def clean_cmed_csv(csv_path: Path, reference_month: str) -> pl.DataFrame:
    """Read an ANVISA CMED CSV (UTF-8 BOM primary, latin1 fallback) and clean it."""
    try:
        raw_df = pl.read_csv(
            csv_path,
            separator=";",
            infer_schema=False,
            encoding="utf8",
            truncate_ragged_lines=True,
        )
    except pl.exceptions.ComputeError:
        utf8_bytes = csv_path.read_bytes().decode("latin1").encode("utf-8")
        raw_df = pl.read_csv(
            io.BytesIO(utf8_bytes),
            separator=";",
            infer_schema=False,
            encoding="utf8",
            truncate_ragged_lines=True,
        )

    return clean_cmed_dataframe(raw_df, reference_month=reference_month)
