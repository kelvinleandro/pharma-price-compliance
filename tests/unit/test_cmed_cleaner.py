"""Unit tests for ANVISA CMED CSV edge cleaning with Polars."""

from datetime import date
from pathlib import Path

import pytest

from cmed_compliance.ingestion.cmed_cleaner import clean_cmed_csv, parse_reference_month
from cmed_compliance.schemas import CMED_SCHEMA, validate_dataframe_schema

CSV_HEADER = (
    "EAN 1;SUBSTÂNCIA;LABORATÓRIO;PRODUTO;APRESENTAÇÃO;CLASSE TERAPÊUTICA;"
    "TIPO DE PRODUTO (STATUS DO PRODUTO);REGIME DE PREÇO;"
    "PF Sem Impostos;PF 17 %;PF 18 %;PF 20 %;PF 22 %;"
    "PMC 17 %;PMC 18 %;PMC 20 %;PMC 22 %;RESTRIÇÃO HOSPITALAR"
)


def _write_csv(path: Path, rows: list[str], encoding: str = "utf-8-sig") -> Path:
    content = "\n".join([CSV_HEADER, *rows]) + "\n"
    path.write_text(content, encoding=encoding)
    return path


def test_parse_reference_month_valid_and_invalid() -> None:
    assert parse_reference_month("2025-01") == date(2025, 1, 1)

    with pytest.raises(ValueError, match="Invalid reference_month"):
        parse_reference_month("2025-13")

    with pytest.raises(ValueError, match="Invalid reference_month"):
        parse_reference_month("01/2025")


def test_clean_cmed_csv_parses_utf8_bom_br_decimals_and_booleans(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "cmed_utf8_bom.csv",
        [
            '7891106000956;"DIPIRONA;CAFEÍNA";LAB A;PROD A;500 MG;ANALGESICO;Novo;Regulado;'
            '"1.234,56";10,00;10,50;11,00;11,50;15,00;15,50;16,00;16,50;Não',
            "7891106000999;AMOXICILINA;LAB B;PROD B;250 MG;ANTIBIOTICO;Genérico;Regulado;"
            "20,00;22,00;22,50;23,00;23,50;   -   ;;29,90;31,00;Sim",
        ],
        encoding="utf-8-sig",
    )

    df = clean_cmed_csv(csv_path, reference_month="2025-01")

    validate_dataframe_schema(df, CMED_SCHEMA)
    assert df.height == 2

    row0 = df.row(0, named=True)
    assert row0["ean"] == "7891106000956"
    assert row0["substancia"] == "DIPIRONA;CAFEÍNA"
    assert row0["pf_sem_impostos"] == pytest.approx(1234.56)
    assert row0["pmc_18"] == pytest.approx(15.50)
    assert row0["restricao_hospitalar"] is False
    assert row0["reference_month"] == "2025-01"
    assert row0["reference_date"] == date(2025, 1, 1)
    assert row0["is_active"] is True

    row1 = df.row(1, named=True)
    assert row1["pmc_17"] is None
    assert row1["pmc_18"] is None
    assert row1["pmc_20"] == pytest.approx(29.90)
    assert row1["restricao_hospitalar"] is True


def test_clean_cmed_csv_filters_invalid_eans_and_deduplicates(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "cmed_dups.csv",
        [
            "    -     ;SUB1;LAB1;P1;A1;C1;Novo;Regulado;1,00;1,1;1,2;1,3;1,4;2,1;2,2;2,3;2,4;Não",
            "12345;SUB2;LAB2;P2;A2;C2;Novo;Regulado;1,00;1,1;1,2;1,3;1,4;2,1;2,2;2,3;2,4;Não",
            "7891234567890;SUB3;LAB3;FIRST;A3;C3;Novo;Regulado;1,00;1,1;1,2;1,3;1,4;2,1;2,2;2,3;2,4;Não",
            "7891234567890;SUB3;LAB3;SECOND;A3;C3;Novo;Regulado;9,00;9,1;9,2;9,3;9,4;9,5;9,6;9,7;9,8;Sim",
        ],
    )

    df = clean_cmed_csv(csv_path, reference_month="2025-02")

    assert df.height == 1
    assert df.row(0, named=True)["produto"] == "FIRST"
    assert df.row(0, named=True)["reference_date"] == date(2025, 2, 1)


def test_clean_cmed_csv_supports_latin1_fallback(tmp_path: Path) -> None:
    csv_path = _write_csv(
        tmp_path / "cmed_latin1.csv",
        [
            "7891234567891;ÁCIDO ACETILSALICÍLICO;LAB Ç;SOLUÇÃO;100 MG;CLASSE;Novo;Regulado;"
            "5,00;6,00;6,10;6,20;6,30;8,00;8,10;8,20;8,30;Não",
        ],
        encoding="latin1",
    )

    df = clean_cmed_csv(csv_path, reference_month="2025-03")

    assert df.height == 1
    assert df.row(0, named=True)["substancia"] == "ÁCIDO ACETILSALICÍLICO"


def test_clean_cmed_csv_raises_when_required_columns_missing(tmp_path: Path) -> None:
    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text("EAN 1;PRODUTO\n7891234567890;TESTE\n", encoding="utf-8-sig")

    with pytest.raises(ValueError, match="missing required columns"):
        clean_cmed_csv(bad_csv, reference_month="2025-01")
