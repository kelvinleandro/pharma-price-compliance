"""Unit tests for the ANVISA CMED CSV HTTP fetcher and fallback behavior."""

from pathlib import Path

import httpx
import pytest

from cmed_compliance.ingestion.cmed_fetcher import (
    CmedFetchError,
    fetch_cmed_csv,
    fetch_cmed_csv_with_metadata,
)


def test_fetch_cmed_csv_streams_to_output(tmp_path: Path) -> None:
    sample_bytes = b"EAN 1;PRODUTO;PMC 18%\n7891234567890;DIPIRONA;12,50\n"

    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://example.test/TA_PRECO_MEDICAMENTO.csv"
        return httpx.Response(200, content=sample_bytes)

    output_path = tmp_path / "raw" / "TA_PRECO_MEDICAMENTO.csv"
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        result = fetch_cmed_csv(
            output_path=output_path,
            url="https://example.test/TA_PRECO_MEDICAMENTO.csv",
            client=client,
        )

    assert result == output_path
    assert output_path.read_bytes() == sample_bytes
    assert not output_path.with_suffix(".csv.tmp").exists()


def test_fetch_cmed_csv_raises_on_http_error_without_fallback(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, request=request)

    output_path = tmp_path / "TA_PRECO_MEDICAMENTO.csv"
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(CmedFetchError, match="Failed to download CMED CSV"):
            fetch_cmed_csv(
                output_path=output_path,
                url="https://example.test/TA_PRECO_MEDICAMENTO.csv",
                client=client,
            )

    assert not output_path.exists()
    assert not output_path.with_suffix(".csv.tmp").exists()


def test_fetch_cmed_csv_uses_local_fallback_on_network_failure(tmp_path: Path) -> None:
    fallback = tmp_path / "cached.csv"
    fallback.write_bytes(b"EAN 1;PRODUTO\n7891234567890;PARACETAMOL\n")

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("ANVISA portal unreachable", request=request)

    output_path = tmp_path / "out" / "TA_PRECO_MEDICAMENTO.csv"
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        result = fetch_cmed_csv(
            output_path=output_path,
            url="https://example.test/TA_PRECO_MEDICAMENTO.csv",
            fallback_path=fallback,
            client=client,
        )

    assert result == output_path
    assert output_path.read_bytes() == fallback.read_bytes()


def test_fetch_cmed_csv_raises_when_http_and_fallback_both_fail(tmp_path: Path) -> None:
    missing_fallback = tmp_path / "does_not_exist.csv"

    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("Timed out", request=request)

    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(CmedFetchError, match="fallback was not found"):
            fetch_cmed_csv(
                output_path=tmp_path / "out.csv",
                url="https://example.test/TA_PRECO_MEDICAMENTO.csv",
                fallback_path=missing_fallback,
                client=client,
            )


def test_fetch_cmed_csv_offline_mode_uses_fallback_without_http(tmp_path: Path) -> None:
    fallback = tmp_path / "local.csv"
    fallback.write_bytes(b"EAN 1;PRODUTO\n7890000000001;AMOXICILINA\n")
    output_path = tmp_path / "dest.csv"

    def fail_if_called(request: httpx.Request) -> httpx.Response:
        raise AssertionError("HTTP client should not be called in offline mode")

    with httpx.Client(transport=httpx.MockTransport(fail_if_called)) as client:
        result = fetch_cmed_csv(
            output_path=output_path,
            fallback_path=fallback,
            offline=True,
            client=client,
        )

    assert result == output_path
    assert output_path.read_bytes() == fallback.read_bytes()


def test_fetch_cmed_csv_offline_mode_requires_fallback(tmp_path: Path) -> None:
    with pytest.raises(CmedFetchError, match="Offline mode requires a fallback_path"):
        fetch_cmed_csv(output_path=tmp_path / "dest.csv", offline=True)


def test_fetch_cmed_csv_with_metadata_parses_last_modified(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=b"EAN 1;PRODUTO\n7891234567890;DIPIRONA\n",
            headers={"Last-Modified": "Mon, 06 Apr 2026 14:30:00 GMT"},
        )

    output_path = tmp_path / "TA_PRECO_MEDICAMENTO.csv"
    with httpx.Client(transport=httpx.MockTransport(handler)) as client:
        result = fetch_cmed_csv_with_metadata(
            output_path=output_path,
            url="https://example.test/TA_PRECO_MEDICAMENTO.csv",
            client=client,
        )

    assert result.path == output_path
    assert result.last_modified is not None
    assert result.last_modified.strftime("%Y-%m") == "2026-04"
