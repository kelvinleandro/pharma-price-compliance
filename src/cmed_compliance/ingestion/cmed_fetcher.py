"""HTTP downloader for the official ANVISA CMED CSV with local fallback."""

import shutil
from dataclasses import dataclass
from datetime import datetime
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx

DEFAULT_ANVISA_CMED_URL = "https://dados.anvisa.gov.br/dados/TA_PRECO_MEDICAMENTO.csv"
DEFAULT_CHUNK_SIZE = 65_536


class CmedFetchError(RuntimeError):
    """Raised when downloading the ANVISA CMED CSV fails and no valid fallback is available."""


@dataclass(frozen=True)
class CmedFetchResult:
    """Result of fetching the ANVISA CMED CSV, including optional HTTP Last-Modified."""

    path: Path
    last_modified: datetime | None = None


def _parse_last_modified(header_value: str | None) -> datetime | None:
    if not header_value:
        return None
    try:
        return parsedate_to_datetime(header_value)
    except (TypeError, ValueError):
        return None


def _copy_fallback(fallback_path: Path, output_path: Path) -> Path:
    if not fallback_path.is_file():
        raise FileNotFoundError(f"Fallback CMED CSV not found: {fallback_path}")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    if fallback_path.resolve() != output_path.resolve():
        shutil.copy2(fallback_path, output_path)
    return output_path


def _stream_download(
    client: httpx.Client,
    url: str,
    output_path: Path,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
) -> CmedFetchResult:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(f"{output_path.suffix}.tmp")

    try:
        with client.stream("GET", url, follow_redirects=True) as response:
            response.raise_for_status()
            last_modified = _parse_last_modified(response.headers.get("Last-Modified"))
            with tmp_path.open("wb") as file_obj:
                for chunk in response.iter_bytes(chunk_size=chunk_size):
                    if chunk:
                        file_obj.write(chunk)
        tmp_path.replace(output_path)
        return CmedFetchResult(path=output_path, last_modified=last_modified)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def fetch_cmed_csv_with_metadata(
    output_path: Path,
    url: str = DEFAULT_ANVISA_CMED_URL,
    fallback_path: Path | None = None,
    timeout_seconds: float = 60.0,
    offline: bool = False,
    client: httpx.Client | None = None,
) -> CmedFetchResult:
    """Download TA_PRECO_MEDICAMENTO.csv via streaming HTTP and return path + Last-Modified."""
    if offline:
        if fallback_path is None:
            raise CmedFetchError("Offline mode requires a fallback_path.")
        return CmedFetchResult(path=_copy_fallback(fallback_path, output_path), last_modified=None)

    try:
        if client is not None:
            return _stream_download(client, url, output_path)
        with httpx.Client(timeout=timeout_seconds) as managed_client:
            return _stream_download(managed_client, url, output_path)
    except httpx.HTTPError as exc:
        if fallback_path is not None:
            try:
                return CmedFetchResult(
                    path=_copy_fallback(fallback_path, output_path),
                    last_modified=None,
                )
            except FileNotFoundError as fallback_exc:
                raise CmedFetchError(
                    f"HTTP download failed ({exc}) and fallback was not found: {fallback_path}"
                ) from fallback_exc
        raise CmedFetchError(f"Failed to download CMED CSV from {url}: {exc}") from exc


def fetch_cmed_csv(
    output_path: Path,
    url: str = DEFAULT_ANVISA_CMED_URL,
    fallback_path: Path | None = None,
    timeout_seconds: float = 60.0,
    offline: bool = False,
    client: httpx.Client | None = None,
) -> Path:
    """Download TA_PRECO_MEDICAMENTO.csv via streaming HTTP and return the local file path."""
    return fetch_cmed_csv_with_metadata(
        output_path=output_path,
        url=url,
        fallback_path=fallback_path,
        timeout_seconds=timeout_seconds,
        offline=offline,
        client=client,
    ).path
