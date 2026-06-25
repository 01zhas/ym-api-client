"""Basic import and smoke tests for ym-api-client."""

import sys


def test_import():
    """Verify the package can be imported."""
    import ym_api_client
    assert ym_api_client.__version__ == "0.2.0"


def test_client_class():
    """Verify YandexMetrikaClient can be imported."""
    from ym_api_client import YandexMetrikaClient
    assert YandexMetrikaClient is not None


def test_exceptions():
    """Verify all exception classes are importable."""
    from ym_api_client import (
        YandexMetrikaError,
        YandexMetrikaAuthError,
        YandexMetrikaRateLimitError,
        YandexMetrikaApiError,
        YandexMetrikaDownloadError,
        YandexMetrikaQuotaExceededError,
    )
    assert issubclass(YandexMetrikaAuthError, YandexMetrikaError)
    assert issubclass(YandexMetrikaRateLimitError, YandexMetrikaError)
    assert issubclass(YandexMetrikaApiError, YandexMetrikaError)


def test_token_bucket():
    """Verify the token bucket rate limiter works."""
    from ym_api_client.rate_limiter import TokenBucket

    tb = TokenBucket(rate=100.0, burst=100)  # high rate for testing
    assert tb.acquire(block=False) is True
    assert tb.acquire(block=False) is True

    tb = TokenBucket(rate=0.0, burst=0)
    assert tb.acquire(block=False) is False


def test_chunk_fields():
    """Verify field chunking respects max length."""
    from ym_api_client.logs_api import LogsApiClient

    fields = [
        "ym:s:visitID",
        "ym:s:counterID",
        "ym:s:date",
        "ym:s:dateTime",
    ]

    # Each field is ~15-20 chars, joining gives ~75 chars
    chunks = LogsApiClient._chunk_fields(fields, max_len=50)
    assert len(chunks) >= 2  # should split into 2+ chunks


def test_generate_date_range():
    """Verify date range generation."""
    from ym_api_client.logs_api import LogsApiClient

    dates = LogsApiClient._generate_date_range("2026-06-01", "2026-06-05")
    assert dates == ["2026-06-01", "2026-06-02", "2026-06-03", "2026-06-04", "2026-06-05"]


def test_parse_tsv():
    """Verify TSV parsing."""
    from ym_api_client.logs_api import LogsApiClient

    tsv = "col1\tcol2\nval1\tval2\nval3\tval4\n"
    rows = LogsApiClient._parse_tsv(tsv)
    assert len(rows) == 2
    assert rows[0] == {"col1": "val1", "col2": "val2"}
    assert rows[1] == {"col1": "val3", "col2": "val4"}
