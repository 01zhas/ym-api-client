"""Basic import and smoke tests for ym-api-client."""

import json

import pytest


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
        YandexMetrikaApiError,
        YandexMetrikaAuthError,
        YandexMetrikaDownloadError,
        YandexMetrikaError,
        YandexMetrikaQuotaExceededError,
        YandexMetrikaRateLimitError,
    )
    assert issubclass(YandexMetrikaAuthError, YandexMetrikaError)
    assert issubclass(YandexMetrikaRateLimitError, YandexMetrikaError)
    assert issubclass(YandexMetrikaApiError, YandexMetrikaError)
    assert issubclass(YandexMetrikaDownloadError, YandexMetrikaError)
    assert issubclass(YandexMetrikaQuotaExceededError, YandexMetrikaError)


def test_token_bucket():
    """Verify the token bucket rate limiter works."""
    from ym_api_client.rate_limiter import TokenBucket

    tb = TokenBucket(rate=100.0, burst=100)  # high rate for testing
    assert tb.acquire(block=False) is True
    assert tb.acquire(block=False) is True

    tb = TokenBucket(rate=0.0, burst=0)
    assert tb.acquire(block=False) is False


def test_async_token_bucket_nonblocking_acquire():
    """Verify async rate limiter is importable and supports nonblocking acquire."""
    import asyncio

    from ym_api_client.rate_limiter import AsyncTokenBucket

    async def run():
        tb = AsyncTokenBucket(rate=100.0, burst=1)
        assert await tb.acquire(block=False) is True
        assert await tb.acquire(block=False) is False

    asyncio.run(run())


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


class FakeResponse:
    def __init__(self, status_code, payload=None, headers=None):
        self.status_code = status_code
        self.headers = headers or {}
        self.text = json.dumps(payload or {})


class RetryThenOkSession:
    def __init__(self):
        self.calls = 0
        self.headers = {}

    def request(self, **kwargs):
        self.calls += 1
        if self.calls == 1:
            return FakeResponse(
                420,
                {"errors": [{"error_type": "quota_requests_by_ip"}]},
                headers={"Retry-After": "0"},
            )
        return FakeResponse(200, {"ok": True})


class DailyQuotaSession:
    def __init__(self):
        self.calls = 0
        self.headers = {}

    def request(self, **kwargs):
        self.calls += 1
        return FakeResponse(
            420,
            {"errors": [{"error_type": "quota_requests_by_uid"}]},
        )


def test_base_client_retries_http_420_rate_limit():
    """Verify Yandex's documented 420 quota status is retryable."""
    from ym_api_client.base import BaseApiClient

    client = BaseApiClient(access_token="token", rate_limit_rps=100.0, max_retries=2)
    session = RetryThenOkSession()
    client._session = session

    assert client.get("management/v1/counter") == {"ok": True}
    assert session.calls == 2


def test_base_client_does_not_retry_daily_quota():
    """Verify daily quota errors fail fast instead of sleeping/retrying."""
    from ym_api_client import YandexMetrikaQuotaExceededError
    from ym_api_client.base import BaseApiClient

    client = BaseApiClient(access_token="token", rate_limit_rps=100.0, max_retries=5)
    session = DailyQuotaSession()
    client._session = session

    with pytest.raises(YandexMetrikaQuotaExceededError):
        client.get("management/v1/counter")

    assert session.calls == 1
