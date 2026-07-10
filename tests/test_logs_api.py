"""Logs API behavior tests."""

import asyncio

import pytest

from ym_api_client.async_logs_api import AsyncLogsApiClient
from ym_api_client.logs_api import LogsApiClient


class ReadyLogsClient(LogsApiClient):
    """Fake sync client whose create response is already processed."""

    def __init__(self):
        super().__init__(base_client=None)
        self.info_calls = 0
        self.wait_calls = 0

    def create_request(self, counter_id, date1, date2, fields, source="visits", attribution=None):
        return {
            "log_request": {
                "request_id": 101,
                "status": "processed",
                "parts": [{"part_number": 0}, {"part_number": 1}],
            }
        }

    def wait_for_request(self, counter_id, request_id, **kwargs):
        self.wait_calls += 1
        raise AssertionError("wait_for_request should be skipped")

    def get_request_info(self, counter_id, request_id):
        self.info_calls += 1
        raise AssertionError("get_request_info should be skipped")

    def download_part(self, counter_id, request_id, part_number=0):
        return "id\npart{}\n".format(part_number)

    def clean_request(self, counter_id, request_id):
        return {}


class ReadyAsyncLogsClient(AsyncLogsApiClient):
    """Fake async client whose create response is already processed."""

    def __init__(self):
        super().__init__(base_client=None)
        self.info_calls = 0
        self.wait_calls = 0

    async def create_request(
        self, counter_id, date1, date2, fields, source="visits", attribution=None,
    ):
        return {
            "log_request": {
                "request_id": 102,
                "status": "processed",
                "parts": [{"part_number": 0}, {"part_number": 1}],
            }
        }

    async def wait_for_request(self, counter_id, request_id, **kwargs):
        self.wait_calls += 1
        raise AssertionError("wait_for_request should be skipped")

    async def get_request_info(self, counter_id, request_id):
        self.info_calls += 1
        raise AssertionError("get_request_info should be skipped")

    async def download_part(self, counter_id, request_id, part_number=0):
        return "id\npart{}\n".format(part_number)

    async def clean_request(self, counter_id, request_id):
        return {}


def test_evaluate_or_warn_raises_when_not_possible(monkeypatch):
    """Verify impossible evaluate responses stop request creation."""
    client = LogsApiClient(base_client=None)

    def fake_evaluate_request(counter_id, date1, date2, fields, source="visits"):
        return {
            "log_request": {
                "possible": False,
                "max_possible_day_quantity": 3,
            }
        }

    monkeypatch.setattr(client, "evaluate_request", fake_evaluate_request)

    with pytest.raises(RuntimeError, match="Max days per request: 3"):
        client.evaluate_or_warn(
            counter_id="123",
            date1="2026-06-01",
            date2="2026-06-10",
            fields=["ym:s:visitID"],
        )


def test_evaluate_or_warn_ignores_probe_failure(monkeypatch):
    """Verify evaluate endpoint failures do not block the main request flow."""
    client = LogsApiClient(base_client=None)

    def fake_evaluate_request(counter_id, date1, date2, fields, source="visits"):
        raise RuntimeError("temporary evaluate failure")

    monkeypatch.setattr(client, "evaluate_request", fake_evaluate_request)

    client.evaluate_or_warn(
        counter_id="123",
        date1="2026-06-01",
        date2="2026-06-10",
        fields=["ym:s:visitID"],
    )


def test_next_poll_interval_is_adaptive_and_deadline_aware():
    """Verify polling is not a fixed 30-second sleep."""
    assert LogsApiClient._next_poll_interval(
        attempt=1,
        elapsed=0,
        timeout=120,
        poll_jitter_ratio=0,
    ) == pytest.approx(1.0)
    assert LogsApiClient._next_poll_interval(
        attempt=2,
        elapsed=1,
        timeout=120,
        poll_jitter_ratio=0,
    ) == pytest.approx(1.5)
    assert LogsApiClient._next_poll_interval(
        attempt=3,
        elapsed=2.5,
        timeout=120,
        poll_jitter_ratio=0,
    ) == pytest.approx(2.25)
    assert LogsApiClient._next_poll_interval(
        attempt=20,
        elapsed=119,
        timeout=120,
        poll_jitter_ratio=0,
    ) == pytest.approx(1.0)


def test_wait_for_request_uses_adaptive_polling(monkeypatch):
    """Verify report readiness polling starts fast instead of waiting 30s."""
    client = LogsApiClient(base_client=None)
    statuses = iter(["created", "processing", "processing", "processed"])
    sleeps = []

    def fake_get_request_info(counter_id, request_id):
        return {"log_request": {"status": next(statuses)}}

    monkeypatch.setattr(client, "get_request_info", fake_get_request_info)
    monkeypatch.setattr("ym_api_client.logs_api.time.sleep", sleeps.append)

    result = client.wait_for_request(
        counter_id="123",
        request_id=456,
        poll_jitter_ratio=0,
    )

    assert result["status"] == "processed"
    assert sleeps == pytest.approx([1.0, 1.5, 2.25])


def test_download_visits_skips_polling_when_create_response_is_processed():
    """Verify create_request can short-circuit readiness polling."""
    client = ReadyLogsClient()

    rows = client.download_visits(
        counter_id="123",
        date1="2026-06-01",
        date2="2026-06-01",
        fields=["id"],
    )

    assert rows == [{"id": "part0"}, {"id": "part1"}]
    assert client.wait_calls == 0
    assert client.info_calls == 0


def test_async_download_visits_skips_polling_when_create_response_is_processed():
    """Verify async high-level flow has the same no-extra-poll fast path."""
    client = ReadyAsyncLogsClient()

    rows = asyncio.run(
        client.download_visits(
            counter_id="123",
            date1="2026-06-01",
            date2="2026-06-01",
            fields=["id"],
        )
    )

    assert rows == [{"id": "part0"}, {"id": "part1"}]
    assert client.wait_calls == 0
    assert client.info_calls == 0


def test_wait_for_request_raises_processing_failed(monkeypatch):
    """Verify official processing_failed status fails fast."""
    client = LogsApiClient(base_client=None)

    def fake_get_request_info(counter_id, request_id):
        return {
            "log_request": {
                "request_id": request_id,
                "status": "processing_failed",
                "error": {"message": "quota exhausted"},
            }
        }

    monkeypatch.setattr(client, "get_request_info", fake_get_request_info)

    with pytest.raises(RuntimeError, match="quota exhausted"):
        client.wait_for_request("123", 456)


def test_created_request_raises_canceled_status_without_polling():
    """Verify terminal non-downloadable statuses are not treated as success."""
    client = LogsApiClient(base_client=None)

    with pytest.raises(RuntimeError, match="not downloadable: canceled"):
        client._wait_for_created_request(
            "123",
            {"log_request": {"request_id": 456, "status": "canceled"}},
        )
