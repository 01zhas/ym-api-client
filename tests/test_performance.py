"""Synthetic speed and load tests for Logs API workflows."""

import threading
import time

import pytest

from ym_api_client.logs_api import LogsApiClient


def make_tsv(row_count=1000, column_count=6, offset=0):
    columns = ["col{}".format(index) for index in range(column_count)]
    lines = ["\t".join(columns)]
    for row_index in range(row_count):
        base = row_index + offset
        lines.append("\t".join("v{}_{}".format(base, col) for col in range(column_count)))
    return "\n".join(lines) + "\n"


class SlowPartLogsClient(LogsApiClient):
    def __init__(self, part_count=4, delay=0.05, rows_per_part=100):
        super().__init__(base_client=None)
        self.part_count = part_count
        self.delay = delay
        self.rows_per_part = rows_per_part

    def get_request_info(self, counter_id, request_id):
        return {
            "log_request": {
                "parts": [
                    {"part_number": part_number}
                    for part_number in range(self.part_count)
                ]
            }
        }

    def download_part(self, counter_id, request_id, part_number=0):
        time.sleep(self.delay)
        return make_tsv(self.rows_per_part, column_count=4, offset=part_number * self.rows_per_part)


class SyntheticLoadLogsClient(SlowPartLogsClient):
    def __init__(self, part_count=2, delay=0.005, rows_per_part=20):
        super().__init__(part_count=part_count, delay=delay, rows_per_part=rows_per_part)
        self._next_request_id = 0
        self._lock = threading.Lock()

    def create_request(self, counter_id, date1, date2, fields, source="visits", attribution=None):
        with self._lock:
            self._next_request_id += 1
            request_id = self._next_request_id
        return {"log_request": {"request_id": request_id}}

    def wait_for_request(self, counter_id, request_id, **kwargs):
        return {"request_id": request_id, "status": "processed"}

    def clean_request(self, counter_id, request_id):
        return {}


@pytest.mark.performance
def test_parse_large_tsv_fixture_is_fast():
    text = make_tsv(row_count=20000, column_count=8)

    started = time.perf_counter()
    rows = LogsApiClient._parse_tsv(text)
    elapsed = time.perf_counter() - started

    assert len(rows) == 20000
    assert rows[0]["col0"] == "v0_0"
    assert rows[-1]["col7"] == "v19999_7"
    assert elapsed < 1.5


@pytest.mark.performance
def test_download_request_parallel_parts_beats_sequential():
    sequential_client = SlowPartLogsClient(part_count=4, delay=0.05, rows_per_part=50)
    started = time.perf_counter()
    sequential_rows = sequential_client.download_request("123", 1, part_workers=1)
    sequential_elapsed = time.perf_counter() - started

    parallel_client = SlowPartLogsClient(part_count=4, delay=0.05, rows_per_part=50)
    started = time.perf_counter()
    parallel_rows = parallel_client.download_request("123", 1, part_workers=4)
    parallel_elapsed = time.perf_counter() - started

    assert len(sequential_rows) == 200
    assert parallel_rows == sequential_rows
    assert parallel_elapsed < sequential_elapsed * 0.75


@pytest.mark.performance
def test_download_request_tsv_merges_parts_without_repeated_headers():
    client = SlowPartLogsClient(part_count=3, delay=0, rows_per_part=2)

    text = client.download_request_tsv("123", 1, part_workers=3)
    lines = text.strip().split("\n")

    assert lines[0] == "col0\tcol1\tcol2\tcol3"
    assert lines.count("col0\tcol1\tcol2\tcol3") == 1
    assert len(lines) == 1 + 3 * 2
    assert lines[1].startswith("v0_0\t")
    assert lines[-1].startswith("v5_0\t")


@pytest.mark.performance
def test_parallel_counter_load_on_synthetic_dataset():
    client = SyntheticLoadLogsClient(part_count=2, delay=0.005, rows_per_part=20)
    counter_ids = [str(counter_id) for counter_id in range(24)]

    started = time.perf_counter()
    results = client.fetch_visits_parallel(
        counter_ids=counter_ids,
        date1="2026-06-01",
        date2="2026-06-01",
        fields=["ym:s:visitID"],
        max_workers=6,
        auto_clean=False,
        part_workers=1,
    )
    elapsed = time.perf_counter() - started

    assert set(results) == set(counter_ids)
    assert sum(len(rows) for rows in results.values()) == 24 * 2 * 20
    assert elapsed < 1.0
