#!/usr/bin/env python3
"""Synthetic load test for ym-api-client Logs API flow.

This script does not call Yandex. It simulates counter requests, processed
log-request parts, network latency, TSV parsing, and thread-pool fan-out.
"""

import argparse
import json
import os
import sys
import threading
import time

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from ym_api_client.logs_api import LogsApiClient  # noqa: E402


def make_tsv(row_count, column_count, offset=0):
    columns = ["col{}".format(index) for index in range(column_count)]
    lines = ["\t".join(columns)]
    for row_index in range(row_count):
        base = row_index + offset
        lines.append("\t".join("v{}_{}".format(base, col) for col in range(column_count)))
    return "\n".join(lines) + "\n"


class SyntheticLogsClient(LogsApiClient):
    def __init__(self, part_count, rows_per_part, column_count, latency):
        super().__init__(base_client=None)
        self.part_count = part_count
        self.rows_per_part = rows_per_part
        self.column_count = column_count
        self.latency = latency
        self._next_request_id = 0
        self._lock = threading.Lock()

    def create_request(self, counter_id, date1, date2, fields, source="visits", attribution=None):
        with self._lock:
            self._next_request_id += 1
            request_id = self._next_request_id
        return {"log_request": {"request_id": request_id}}

    def wait_for_request(self, counter_id, request_id, **kwargs):
        return {"request_id": request_id, "status": "processed"}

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
        if self.latency:
            time.sleep(self.latency)
        return make_tsv(
            row_count=self.rows_per_part,
            column_count=self.column_count,
            offset=part_number * self.rows_per_part,
        )

    def clean_request(self, counter_id, request_id):
        return {}


def parse_args():
    parser = argparse.ArgumentParser(description="Run synthetic ym-api-client load test.")
    parser.add_argument("--counters", type=int, default=40)
    parser.add_argument("--parts", type=int, default=3)
    parser.add_argument("--rows-per-part", type=int, default=1000)
    parser.add_argument("--columns", type=int, default=12)
    parser.add_argument("--latency", type=float, default=0.01, help="Simulated seconds per part")
    parser.add_argument("--counter-workers", type=int, default=3)
    parser.add_argument("--part-workers", type=int, default=1)
    parser.add_argument("--raw", action="store_true", help="Download TSV without parsing to dicts")
    return parser.parse_args()


def main():
    args = parse_args()
    client = SyntheticLogsClient(
        part_count=args.parts,
        rows_per_part=args.rows_per_part,
        column_count=args.columns,
        latency=args.latency,
    )
    counter_ids = [str(counter_id) for counter_id in range(args.counters)]

    started = time.perf_counter()
    if args.raw:
        from concurrent.futures import ThreadPoolExecutor, as_completed

        results = {}
        with ThreadPoolExecutor(max_workers=args.counter_workers) as pool:
            future_map = {
                pool.submit(
                    client.download_request_tsv,
                    counter_id,
                    index + 1,
                    args.part_workers,
                ): counter_id
                for index, counter_id in enumerate(counter_ids)
            }
            for future in as_completed(future_map):
                results[future_map[future]] = future.result()
    else:
        results = client.fetch_visits_parallel(
            counter_ids=counter_ids,
            date1="2026-06-01",
            date2="2026-06-01",
            fields=["ym:s:visitID"],
            max_workers=args.counter_workers,
            auto_clean=False,
            part_workers=args.part_workers,
        )
    elapsed = time.perf_counter() - started

    if args.raw:
        total_rows = sum(max(0, text.count("\n") - 1) for text in results.values())
    else:
        total_rows = sum(len(rows) for rows in results.values())
    summary = {
        "counters": args.counters,
        "parts": args.parts,
        "rows_per_part": args.rows_per_part,
        "columns": args.columns,
        "latency_seconds_per_part": args.latency,
        "counter_workers": args.counter_workers,
        "part_workers": args.part_workers,
        "raw": args.raw,
        "elapsed_seconds": round(elapsed, 4),
        "total_rows": total_rows,
        "rows_per_second": round(total_rows / elapsed, 2) if elapsed else None,
        "requests_created": client._next_request_id,
    }
    print(json.dumps(summary, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
