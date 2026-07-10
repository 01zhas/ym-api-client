<img src="https://raw.githubusercontent.com/01zhas/ym-api-client/main/assets/logo.svg" alt="ym-api-client" width="64" height="64">

# ym-api-client

> Fast, modern Python client for [Yandex Metrika APIs](https://yandex.ru/dev/metrika/doc/api2/concept/about-docpage/) — with automatic rate limiting, parallel execution, exponential backoff, and optional async+HTTP/2 support.

---

[![PyPI](https://img.shields.io/pypi/v/ym-api-client.svg)](https://pypi.org/project/ym-api-client/)
[![Python Versions](https://img.shields.io/pypi/pyversions/ym-api-client.svg)](https://pypi.org/project/ym-api-client/)
[![License](https://img.shields.io/pypi/l/ym-api-client.svg)](https://github.com/01zhas/ym-api-client/blob/main/LICENSE)
[![Code style: ruff](https://img.shields.io/badge/code%20style-ruff-000000.svg)](https://github.com/astral-sh/ruff)

## Features

- **⚡ Fast** — up to **8.8× faster** than `tapi-yandex-metrika` in real-world benchmarks
- **⏱ Auto rate limiting** — token bucket + 3-request concurrency guard prevents 420/429 quota errors
- **🔄 Exponential backoff** — smart retry with jitter for transient failures
- **🧵 Parallel execution** — download from multiple counters concurrently via `ThreadPoolExecutor`
- **📦 Parallel part downloads** — processed log request parts can download concurrently
- **🚀 Readiness fast‑path** — skips polling when `create_request` already returns `status="processed"`
- **🔩 Automatic field chunking** — respects Yandex's 3000‑character `fields` limit, splits and merges transparently
- **🧹 Auto‑cleanup** — removes processed log requests to stay within the 10 GB storage quota
- **🌐 Async + HTTP/2** — optional `ym-api-client[async]` with `httpx.AsyncClient` for high‑throughput concurrency
- **🛡️ Error classification** — `YandexMetrikaAuthError` (403), `YandexMetrikaRateLimitError` (420/429), `YandexMetrikaApiError` (4xx/5xx)

## Installation

```bash
pip install ym-api-client
```

For async/HTTP/2 support:

```bash
pip install ym-api-client[async]
```

## Quick Start

### Fetch visits for one day

```python
from ym_api_client import YandexMetrikaClient

client = YandexMetrikaClient(access_token="your_oauth_token")

data = client.logs.download_visits(
    counter_id="12345678",
    date1="2026-06-01",
    date2="2026-06-01",
)

print(f"Loaded {len(data)} visits")
# → Loaded 1523 visits
```

### Parallel fetch from multiple counters

```python
from ym_api_client import YandexMetrikaClient

client = YandexMetrikaClient(access_token="token")

results = client.logs.fetch_visits_parallel(
    counter_ids=["111", "222", "333"],
    date1="2026-06-01",
    date2="2026-06-07",
    max_workers=5,
)

for counter_id, rows in results.items():
    print(f"Counter {counter_id}: {len(rows)} rows")
```

### List counters (Management API)

```python
from ym_api_client import YandexMetrikaClient

client = YandexMetrikaClient(access_token="token")
counters = client.management.list_counters()

for c in counters:
    print(f"{c['id']}: {c['name']} — {c['site']}")
```

### Low-level Logs API (step‑by‑step)

```python
# 1. Create a log request
request = client.logs.create_request(
    counter_id="12345678",
    date1="2026-06-01",
    date2="2026-06-01",
    fields=["ym:s:visitID", "ym:s:date", "ym:s:pageViews"],
    source="visits",
)
request_id = request["log_request"]["request_id"]

# 2. Wait for Yandex to process it only if create_request did not finish already
log_request = request["log_request"]
if log_request["status"] != "processed":
    log_request = client.logs.wait_for_request(
        counter_id="12345678",
        request_id=request_id,
    )

# 3. Download all parts
rows = client.logs.download_request(
    counter_id="12345678",
    request_id=request_id,
    request_info=log_request,  # avoids one extra get_request_info() call
)
```

### Adaptive report readiness polling

The Logs API may spend time preparing a report after `create_request`.
Official Logs API flow is create → check request status/list requests → download
parts; there is no documented webhook/callback endpoint. However, the
`create_request` response already contains `log_request.status` and may contain
ready `parts`, so high-level helpers skip polling completely when the response
is already `processed`.

`wait_for_request()` polls quickly at first instead of sleeping a fixed 30 seconds:

```python
client.logs.wait_for_request(
    counter_id="12345678",
    request_id=request_id,
    poll_interval_min=1.0,
    poll_interval_max=20.0,
    poll_backoff_factor=1.5,
)
```

Default sleep schedule without jitter starts as `1s → 1.5s → 2.25s → 3.375s`,
then caps at `20s`. High-level helpers such as `download_visits()` expose the
same polling parameters.

### Faster multi-part downloads

Large log requests may be split by Yandex into several downloadable parts.
Use `part_workers` to download those parts concurrently after the request is processed:

```python
rows = client.logs.download_request(
    counter_id="12345678",
    request_id=request_id,
    part_workers=3,
)
```

For ETL workloads that do not need Python dicts, keep the data as TSV:

```python
tsv = client.logs.download_request_tsv(
    counter_id="12345678",
    request_id=request_id,
    part_workers=3,
)
```

For many counters, keep `max_workers * part_workers` within your quota budget.
Yandex commonly limits parallel Logs API requests per user, so the multi-counter
helper defaults to `part_workers=1`.

### Quota-safe concurrency

Yandex Metrika documents these important API quotas: 10 Logs API requests per
second and 3 parallel requests per user. The base client now enforces both:

```python
client = YandexMetrikaClient(
    access_token="token",
    rate_limit_rps=8.0,        # below the 10 req/s Logs API quota
    max_parallel_requests=3,   # official per-user parallel quota
)
```

HTTP `420` and `429` are handled as retryable rate-limit statuses. Daily quota
errors fail fast as `YandexMetrikaQuotaExceededError`, because retrying them only
burns more time and requests.

### Async with HTTP/2

```python
import asyncio
from ym_api_client import AsyncYandexMetrikaClient

async def main():
    async with AsyncYandexMetrikaClient(access_token="token") as client:
        data = await client.logs.download_visits(
            counter_id="12345678",
            date1="2026-06-01",
            date2="2026-06-07",
        )
        print(f"Loaded {len(data)} visits")

asyncio.run(main())
```

## Why not `tapi-yandex-metrika`?

`tapi-yandex-metrika` was the go‑to library for years, but it's been stagnant since 2022. `ym-api-client` is a complete rewrite that fixes its fundamental performance problems.

| Feature | `tapi-yandex-metrika` | `ym-api-client` |
|---|---|---|
| HTTP layer | `tapioca-wrapper` (dynamic proxy, ~2.5 × overhead) | `requests.Session` (direct, pooled) |
| Rate limiting | ❌ None | ✅ Token bucket (8 req/s default, configurable) |
| Parallel downloads | ❌ Sequential only | ✅ `ThreadPoolExecutor` (up to YM's 3‑request limit) |
| Retry logic | ❌ Fixed 10‑second sleep | ✅ Exponential backoff + jitter (2 s → 30 s) |
| Field chunking | ❌ Manual | ✅ Automatic (respects 3000‑char limit, merges transparently) |
| Async / HTTP/2 | ❌ | ✅ Optional `[async]` extra |
| Error handling | Basic | Classified: 403 auth, 429 rate limit, 4xx/5xx API errors |
| Last release | April 2022 | 2026 (active) |
| Python support | 3.5+ | 3.7–3.12 |

### Real‑world benchmark

| Metric | `tapi-yandex-metrika` | `ym-api-client` | Speed‑up |
|---|---|---|---|
| **Total time** (40 counters, 1 day) | 58.89 s | **6.67 s** | **8.8 ×** |
| Wait for YM processing | 58.11 s | **5.52 s** | **10.5 ×** |

> Benchmark details: fetching visits from 40 Yandex Metrika counters for the same date. `ym-api-client` upgrades HTTP/1.1 keep‑alive + eliminates `tapioca-wrapper`'s dynamic proxy overhead. The 10.5 × speedup on the wait phase comes from exponential polling (requests that finish early are detected much sooner than a fixed 10‑second interval).

## API Overview

### `YandexMetrikaClient`

The main client that provides access to all sub‑APIs.

| Sub‑API | Attribute | Description |
|---|---|---|
| Logs API | `.logs` | Download non‑aggregated visit and hit data |
| Management API | `.management` | List counters, goals, filters, operations |

### Logs API methods

| Method | Description |
|---|---|
| `create_request(counter_id, date1, date2, fields, source)` | Create a new log request |
| `wait_for_request(counter_id, request_id)` | Poll until processed (exponential backoff) |
| `download_request(counter_id, request_id)` | Download all parts → `List[Dict]` |
| `get_request_info(counter_id, request_id)` | Check status of a request |
| `evaluate_request(counter_id, date1, date2, fields, source)` | Pre‑flight check (dry run) |
| `clean_request(counter_id, request_id)` | Delete request, free storage |
| `list_requests(counter_id)` | List all log requests for a counter |
| **High‑level:** | |
| `download_visits(counter_id, date1, date2, ...)` | Create → wait → download → cleanup |
| `download_hits(counter_id, date1, date2, ...)` | Same flow, source = `"hits"` |
| `fetch_visits_parallel(counter_ids, date1, date2, ...)` | Multi‑counter parallel visits |
| `fetch_hits_parallel(counter_ids, date1, date2, ...)` | Multi‑counter parallel hits |
| `fetch_missing_dates_parallel(counter_missing, ...)` | Incremental load for gaps |

### Async counterpart

When you install `ym-api-client[async]`, `AsyncYandexMetrikaClient` is available with the same interface but async methods. All parallel operations use `asyncio.gather` + `httpx.AsyncClient` with HTTP/2 multiplexing.

## Architecture

```
ym_api_client/
├── __init__.py           # Public exports, optional async imports
├── client.py             # YandexMetrikaClient — main entry point
├── base.py               # BaseApiClient — HTTP session, auth, retry
├── rate_limiter.py       # Token bucket rate limiter
├── logs_api.py           # Logs API — visits, hits, parallel downloads
├── management_api.py     # Management API — counters, goals
├── exceptions.py         # Typed exceptions
│
├── async_base.py         # [optional] httpx.AsyncClient + HTTP/2
└── async_logs_api.py     # [optional] Async Logs API client
```

## Rate Limiting

The built‑in token bucket prevents 429 errors:

- **Default**: 8 requests/second (safe under the 10 req/s Logs API limit)
- **Burst**: same as the configured rate (instant burst up to 8)
- **If 429 still occurs**: exponential backoff with jitter (2–10 s random sleep)
- **Configurable**: `YandexMetrikaClient(rate_limit_rps=5.0, max_parallel_requests=3)`

## Development

```bash
git clone https://github.com/01zhas/ym-api-client.git
cd ym-api-client
pip install -e ".[dev]"
pytest tests/
```

### Performance and load testing

Synthetic speed/load tests run without a Yandex token:

```bash
pytest -m performance
python scripts/load_test.py --counters 40 --parts 3 --rows-per-part 1000 --counter-workers 3
python scripts/load_test.py --counters 40 --parts 3 --rows-per-part 1000 --counter-workers 3 --raw
```

### Releasing

```bash
pip install -e ".[dev]"    # ensures build + twine
python -m build            # builds dist/*.whl and dist/*.tar.gz
twine check dist/*         # validates the packages
twine upload dist/*        # uploads to PyPI
```

## License

[MIT](LICENSE) © 2026 im01zhas
