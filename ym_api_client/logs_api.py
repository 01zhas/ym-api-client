# -*- coding: utf-8 -*-
"""
Yandex Metrika Logs API client.

Logs API lets you download non-aggregated data (visits, hits) from Yandex Metrika.

API flow:
  1. POST /management/v1/counter/{counterId}/logrequest  — create a request
  2. GET  /management/v1/counter/{counterId}/logrequest/{requestId} — check status
  3. GET  .../part/{partNumber}/download — download data when status = "processed"
  4. POST .../clean — clean up after download (free storage quota)

Key limits:
  - fields param: max 3000 characters
  - period: max 1 year per request
  - storage: 10 GB total per counter
  - parallel requests: max 3 per user
"""

import csv
import io
import logging
import random
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple

from ym_api_client.base import BaseApiClient

logger = logging.getLogger(__name__)

# Max length of the 'fields' query parameter
FIELDS_MAX_LENGTH = 3000

# Safety margin for field list length
FIELDS_SAFETY_MARGIN = 100

# Logs API status polling: starts at 2s, exponential backoff up to 30s
POLL_INTERVAL_MIN = 2
POLL_INTERVAL_MAX = 30

# Maximum polling time for a single request (20 minutes)
MAX_POLL_TIME = 1200

# Default overlap for incremental loading (days)
DEFAULT_OVERLAP_DAYS = 7


class LogsApiClient:
    """High-level and low-level access to Yandex Metrika Logs API."""

    def __init__(self, base_client: BaseApiClient):
        self._client = base_client

    # ---- Low-level API methods ----

    def create_request(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        fields: List[str],
        source: str = "visits",
        attribution: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Create a new log request.

        POST /management/v1/counter/{counterId}/logrequests

        Args:
            counter_id: Yandex Metrika counter ID.
            date1: Start date (YYYY-MM-DD).
            date2: End date (YYYY-MM-DD).
            fields: List of field names (e.g. ["ym:s:visitID", "ym:s:date"]).
            source: "visits" or "hits".
            attribution: Attribution model (FIRST, LAST, LASTSIGN,
                LAST_YANDEX_DIRECT_CLICK, CROSS_DEVICE_LAST_SIGNIFICANT,
                CROSS_DEVICE_FIRST, CROSS_DEVICE_LAST_YANDEX_DIRECT_CLICK,
                CROSS_DEVICE_LAST, AUTOMATIC). Defaults to LASTSIGN on YM side
                since 2020-05-27.

        Returns:
            API response dict with log_request info.
        """
        path = "management/v1/counter/{}/logrequests".format(counter_id)
        params = {
            "date1": date1,
            "date2": date2,
            "fields": ",".join(fields),
            "source": source,
        }
        if attribution:
            params["attribution"] = attribution
        return self._client.post(path, params=params)

    def evaluate_request(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        fields: List[str],
        source: str = "visits",
    ) -> Dict[str, Any]:
        """Evaluate if a log request can be created (dry run).

        GET /management/v1/counter/{counterId}/logrequests/evaluate

        Returns:
            API response with evaluation result.
        """
        path = "management/v1/counter/{}/logrequests/evaluate".format(counter_id)
        params = {
            "date1": date1,
            "date2": date2,
            "fields": ",".join(fields),
            "source": source,
        }
        return self._client.get(path, params=params)

    def get_request_info(
        self,
        counter_id: str,
        request_id: int,
    ) -> Dict[str, Any]:
        """Get information about a specific log request.

        GET /management/v1/counter/{counterId}/logrequest/{requestId}
        """
        path = "management/v1/counter/{}/logrequest/{}".format(counter_id, request_id)
        return self._client.get(path)

    def list_requests(
        self,
        counter_id: str,
    ) -> Dict[str, Any]:
        """List all log requests for a counter.

        GET /management/v1/counter/{counterId}/logrequests
        """
        path = "management/v1/counter/{}/logrequests".format(counter_id)
        return self._client.get(path)

    def cancel_request(
        self,
        counter_id: str,
        request_id: int,
    ) -> Dict[str, Any]:
        """Cancel a log request.

        POST /management/v1/counter/{counterId}/logrequest/{requestId}/cancel
        """
        path = "management/v1/counter/{}/logrequest/{}/cancel".format(counter_id, request_id)
        return self._client.post(path)

    def clean_request(
        self,
        counter_id: str,
        request_id: int,
    ) -> Dict[str, Any]:
        """Clean (delete) a log request and free up storage quota.

        POST /management/v1/counter/{counterId}/logrequest/{requestId}/clean
        """
        path = "management/v1/counter/{}/logrequest/{}/clean".format(counter_id, request_id)
        return self._client.post(path)

    def clean_old_requests(self, counter_id: str, max_keep: int = 10) -> int:
        """Clean old processed log requests, keeping only the N most recent.

        This is important to stay within the 10 GB storage quota.

        Args:
            counter_id: Counter ID.
            max_keep: Number of recent requests to keep.

        Returns:
            Number of requests cleaned.
        """
        response = self.list_requests(counter_id)
        requests = response.get("requests", [])
        if not requests:
            return 0

        # Sort by create time descending, keep newest N
        sorted_requests = sorted(
            requests,
            key=lambda r: r.get("create_time", ""),
            reverse=True,
        )
        to_clean = sorted_requests[max_keep:]
        cleaned = 0
        for req in to_clean:
            req_id = req.get("id")
            status = req.get("status")
            if req_id and status in ("processed", "canceled"):
                try:
                    self.clean_request(counter_id, req_id)
                    cleaned += 1
                    logger.info("Cleaned log request %s for counter %s", req_id, counter_id)
                except Exception as e:
                    logger.warning(
                        "Failed to clean request %s: %s", req_id, e,
                    )
        return cleaned

    # ---- Download workflow ----

    def download_part(
        self,
        counter_id: str,
        request_id: int,
        part_number: int = 0,
    ) -> str:
        """Download a single part of a processed log request.

        GET .../logrequest/{requestId}/part/{partNumber}/download

        Returns:
            Tab-separated data as raw text (TSV with header row).
        """
        path = "management/v1/counter/{}/logrequest/{}/part/{}/download".format(
            counter_id, request_id, part_number,
        )
        return self._client.get_text(path)

    def download_request(
        self,
        counter_id: str,
        request_id: int,
    ) -> List[Dict[str, str]]:
        """Download all parts of a processed log request.

        Automatically iterates over all parts and returns parsed rows.

        Args:
            counter_id: Counter ID.
            request_id: Log request ID.

        Returns:
            List of dicts, each dict is a row keyed by column name.
        """
        # Get request info first to know number of parts
        info = self.get_request_info(counter_id, request_id)
        log_request = info.get("log_request", info)
        parts = log_request.get("parts", [])
        total_parts = len(parts) if parts else 1  # at least part 0

        all_rows: List[Dict[str, str]] = []
        columns: List[str] = []

        for part_num in range(total_parts):
            text = self.download_part(counter_id, request_id, part_num)
            if not text or not text.strip():
                continue

            rows = self._parse_tsv(text)
            if not rows:
                continue

            # On first part, capture columns
            if not columns:
                columns = list(rows[0].keys())

            all_rows.extend(rows)
            logger.debug(
                "Downloaded part %d/%d for request %s: %d rows",
                part_num + 1, total_parts, request_id, len(rows),
            )

        logger.debug(
            "Downloaded request %s: %d rows total, %d parts",
            request_id, len(all_rows), total_parts,
        )
        return all_rows

    def wait_for_request(
        self,
        counter_id: str,
        request_id: int,
        poll_interval_min: int = POLL_INTERVAL_MIN,
        poll_interval_max: int = POLL_INTERVAL_MAX,
        timeout: int = MAX_POLL_TIME,
    ) -> Dict[str, Any]:
        """Poll until a log request reaches 'processed' status.

        Uses exponential backoff: polls frequently at first (2s),
        gradually backing off to 30s for long-running requests.

        Args:
            counter_id: Counter ID.
            request_id: Log request ID.
            poll_interval_min: Initial polling interval (seconds).
            poll_interval_max: Maximum polling interval (seconds).
            timeout: Max seconds to wait.

        Returns:
            Final request info dict.

        Raises:
            TimeoutError if not processed within timeout.
        """
        start = time.monotonic()
        attempt = 0
        while True:
            elapsed = time.monotonic() - start
            if elapsed > timeout:
                raise TimeoutError(
                    "Log request {} not processed after {} seconds".format(
                        request_id, timeout,
                    )
                )

            info = self.get_request_info(counter_id, request_id)
            log_request = info.get("log_request", info)
            status = log_request.get("status", "")

            if status == "processed":
                logger.info(
                    "Request %s processed in %.1fs (%d polls)",
                    request_id, elapsed, attempt,
                )
                return log_request

            if status == "canceled":
                logger.warning("Request %s was canceled (%.1fs, %d polls)",
                               request_id, elapsed, attempt)
                return log_request

            if status == "failed":
                error_msg = (log_request.get("error") or {}).get("message", "Unknown error")
                raise RuntimeError(
                    "Log request {} failed: {}".format(request_id, error_msg),
                )

            # Exponential backoff: 2^attempt capped at poll_interval_max
            attempt += 1
            sleep_time = min(poll_interval_min * (2 ** (attempt - 1)), poll_interval_max)
            # Add small jitter (±10%) to avoid thundering herd
            jitter = random.uniform(-0.1, 0.1) * sleep_time
            sleep_time = max(poll_interval_min, sleep_time + jitter)

            logger.debug(
                "Request %s status: %s (%.1fs elapsed, polling in %.1fs)",
                request_id, status, elapsed, sleep_time,
            )
            time.sleep(sleep_time)

    # ---- Pre-flight check ----

    def evaluate_or_warn(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        fields: List[str],
        source: str = "visits",
    ) -> None:
        """Pre-flight check before creating a log request.

        Calls /evaluate endpoint to check if the request is feasible.
        Logs a warning if days must be split. Raises if impossible.

        Args:
            counter_id: Counter ID.
            date1: Start date (YYYY-MM-DD).
            date2: End date (YYYY-MM-DD).
            fields: List of field names.
            source: "visits" or "hits".

        Raises:
            RuntimeError: If the request is not possible.
        """
        try:
            result = self.evaluate_request(counter_id, date1, date2, fields, source=source)
            log_request = result.get("log_request", result)
            possible = log_request.get("possible", True)
            if not possible:
                max_days = log_request.get("max_possible_day_quantity", 0)
                raise RuntimeError(
                    "Log request for counter {} ({}: {}..{}) not possible. "
                    "Max days per request: {}. "
                    "Either reduce date range or split into sub-ranges.".format(
                        counter_id, source, date1, date2, max_days,
                    )
                )
            max_days = log_request.get("max_possible_day_quantity")
            requested_days = (date.fromisoformat(date2) - date.fromisoformat(date1)).days + 1
            if max_days and requested_days > max_days:
                logger.warning(
                    "Request for counter %s spans %d days but max is %d. "
                    "The API will only return partial data.",
                    counter_id, requested_days, max_days,
                )
        except Exception as e:
            # If evaluate endpoint itself fails (e.g. 403), log and continue
            logger.debug("Evaluate check failed for counter %s: %s", counter_id, e)

    # ---- High-level API: create → wait → download in one call ----

    def download_visits(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        fields: Optional[List[str]] = None,
        auto_clean: bool = True,
        attribution: Optional[str] = None,
        evaluate: bool = False,
    ) -> List[Dict[str, str]]:
        """Convenience method: create a visits log request, wait, download all parts.

        This is the main method you'll use for daily visits export.

        Args:
            counter_id: Counter ID.
            date1: Start date (YYYY-MM-DD).
            date2: End date (YYYY-MM-DD).
            fields: List of fields (default: None = all standard visit fields).
            auto_clean: If True, clean up old requests after download.
            attribution: Attribution model (FIRST, LAST, LASTSIGN, etc).
            evaluate: If True, run pre-flight /evaluate check before creating.

        Returns:
            List of dicts with visit data.
        """
        if fields is None:
            fields = self._default_visit_fields(counter_id)

        if evaluate:
            self.evaluate_or_warn(counter_id, date1, date2, fields, source="visits")

        # Split fields into chunks if they exceed the 3000 char limit
        field_chunks = self._chunk_fields(fields, FIELDS_MAX_LENGTH - FIELDS_SAFETY_MARGIN)

        if len(field_chunks) == 1:
            # Simple case: all fields fit in one request
            response = self.create_request(counter_id, date1, date2, fields,
                                           source="visits", attribution=attribution)
            request_id = response["log_request"]["request_id"]
            self.wait_for_request(counter_id, request_id)
            data = self.download_request(counter_id, request_id)

            if auto_clean:
                try:
                    self.clean_request(counter_id, request_id)
                except Exception as e:
                    logger.warning("Failed to clean request %s: %s", request_id, e)

            return data

        else:
            # Multiple field chunks: create separate requests per chunk,
            # then merge rows by index.
            return self._download_with_chunks(
                counter_id, date1, date2, field_chunks, source="visits",
                auto_clean=auto_clean, attribution=attribution,
            )

    def download_hits(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        fields: Optional[List[str]] = None,
        auto_clean: bool = True,
        attribution: Optional[str] = None,
        evaluate: bool = False,
    ) -> List[Dict[str, str]]:
        """Convenience method: download hits (events/logs) data.

        Same flow as download_visits but with source='hits'.
        """
        if fields is None:
            fields = self._default_hit_fields(counter_id)

        if evaluate:
            self.evaluate_or_warn(counter_id, date1, date2, fields, source="hits")

        field_chunks = self._chunk_fields(fields, FIELDS_MAX_LENGTH - FIELDS_SAFETY_MARGIN)

        if len(field_chunks) == 1:
            response = self.create_request(counter_id, date1, date2, fields,
                                           source="hits", attribution=attribution)
            request_id = response["log_request"]["request_id"]
            self.wait_for_request(counter_id, request_id)
            data = self.download_request(counter_id, request_id)

            if auto_clean:
                try:
                    self.clean_request(counter_id, request_id)
                except Exception as e:
                    logger.warning("Failed to clean request %s: %s", request_id, e)

            return data
        else:
            return self._download_with_chunks(
                counter_id, date1, date2, field_chunks, source="hits",
                auto_clean=auto_clean, attribution=attribution,
            )

    # ---- Parallel execution ----

    def fetch_visits_parallel(
        self,
        counter_ids: List[str],
        date1: str,
        date2: str,
        fields: Optional[List[str]] = None,
        max_workers: int = 3,
        on_progress: Optional[Callable[[str, int], None]] = None,
        auto_clean: bool = True,
        attribution: Optional[str] = None,
    ) -> Dict[str, List[Dict[str, str]]]:
        """Download visits from multiple counters in parallel.

        This is the big performance win: instead of processing 40 counters
        sequentially, it runs them in parallel using a thread pool.

        Yandex Metrika limits parallel requests to 3 per user, so
        max_workers defaults to 3.

        Args:
            counter_ids: List of counter IDs.
            date1: Start date (YYYY-MM-DD).
            date2: End date (YYYY-MM-DD).
            fields: List of fields (None = all standard).
            max_workers: Max parallel threads (default 3 = YM limit).
            on_progress: Optional callback(counter_id, row_count) after each counter.
            auto_clean: Clean up requests after download.

        Returns:
            Dict mapping counter_id -> list of row dicts.
        """
        results: Dict[str, List[Dict[str, str]]] = {}

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            future_map = {}
            for cid in counter_ids:
                future = pool.submit(
                    self.download_visits,
                    counter_id=cid,
                    date1=date1,
                    date2=date2,
                    fields=fields,
                    auto_clean=auto_clean,
                    attribution=attribution,
                )
                future_map[future] = cid

            for future in as_completed(future_map):
                cid = future_map[future]
                try:
                    data = future.result()
                    results[cid] = data
                    if on_progress:
                        on_progress(cid, len(data))
                except Exception as e:
                    logger.error("Failed to fetch counter %s: %s", cid, e)
                    results[cid] = []
                    if on_progress:
                        on_progress(cid, -1)

        return results

    def fetch_hits_parallel(
        self,
        counter_ids: List[str],
        date1: str,
        date2: str,
        fields: Optional[List[str]] = None,
        max_workers: int = 3,
        on_progress: Optional[Callable[[str, int], None]] = None,
        auto_clean: bool = True,
        attribution: Optional[str] = None,
    ) -> Dict[str, List[Dict[str, str]]]:
        """Download hits from multiple counters in parallel."""
        results: Dict[str, List[Dict[str, str]]] = {}

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            future_map = {}
            for cid in counter_ids:
                future = pool.submit(
                    self.download_hits,
                    counter_id=cid,
                    date1=date1,
                    date2=date2,
                    fields=fields,
                    auto_clean=auto_clean,
                    attribution=attribution,
                )
                future_map[future] = cid

            for future in as_completed(future_map):
                cid = future_map[future]
                try:
                    data = future.result()
                    results[cid] = data
                    if on_progress:
                        on_progress(cid, len(data))
                except Exception as e:
                    logger.error("Failed to fetch counter %s: %s", cid, e)
                    results[cid] = []

        return results

    # ---- Incremental loading helper ----

    def fetch_missing_dates_parallel(
        self,
        counter_missing: Dict[str, List[str]],
        fields: Optional[List[str]] = None,
        max_workers: int = 3,
        on_progress: Optional[Callable[[str, str, int], None]] = None,
        attribution: Optional[str] = None,
    ) -> Dict[str, Dict[str, List[Dict[str, str]]]]:
        """Fetch data for specific missing dates per counter.

        This is designed for the watermark-based incremental load pattern:
        you determine which dates are missing per counter, then fetch only those.

        Args:
            counter_missing: Dict mapping counter_id -> list of date strings.
            fields: List of fields (None = all standard).
            max_workers: Max parallel threads.
            on_progress: Optional callback(counter_id, date, row_count).

        Returns:
            Dict: counter_id -> {date: [rows]}
        """
        results: Dict[str, Dict[str, List[Dict[str, str]]]] = {}
        tasks: List[Tuple[str, str]] = []
        for cid, dates in counter_missing.items():
            for d in dates:
                tasks.append((cid, d))

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            def _fetch_one(cid, d):
                try:
                    data = self.download_visits(cid, d, d, fields=fields,
                                                attribution=attribution)
                    return cid, d, data
                except Exception as e:
                    logger.error("Failed %s on %s: %s", cid, d, e)
                    return cid, d, []

            future_map = {
                pool.submit(_fetch_one, cid, d): (cid, d)
                for cid, d in tasks
            }

            for future in as_completed(future_map):
                cid, d = future_map[future]
                try:
                    _, _, data = future.result()
                    results.setdefault(cid, {})[d] = data
                    if on_progress:
                        on_progress(cid, d, len(data))
                except Exception:
                    results.setdefault(cid, {})[d] = []

        return results

    # ---- Internal helpers ----

    def _download_with_chunks(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        field_chunks: List[List[str]],
        source: str = "visits",
        auto_clean: bool = True,
        attribution: Optional[str] = None,
    ) -> List[Dict[str, str]]:
        """Download data when fields must be split across multiple requests.

        Creates separate log requests per field chunk, then merges
        rows by position index. Requires row count to be identical across
        all chunks (which YM guarantees since it's the same counter+date).
        """
        all_parts_data: List[List[Dict[str, str]]] = []
        request_ids: List[int] = []

        for chunk in field_chunks:
            response = self.create_request(counter_id, date1, date2, chunk, source=source,
                                          attribution=attribution)
            request_id = response["log_request"]["request_id"]
            request_ids.append(request_id)
            self.wait_for_request(counter_id, request_id)
            data = self.download_request(counter_id, request_id)
            all_parts_data.append(data)
            logger.debug(
                "Chunk %d/%d: %d rows for request %s",
                len(all_parts_data), len(field_chunks), len(data), request_id,
            )

        # Clean up all requests
        if auto_clean:
            for rid in request_ids:
                try:
                    self.clean_request(counter_id, rid)
                except Exception as e:
                    logger.warning("Failed to clean request %s: %s", rid, e)

        # Merge: each chunk has different columns, same rows
        if len(all_parts_data) <= 1:
            return all_parts_data[0] if all_parts_data else []

        # Verify all chunks have same row count
        base_len = len(all_parts_data[0])
        for idx, part in enumerate(all_parts_data[1:], start=1):
            if len(part) != base_len:
                raise ValueError(
                    "Row count mismatch between field chunks: "
                    "chunk0={} rows, chunk{}={} rows. "
                    "Cannot merge.".format(base_len, idx, len(part))
                )

        # Merge by row index
        merged: List[Dict[str, str]] = []
        for i in range(base_len):
            row = {}
            for part in all_parts_data:
                row.update(part[i])
            merged.append(row)

        return merged

    @staticmethod
    def _parse_tsv(text: str) -> List[Dict[str, str]]:
        """Parse tab-separated data with a header row into list of dicts."""
        reader = csv.DictReader(io.StringIO(text), delimiter="\t")
        return [row for row in reader]

    @staticmethod
    def _chunk_fields(
        fields: List[str],
        max_len: int,
    ) -> List[List[str]]:
        """Split fields into chunks respecting the YM 3000-char limit.

        Each chunk's comma-joined string must be <= max_len.
        """
        if not fields:
            return [fields]

        chunks: List[List[str]] = []
        current: List[str] = []
        current_len = 0

        for f in fields:
            add_len = len(f) + (1 if current else 0)  # +1 for comma separator
            if current and current_len + add_len > max_len:
                chunks.append(current)
                current = [f]
                current_len = len(f)
            else:
                current.append(f)
                current_len += add_len

        if current:
            chunks.append(current)

        return chunks

    @staticmethod
    def _default_visit_fields(counter_id: str) -> List[str]:
        """Return all standard visit fields."""
        return [
            "ym:s:visitID",
            "ym:s:counterID",
            "ym:s:date",
            "ym:s:dateTime",
            "ym:s:dateTimeUTC",
            "ym:s:isNewUser",
            "ym:s:startURL",
            "ym:s:endURL",
            "ym:s:referer",
            "ym:s:pageViews",
            "ym:s:visitDuration",
            "ym:s:bounce",
            "ym:s:ipAddress",
            "ym:s:regionCountry",
            "ym:s:regionCity",
            "ym:s:clientID",
            "ym:s:counterUserIDHash",
            "ym:s:watchIDs",
            "ym:s:browserLanguage",
            "ym:s:deviceCategory",
            "ym:s:operatingSystemRoot",
            "ym:s:operatingSystem",
            "ym:s:browser",
            "ym:s:cookieEnabled",
            "ym:s:javascriptEnabled",
            "ym:s:screenFormat",
            "ym:s:screenColors",
            "ym:s:screenWidth",
            "ym:s:screenHeight",
            "ym:s:windowClientWidth",
            "ym:s:windowClientHeight",
            "ym:s:goalsID",
            "ym:s:goalsSerialNumber",
            "ym:s:goalsPrice",
            "ym:s:goalsOrder",
            "ym:s:goalsCurrency",
            "ym:s:purchaseID",
            "ym:s:purchaseDateTime",
            "ym:s:purchaseRevenue",
            "ym:s:purchaseTax",
            "ym:s:purchaseShipping",
            "ym:s:purchaseCoupon",
            "ym:s:purchaseCurrency",
            "ym:s:purchaseProductQuantity",
            "ym:s:mobilePhone",
            "ym:s:mobilePhoneModel",
            "ym:s:browserMajorVersion",
            "ym:s:browserMinorVersion",
            "ym:s:browserEngine",
            "ym:s:browserEngineVersion1",
            "ym:s:browserEngineVersion2",
            "ym:s:browserEngineVersion3",
            "ym:s:regionCountryID",
            "ym:s:regionCityID",
            "ym:s:clientTimeZone",
            "ym:s:screenOrientation",
            "ym:s:screenOrientationName",
            "ym:s:physicalScreenWidth",
            "ym:s:physicalScreenHeight",
            # Attribution fields
            "ym:s:firstTrafficSource",
            "ym:s:firstAdvEngine",
            "ym:s:firstReferalSource",
            "ym:s:firstSearchEngineRoot",
            "ym:s:firstSearchEngine",
            "ym:s:firstSocialNetwork",
            "ym:s:firstSocialNetworkProfile",
            "ym:s:firstUTMCampaign",
            "ym:s:firstUTMContent",
            "ym:s:firstUTMMedium",
            "ym:s:firstUTMSource",
            "ym:s:firstUTMTerm",
            "ym:s:firstDirectClickOrder",
            "ym:s:firstDirectBannerGroup",
            "ym:s:firstDirectClickBanner",
            "ym:s:lastSignTrafficSource",
            "ym:s:lastSignAdvEngine",
            "ym:s:lastSignReferalSource",
            "ym:s:lastSignSearchEngineRoot",
            "ym:s:lastSignSearchEngine",
            "ym:s:lastSignSocialNetwork",
            "ym:s:lastSignSocialNetworkProfile",
            "ym:s:lastSignUTMCampaign",
            "ym:s:lastSignUTMContent",
            "ym:s:lastSignUTMMedium",
            "ym:s:lastSignUTMSource",
            "ym:s:lastSignUTMTerm",
            "ym:s:lastSignDirectClickOrder",
            "ym:s:lastSignDirectBannerGroup",
            "ym:s:lastSignDirectClickBanner",
            "ym:s:lastTrafficSource",
            "ym:s:lastAdvEngine",
            "ym:s:lastReferalSource",
            "ym:s:lastSearchEngineRoot",
            "ym:s:lastSearchEngine",
            "ym:s:lastSocialNetwork",
            "ym:s:lastSocialNetworkProfile",
            "ym:s:lastUTMCampaign",
            "ym:s:lastUTMContent",
            "ym:s:lastUTMMedium",
            "ym:s:lastUTMSource",
            "ym:s:lastUTMTerm",
            "ym:s:lastDirectClickOrder",
            "ym:s:lastDirectBannerGroup",
            "ym:s:lastDirectClickBanner",
        ]

    @staticmethod
    def _default_hit_fields(counter_id: str) -> List[str]:
        """Return all standard hit fields."""
        return [
            "ym:p:counterID",
            "ym:p:watchID",
            "ym:p:date",
            "ym:p:dateTime",
            "ym:p:title",
            "ym:p:URL",
            "ym:p:referer",
            "ym:p:clientID",
            "ym:p:browser",
            "ym:p:browserLanguage",
            "ym:p:browserCountry",
            "ym:p:deviceCategory",
            "ym:p:operatingSystem",
            "ym:p:cookieEnabled",
            "ym:p:javascriptEnabled",
            "ym:p:screenWidth",
            "ym:p:screenHeight",
            "ym:p:windowClientWidth",
            "ym:p:windowClientHeight",
            "ym:p:ipAddress",
            "ym:p:regionCountry",
            "ym:p:regionCity",
            # New fields (2024-2025)
            "ym:pv:visitID",
            "ym:pv:isPageView",
        ]

    @staticmethod
    def _generate_date_range(date1: str, date2: str) -> List[str]:
        """Generate list of dates from date1 to date2 (inclusive)."""
        start = date.fromisoformat(date1)
        end = date.fromisoformat(date2)
        dates = []
        current = start
        while current <= end:
            dates.append(current.isoformat())
            current += timedelta(days=1)
        return dates
