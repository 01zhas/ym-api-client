# -*- coding: utf-8 -*-
"""
Async Logs API client with HTTP/2 support.

Same flow as LogsApiClient but async/await throughout.
Parallel downloads use asyncio.gather instead of ThreadPoolExecutor.
"""

import asyncio
import logging
import random
import time as time_module
from datetime import date, timedelta
from typing import Any, Callable, Dict, List, Optional

from ym_api_client.async_base import AsyncBaseClient

logger = logging.getLogger(__name__)

FIELDS_MAX_LENGTH = 3000
FIELDS_SAFETY_MARGIN = 100
POLL_INTERVAL_MIN = 1.0
POLL_INTERVAL_MAX = 20.0
POLL_BACKOFF_FACTOR = 1.5
POLL_JITTER_RATIO = 0.1
MAX_POLL_TIME = 1200
DEFAULT_OVERLAP_DAYS = 7
DEFAULT_PART_CONCURRENT = 3
PROCESSED_STATUS = "processed"
FAILED_STATUSES = {"failed", "processing_failed"}
UNAVAILABLE_STATUSES = {
    "canceled",
    "cleaned_by_user",
    "cleaned_automatically_as_too_old",
}


class AsyncLogsApiClient:
    """Async Logs API client with HTTP/2 support.

    Same API as LogsApiClient but all methods are async.
    Suitable for high-concurrency workloads with many counters.
    """

    def __init__(self, base_client: AsyncBaseClient):
        self._client = base_client

    async def create_request(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        fields: List[str],
        source: str = "visits",
        attribution: Optional[str] = None,
    ) -> Dict[str, Any]:
        path = "management/v1/counter/{}/logrequests".format(counter_id)
        params = {
            "date1": date1,
            "date2": date2,
            "fields": ",".join(fields),
            "source": source,
        }
        if attribution:
            params["attribution"] = attribution
        return await self._client.post(path, params=params)

    async def evaluate_request(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        fields: List[str],
        source: str = "visits",
    ) -> Dict[str, Any]:
        path = "management/v1/counter/{}/logrequests/evaluate".format(counter_id)
        params = {
            "date1": date1,
            "date2": date2,
            "fields": ",".join(fields),
            "source": source,
        }
        return await self._client.get(path, params=params)

    async def get_request_info(
        self, counter_id: str, request_id: int,
    ) -> Dict[str, Any]:
        path = "management/v1/counter/{}/logrequest/{}".format(counter_id, request_id)
        return await self._client.get(path)

    async def list_requests(self, counter_id: str) -> Dict[str, Any]:
        path = "management/v1/counter/{}/logrequests".format(counter_id)
        return await self._client.get(path)

    async def cancel_request(self, counter_id: str, request_id: int) -> Dict[str, Any]:
        path = "management/v1/counter/{}/logrequest/{}/cancel".format(counter_id, request_id)
        return await self._client.post(path)

    async def clean_request(self, counter_id: str, request_id: int) -> Dict[str, Any]:
        path = "management/v1/counter/{}/logrequest/{}/clean".format(counter_id, request_id)
        return await self._client.post(path)

    async def clean_old_requests(self, counter_id: str, max_keep: int = 10) -> int:
        response = await self.list_requests(counter_id)
        requests = response.get("requests", [])
        if not requests:
            return 0
        sorted_reqs = sorted(
            requests,
            key=lambda r: r.get("create_time", ""),
            reverse=True,
        )
        cleaned = 0
        for req in sorted_reqs[max_keep:]:
            req_id = req.get("id")
            status = req.get("status")
            if req_id and status in ("processed", "canceled"):
                try:
                    await self.clean_request(counter_id, req_id)
                    cleaned += 1
                except Exception as e:
                    logger.warning("Failed to clean request %s: %s", req_id, e)
        return cleaned

    async def download_part(
        self, counter_id: str, request_id: int, part_number: int = 0,
    ) -> str:
        path = "management/v1/counter/{}/logrequest/{}/part/{}/download".format(
            counter_id, request_id, part_number,
        )
        return await self._client.get_text(path)

    async def download_request(
        self,
        counter_id: str,
        request_id: int,
        part_concurrent: int = DEFAULT_PART_CONCURRENT,
        request_info: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, str]]:
        if request_info is None:
            request_info = await self.get_request_info(counter_id, request_id)
        log_request = self._log_request_from_response(request_info)
        if "parts" not in log_request:
            log_request = self._log_request_from_response(
                await self.get_request_info(counter_id, request_id),
            )
        self._raise_if_unavailable(log_request)
        parts = log_request.get("parts", [])
        part_numbers = self._part_numbers(parts)
        total_parts = len(part_numbers)

        all_rows = []
        worker_count = max(1, min(part_concurrent, total_parts))

        if worker_count == 1:
            for part_num in part_numbers:
                rows = await self._download_and_parse_part(counter_id, request_id, part_num)
                all_rows.extend(rows)
        else:
            sem = asyncio.Semaphore(worker_count)

            async def _guarded_download(part_num: int):
                async with sem:
                    rows = await self._download_and_parse_part(counter_id, request_id, part_num)
                    return part_num, rows

            results = await asyncio.gather(
                *[_guarded_download(part_num) for part_num in part_numbers]
            )
            rows_by_part = dict(results)
            for part_num in part_numbers:
                all_rows.extend(rows_by_part.get(part_num, []))

        logger.debug(
            "Downloaded request %s: %d rows total, %d parts",
            request_id, len(all_rows), total_parts,
        )
        return all_rows

    async def download_request_tsv(
        self,
        counter_id: str,
        request_id: int,
        part_concurrent: int = DEFAULT_PART_CONCURRENT,
        request_info: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Download all parts as one TSV string with a single header row."""
        if request_info is None:
            request_info = await self.get_request_info(counter_id, request_id)
        log_request = self._log_request_from_response(request_info)
        if "parts" not in log_request:
            log_request = self._log_request_from_response(
                await self.get_request_info(counter_id, request_id),
            )
        self._raise_if_unavailable(log_request)
        part_numbers = self._part_numbers(log_request.get("parts", []))
        worker_count = max(1, min(part_concurrent, len(part_numbers)))

        if worker_count == 1:
            texts = [
                await self.download_part(counter_id, request_id, part_num)
                for part_num in part_numbers
            ]
        else:
            sem = asyncio.Semaphore(worker_count)

            async def _guarded_download(part_num: int):
                async with sem:
                    return part_num, await self.download_part(counter_id, request_id, part_num)

            results = await asyncio.gather(
                *[_guarded_download(part_num) for part_num in part_numbers]
            )
            texts_by_part = dict(results)
            texts = [texts_by_part.get(part_num, "") for part_num in part_numbers]

        return self._merge_tsv_parts(texts)

    async def wait_for_request(
        self,
        counter_id: str,
        request_id: int,
        poll_interval_min: float = POLL_INTERVAL_MIN,
        poll_interval_max: float = POLL_INTERVAL_MAX,
        poll_backoff_factor: float = POLL_BACKOFF_FACTOR,
        poll_jitter_ratio: float = POLL_JITTER_RATIO,
        timeout: int = MAX_POLL_TIME,
    ) -> Dict[str, Any]:
        start = time_module.monotonic()
        attempt = 0
        while True:
            elapsed = time_module.monotonic() - start
            if elapsed > timeout:
                raise TimeoutError(
                    "Log request {} not processed after {} seconds".format(
                        request_id, timeout,
                    )
                )

            info = await self.get_request_info(counter_id, request_id)
            log_request = info.get("log_request", info)
            status = log_request.get("status", "")

            if status == PROCESSED_STATUS:
                logger.info(
                    "Request %s processed in %.1fs (%d polls)",
                    request_id, elapsed, attempt,
                )
                return log_request

            if status in UNAVAILABLE_STATUSES:
                raise RuntimeError(
                    "Log request {} is not downloadable: {}".format(request_id, status),
                )

            if status in FAILED_STATUSES:
                error_msg = (log_request.get("error") or {}).get("message", "Unknown error")
                raise RuntimeError(
                    "Log request {} failed: {}".format(request_id, error_msg),
                )

            attempt += 1
            sleep_time = self._next_poll_interval(
                attempt=attempt,
                elapsed=elapsed,
                timeout=timeout,
                poll_interval_min=poll_interval_min,
                poll_interval_max=poll_interval_max,
                poll_backoff_factor=poll_backoff_factor,
                poll_jitter_ratio=poll_jitter_ratio,
            )

            logger.debug(
                "Request %s status: %s (%.1fs elapsed, polling in %.1fs)",
                request_id, status, elapsed, sleep_time,
            )
            await asyncio.sleep(sleep_time)

    async def download_visits(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        fields: Optional[List[str]] = None,
        auto_clean: bool = True,
        attribution: Optional[str] = None,
        part_concurrent: int = DEFAULT_PART_CONCURRENT,
        poll_interval_min: float = POLL_INTERVAL_MIN,
        poll_interval_max: float = POLL_INTERVAL_MAX,
        poll_backoff_factor: float = POLL_BACKOFF_FACTOR,
        poll_jitter_ratio: float = POLL_JITTER_RATIO,
    ) -> List[Dict[str, str]]:
        if fields is None:
            fields = self._default_visit_fields(counter_id)
        field_chunks = self._chunk_fields(fields, FIELDS_MAX_LENGTH - FIELDS_SAFETY_MARGIN)

        if len(field_chunks) == 1:
            response = await self.create_request(
                counter_id, date1, date2, fields,
                source="visits", attribution=attribution,
            )
            log_request = await self._wait_for_created_request(
                counter_id,
                response,
                poll_interval_min=poll_interval_min,
                poll_interval_max=poll_interval_max,
                poll_backoff_factor=poll_backoff_factor,
                poll_jitter_ratio=poll_jitter_ratio,
            )
            request_id = log_request["request_id"]
            data = await self.download_request(
                counter_id,
                request_id,
                part_concurrent=part_concurrent,
                request_info=log_request,
            )
            if auto_clean:
                try:
                    await self.clean_request(counter_id, request_id)
                except Exception:
                    pass
            return data
        else:
            return await self._download_with_chunks(
                counter_id, date1, date2, field_chunks, source="visits",
                auto_clean=auto_clean, attribution=attribution,
                part_concurrent=part_concurrent,
                poll_interval_min=poll_interval_min,
                poll_interval_max=poll_interval_max,
                poll_backoff_factor=poll_backoff_factor,
                poll_jitter_ratio=poll_jitter_ratio,
            )

    async def download_hits(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        fields: Optional[List[str]] = None,
        auto_clean: bool = True,
        attribution: Optional[str] = None,
        part_concurrent: int = DEFAULT_PART_CONCURRENT,
        poll_interval_min: float = POLL_INTERVAL_MIN,
        poll_interval_max: float = POLL_INTERVAL_MAX,
        poll_backoff_factor: float = POLL_BACKOFF_FACTOR,
        poll_jitter_ratio: float = POLL_JITTER_RATIO,
    ) -> List[Dict[str, str]]:
        if fields is None:
            fields = self._default_hit_fields(counter_id)
        field_chunks = self._chunk_fields(fields, FIELDS_MAX_LENGTH - FIELDS_SAFETY_MARGIN)

        if len(field_chunks) == 1:
            response = await self.create_request(
                counter_id, date1, date2, fields,
                source="hits", attribution=attribution,
            )
            log_request = await self._wait_for_created_request(
                counter_id,
                response,
                poll_interval_min=poll_interval_min,
                poll_interval_max=poll_interval_max,
                poll_backoff_factor=poll_backoff_factor,
                poll_jitter_ratio=poll_jitter_ratio,
            )
            request_id = log_request["request_id"]
            data = await self.download_request(
                counter_id,
                request_id,
                part_concurrent=part_concurrent,
                request_info=log_request,
            )
            if auto_clean:
                try:
                    await self.clean_request(counter_id, request_id)
                except Exception:
                    pass
            return data
        else:
            return await self._download_with_chunks(
                counter_id, date1, date2, field_chunks, source="hits",
                auto_clean=auto_clean, attribution=attribution,
                part_concurrent=part_concurrent,
                poll_interval_min=poll_interval_min,
                poll_interval_max=poll_interval_max,
                poll_backoff_factor=poll_backoff_factor,
                poll_jitter_ratio=poll_jitter_ratio,
            )

    async def fetch_visits_parallel(
        self,
        counter_ids: List[str],
        date1: str,
        date2: str,
        fields: Optional[List[str]] = None,
        max_concurrent: int = 3,
        on_progress: Optional[Callable[[str, int], None]] = None,
        auto_clean: bool = True,
        attribution: Optional[str] = None,
        part_concurrent: int = 1,
        poll_interval_min: float = POLL_INTERVAL_MIN,
        poll_interval_max: float = POLL_INTERVAL_MAX,
        poll_backoff_factor: float = POLL_BACKOFF_FACTOR,
        poll_jitter_ratio: float = POLL_JITTER_RATIO,
    ) -> Dict[str, List[Dict[str, str]]]:
        """Download visits from multiple counters concurrently with HTTP/2.

        Uses asyncio for true concurrent I/O (not thread pool).
        HTTP/2 multiplexing over a single connection is more efficient
        than ThreadPoolExecutor with separate connections.

        Args:
            counter_ids: List of counter IDs.
            date1: Start date (YYYY-MM-DD).
            date2: End date (YYYY-MM-DD).
            fields: List of fields (None = all standard).
            max_concurrent: Max concurrent counter tasks (default 3).
            on_progress: Optional callback(counter_id, row_count).
            auto_clean: Clean up requests after download.
            attribution: Attribution model.

        Returns:
            Dict mapping counter_id -> list of row dicts.
        """
        sem = asyncio.Semaphore(max_concurrent)

        async def _fetch_one(cid: str):
            async with sem:
                try:
                    data = await self.download_visits(
                        counter_id=cid, date1=date1, date2=date2,
                        fields=fields, auto_clean=auto_clean,
                        attribution=attribution,
                        part_concurrent=part_concurrent,
                        poll_interval_min=poll_interval_min,
                        poll_interval_max=poll_interval_max,
                        poll_backoff_factor=poll_backoff_factor,
                        poll_jitter_ratio=poll_jitter_ratio,
                    )
                    if on_progress:
                        on_progress(cid, len(data))
                    return cid, data
                except Exception as e:
                    logger.error("Failed to fetch counter %s: %s", cid, e)
                    if on_progress:
                        on_progress(cid, -1)
                    return cid, []

        tasks = [_fetch_one(cid) for cid in counter_ids]
        results_list = await asyncio.gather(*tasks)
        return dict(results_list)

    async def _download_with_chunks(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        field_chunks: List[List[str]],
        source: str = "visits",
        auto_clean: bool = True,
        attribution: Optional[str] = None,
        part_concurrent: int = DEFAULT_PART_CONCURRENT,
        poll_interval_min: float = POLL_INTERVAL_MIN,
        poll_interval_max: float = POLL_INTERVAL_MAX,
        poll_backoff_factor: float = POLL_BACKOFF_FACTOR,
        poll_jitter_ratio: float = POLL_JITTER_RATIO,
    ) -> List[Dict[str, str]]:
        all_parts_data = []
        request_ids = []

        for chunk in field_chunks:
            response = await self.create_request(
                counter_id, date1, date2, chunk,
                source=source, attribution=attribution,
            )
            log_request = await self._wait_for_created_request(
                counter_id,
                response,
                poll_interval_min=poll_interval_min,
                poll_interval_max=poll_interval_max,
                poll_backoff_factor=poll_backoff_factor,
                poll_jitter_ratio=poll_jitter_ratio,
            )
            request_id = log_request["request_id"]
            request_ids.append(request_id)
            data = await self.download_request(
                counter_id,
                request_id,
                part_concurrent=part_concurrent,
                request_info=log_request,
            )
            all_parts_data.append(data)

        if auto_clean:
            for rid in request_ids:
                try:
                    await self.clean_request(counter_id, rid)
                except Exception:
                    pass

        if len(all_parts_data) <= 1:
            return all_parts_data[0] if all_parts_data else []

        base_len = len(all_parts_data[0])
        for idx, part in enumerate(all_parts_data[1:], start=1):
            if len(part) != base_len:
                raise ValueError(
                    "Row count mismatch between field chunks: "
                    "chunk0={} rows, chunk{}={} rows. "
                    "Cannot merge.".format(base_len, idx, len(part))
                )

        merged = []
        for i in range(base_len):
            row = {}
            for part in all_parts_data:
                row.update(part[i])
            merged.append(row)
        return merged

    @staticmethod
    def _log_request_from_response(response: Dict[str, Any]) -> Dict[str, Any]:
        return response.get("log_request", response)

    @staticmethod
    def _raise_if_unavailable(log_request: Dict[str, Any]) -> None:
        request_id = log_request.get("request_id")
        status = log_request.get("status", "")
        if status in UNAVAILABLE_STATUSES:
            raise RuntimeError(
                "Log request {} is not downloadable: {}".format(request_id, status),
            )
        if status in FAILED_STATUSES:
            error_msg = (log_request.get("error") or {}).get("message", "Unknown error")
            raise RuntimeError(
                "Log request {} failed: {}".format(request_id, error_msg),
            )

    async def _wait_for_created_request(
        self,
        counter_id: str,
        response: Dict[str, Any],
        poll_interval_min: float = POLL_INTERVAL_MIN,
        poll_interval_max: float = POLL_INTERVAL_MAX,
        poll_backoff_factor: float = POLL_BACKOFF_FACTOR,
        poll_jitter_ratio: float = POLL_JITTER_RATIO,
    ) -> Dict[str, Any]:
        """Use create_request response directly when it is already processed."""
        log_request = self._log_request_from_response(response)
        self._raise_if_unavailable(log_request)
        if log_request.get("status") == PROCESSED_STATUS:
            return log_request

        return await self.wait_for_request(
            counter_id,
            log_request["request_id"],
            poll_interval_min=poll_interval_min,
            poll_interval_max=poll_interval_max,
            poll_backoff_factor=poll_backoff_factor,
            poll_jitter_ratio=poll_jitter_ratio,
        )

    @staticmethod
    def _next_poll_interval(
        attempt: int,
        elapsed: float,
        timeout: float,
        poll_interval_min: float = POLL_INTERVAL_MIN,
        poll_interval_max: float = POLL_INTERVAL_MAX,
        poll_backoff_factor: float = POLL_BACKOFF_FACTOR,
        poll_jitter_ratio: float = POLL_JITTER_RATIO,
    ) -> float:
        base = min(
            poll_interval_min * (poll_backoff_factor ** max(attempt - 1, 0)),
            poll_interval_max,
        )
        if poll_jitter_ratio:
            jitter = random.uniform(-poll_jitter_ratio, poll_jitter_ratio) * base
            base = max(poll_interval_min, base + jitter)

        remaining = max(0.0, timeout - elapsed)
        if remaining:
            return min(base, remaining)
        return 0.0

    @staticmethod
    def _part_numbers(parts: List[Dict[str, Any]]) -> List[int]:
        if not parts:
            return [0]
        return [
            int(part.get("part_number", index))
            for index, part in enumerate(parts)
        ]

    @staticmethod
    def _merge_tsv_parts(parts: List[str]) -> str:
        chunks: List[str] = []
        header_seen = False
        for text in parts:
            if not text:
                continue
            normalized = text if text.endswith("\n") else text + "\n"
            if not header_seen:
                chunks.append(normalized)
                header_seen = True
                continue

            _, separator, body = normalized.partition("\n")
            if separator and body:
                chunks.append(body)
        return "".join(chunks)

    async def _download_and_parse_part(
        self,
        counter_id: str,
        request_id: int,
        part_number: int,
    ) -> List[Dict[str, str]]:
        text = await self.download_part(counter_id, request_id, part_number)
        if not text or not text.strip():
            return []
        return self._parse_tsv(text)

    @staticmethod
    def _parse_tsv(text: str) -> List[Dict[str, str]]:
        line_iter = iter(text.split("\n"))
        try:
            header = next(line_iter)
        except StopIteration:
            return []
        if not header:
            return []

        columns = header.rstrip("\r").split("\t")
        column_count = len(columns)
        rows = []
        append = rows.append
        for line in line_iter:
            if not line:
                continue
            values = line.rstrip("\r").split("\t")
            row = dict(zip(columns, values))
            if len(values) < column_count:
                for column in columns[len(values):]:
                    row[column] = None
            append(row)
        return rows

    @staticmethod
    def _chunk_fields(fields: List[str], max_len: int) -> List[List[str]]:
        if not fields:
            return [fields]
        chunks = []
        current = []
        current_len = 0
        for f in fields:
            add_len = len(f) + (1 if current else 0)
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
            "ym:pv:visitID",
            "ym:pv:isPageView",
        ]

    @staticmethod
    def _generate_date_range(date1: str, date2: str) -> List[str]:
        start = date.fromisoformat(date1)
        end = date.fromisoformat(date2)
        dates = []
        current = start
        while current <= end:
            dates.append(current.isoformat())
            current += timedelta(days=1)
        return dates
