# -*- coding: utf-8 -*-
"""
Async Logs API client with HTTP/2 support.

Same flow as LogsApiClient but async/await throughout.
Parallel downloads use asyncio.gather instead of ThreadPoolExecutor.
"""

import asyncio
import csv
import io
import logging
import random
import time as time_module
from datetime import date, timedelta
from typing import Any, Callable, Dict, List, Optional

from ym_api_client.async_base import AsyncBaseClient

logger = logging.getLogger(__name__)

FIELDS_MAX_LENGTH = 3000
FIELDS_SAFETY_MARGIN = 100
POLL_INTERVAL_MIN = 2
POLL_INTERVAL_MAX = 30
MAX_POLL_TIME = 1200
DEFAULT_OVERLAP_DAYS = 7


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
        self, counter_id: str, request_id: int,
    ) -> List[Dict[str, str]]:
        info = await self.get_request_info(counter_id, request_id)
        log_request = info.get("log_request", info)
        parts = log_request.get("parts", [])
        total_parts = len(parts) if parts else 1

        all_rows = []
        columns = []

        for part_num in range(total_parts):
            text = await self.download_part(counter_id, request_id, part_num)
            if not text or not text.strip():
                continue
            rows = self._parse_tsv(text)
            if not rows:
                continue
            if not columns:
                columns = list(rows[0].keys())
            all_rows.extend(rows)

        logger.debug(
            "Downloaded request %s: %d rows total, %d parts",
            request_id, len(all_rows), total_parts,
        )
        return all_rows

    async def wait_for_request(
        self,
        counter_id: str,
        request_id: int,
        poll_interval_min: int = POLL_INTERVAL_MIN,
        poll_interval_max: int = POLL_INTERVAL_MAX,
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

            if status == "processed":
                logger.info(
                    "Request %s processed in %.1fs (%d polls)",
                    request_id, elapsed, attempt,
                )
                return log_request

            if status == "canceled":
                logger.warning("Request %s was canceled", request_id)
                return log_request

            if status == "failed":
                error_msg = (log_request.get("error") or {}).get("message", "Unknown error")
                raise RuntimeError(
                    "Log request {} failed: {}".format(request_id, error_msg),
                )

            attempt += 1
            sleep_time = min(poll_interval_min * (2 ** (attempt - 1)), poll_interval_max)
            jitter = random.uniform(-0.1, 0.1) * sleep_time
            sleep_time = max(poll_interval_min, sleep_time + jitter)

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
    ) -> List[Dict[str, str]]:
        if fields is None:
            fields = self._default_visit_fields(counter_id)
        field_chunks = self._chunk_fields(fields, FIELDS_MAX_LENGTH - FIELDS_SAFETY_MARGIN)

        if len(field_chunks) == 1:
            response = await self.create_request(
                counter_id, date1, date2, fields,
                source="visits", attribution=attribution,
            )
            request_id = response["log_request"]["request_id"]
            await self.wait_for_request(counter_id, request_id)
            data = await self.download_request(counter_id, request_id)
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
            )

    async def download_hits(
        self,
        counter_id: str,
        date1: str,
        date2: str,
        fields: Optional[List[str]] = None,
        auto_clean: bool = True,
        attribution: Optional[str] = None,
    ) -> List[Dict[str, str]]:
        if fields is None:
            fields = self._default_hit_fields(counter_id)
        field_chunks = self._chunk_fields(fields, FIELDS_MAX_LENGTH - FIELDS_SAFETY_MARGIN)

        if len(field_chunks) == 1:
            response = await self.create_request(
                counter_id, date1, date2, fields,
                source="hits", attribution=attribution,
            )
            request_id = response["log_request"]["request_id"]
            await self.wait_for_request(counter_id, request_id)
            data = await self.download_request(counter_id, request_id)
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
            )

    async def fetch_visits_parallel(
        self,
        counter_ids: List[str],
        date1: str,
        date2: str,
        fields: Optional[List[str]] = None,
        max_concurrent: int = 10,
        on_progress: Optional[Callable[[str, int], None]] = None,
        auto_clean: bool = True,
        attribution: Optional[str] = None,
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
            max_concurrent: Max concurrent requests (default 10).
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
    ) -> List[Dict[str, str]]:
        all_parts_data = []
        request_ids = []

        for chunk in field_chunks:
            response = await self.create_request(
                counter_id, date1, date2, chunk,
                source=source, attribution=attribution,
            )
            request_id = response["log_request"]["request_id"]
            request_ids.append(request_id)
            await self.wait_for_request(counter_id, request_id)
            data = await self.download_request(counter_id, request_id)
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
    def _parse_tsv(text: str) -> List[Dict[str, str]]:
        return list(csv.DictReader(io.StringIO(text), delimiter="\t"))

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



