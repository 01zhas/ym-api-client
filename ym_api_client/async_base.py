# -*- coding: utf-8 -*-
"""
Async HTTP client using httpx with HTTP/2 support.

Provides the same interface as BaseApiClient but works with
httpx.AsyncClient for async/await workflows and HTTP/2 multiplexing.
"""

import asyncio
import logging
import random
from typing import Any, Dict, Optional

from ym_api_client.exceptions import (
    YandexMetrikaApiError,
    YandexMetrikaAuthError,
    YandexMetrikaDownloadError,
    YandexMetrikaError,
    YandexMetrikaQuotaExceededError,
    YandexMetrikaRateLimitError,
)
from ym_api_client.rate_limiter import AsyncTokenBucket

logger = logging.getLogger(__name__)

API_BASE_URL = "https://api-metrika.yandex.net"
RATE_LIMIT_STATUS_CODES = {420, 429}


class AsyncBaseClient:
    """Async HTTP client for Yandex Metrika APIs using httpx with HTTP/2.

    Same contract as BaseApiClient but async:
    - httpx.AsyncClient with HTTP/2 support
    - Token bucket rate limiting
    - Exponential backoff with jitter on retries
    - Error classification
    """

    def __init__(
        self,
        access_token: str,
        rate_limit_rps: float = 8.0,
        max_retries: int = 5,
        base_url: str = API_BASE_URL,
        connect_timeout: int = 30,
        read_timeout: int = 180,
        max_connections: int = 20,
        max_keepalive_connections: int = 10,
        max_parallel_requests: int = 3,
    ):
        self.access_token = access_token
        self.max_retries = max_retries
        self.base_url = base_url.rstrip("/")
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.max_connections = max_connections
        self.max_keepalive_connections = max_keepalive_connections
        self.max_parallel_requests = max_parallel_requests
        self._rate_limiter = AsyncTokenBucket(rate=rate_limit_rps, burst=int(rate_limit_rps))
        self._parallel_limiter: Optional[Any] = None
        self._client: Optional[Any] = None

    async def _get_client(self):
        if self._client is None:
            import httpx
            self._client = httpx.AsyncClient(
                http2=True,
                timeout=httpx.Timeout(self.connect_timeout, read=self.read_timeout),
                limits=httpx.Limits(
                    max_connections=self.max_connections,
                    max_keepalive_connections=self.max_keepalive_connections,
                ),
                headers={
                    "Authorization": "OAuth {}".format(self.access_token),
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                    "Accept-Encoding": "gzip, deflate",
                    "User-Agent": "ym-api-client/0.2.0",
                },
            )
        return self._client

    async def close(self):
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.close()

    async def get(self, path: str, params: Optional[Dict[str, Any]] = None) -> Any:
        return await self._request("GET", path, params=params)

    async def post(
        self, path: str, params: Optional[Dict[str, Any]] = None,
        data: Optional[Dict[str, Any]] = None,
    ) -> Any:
        return await self._request("POST", path, params=params, json=data)

    async def delete(self, path: str, params: Optional[Dict[str, Any]] = None) -> Any:
        return await self._request("DELETE", path, params=params)

    def _build_url(self, path: str) -> str:
        path = path.lstrip("/")
        return "{}/{}".format(self.base_url, path)

    async def _request(
        self, method: str, path: str,
        params: Optional[Dict[str, Any]] = None,
        json: Optional[Dict[str, Any]] = None,
    ) -> Any:
        url = self._build_url(path)
        last_error = None
        client = await self._get_client()

        for attempt in range(1, self.max_retries + 1):
            await self._rate_limiter.acquire(block=True)

            try:
                response = await self._request_with_parallel_limit(
                    client.request,
                    method=method.upper(),
                    url=url,
                    params=params,
                    json=json,
                )
            except (Exception,) as e:
                logger.warning(
                    "Request error on %s %s (attempt %d/%d): %s",
                    method, url, attempt, self.max_retries, e,
                )
                last_error = e
                await self._asleep(attempt)
                continue

            if 200 <= response.status_code < 300:
                return self._parse_response(response)

            if response.status_code == 403:
                raise YandexMetrikaAuthError(
                    message=self._extract_error_message(response),
                    response=response,
                )

            if response.status_code in RATE_LIMIT_STATUS_CODES:
                error_type = self._detect_rate_limit_type(response)
                if self._is_daily_quota_error(error_type):
                    raise YandexMetrikaQuotaExceededError(
                        message=error_type,
                        response=response,
                    )

                logger.warning(
                    "Rate limited (%d) on %s %s (%s), attempt %d/%d",
                    response.status_code, method, path, error_type, attempt, self.max_retries,
                )
                if attempt < self.max_retries:
                    await asyncio.sleep(self._retry_after_seconds(response))
                    last_error = YandexMetrikaRateLimitError(
                        message=error_type,
                        response=response,
                    )
                    continue
                raise YandexMetrikaRateLimitError(
                    message=error_type + " (all retries exhausted)",
                    response=response,
                )

            if 400 <= response.status_code < 500:
                raise YandexMetrikaApiError(
                    message=self._extract_error_message(response),
                    response=response,
                    code=response.status_code,
                )

            if response.status_code >= 500:
                if attempt < self.max_retries:
                    await self._asleep(attempt)
                    last_error = YandexMetrikaApiError(
                        message=self._extract_error_message(response),
                        response=response,
                        code=response.status_code,
                    )
                    continue
                raise last_error

        raise last_error or YandexMetrikaError(
            "Request failed after {} retries".format(self.max_retries),
        )

    async def get_text(
        self, path: str, params: Optional[Dict[str, Any]] = None,
    ) -> str:
        url = self._build_url(path)
        last_error = None
        client = await self._get_client()

        for attempt in range(1, self.max_retries + 1):
            await self._rate_limiter.acquire(block=True)

            try:
                response = await self._request_with_parallel_limit(
                    client.get,
                    url,
                    params=params,
                )
            except Exception as e:
                last_error = e
                await self._asleep(attempt)
                continue

            if response.status_code == 200:
                return response.text

            if response.status_code == 400:
                data = self._parse_error_json(response)
                message = (data or {}).get("message", "")
                if "processed" in message:
                    raise YandexMetrikaDownloadError(
                        message="Report not ready yet: " + message,
                        response=response,
                    )

            if response.status_code in RATE_LIMIT_STATUS_CODES:
                error_type = self._detect_rate_limit_type(response)
                if self._is_daily_quota_error(error_type):
                    raise YandexMetrikaQuotaExceededError(
                        message=error_type,
                        response=response,
                    )

                if attempt < self.max_retries:
                    await asyncio.sleep(
                        self._retry_after_seconds(
                            response,
                            fallback_min=2.0,
                            fallback_max=5.0,
                        )
                    )
                    last_error = YandexMetrikaRateLimitError(
                        message=error_type,
                        response=response,
                    )
                    continue
                raise YandexMetrikaRateLimitError(
                    message=error_type + " (all retries exhausted)",
                    response=response,
                )

            if response.status_code >= 500 and attempt < self.max_retries:
                await self._asleep(attempt)
                continue

            raise YandexMetrikaApiError(
                message=self._extract_error_message(response),
                response=response,
                code=response.status_code,
            )

        raise last_error or YandexMetrikaError(
            "Failed to fetch text after {} retries".format(self.max_retries),
        )

    async def _asleep(self, attempt: int) -> None:
        base_sleep = min(2 ** attempt, 60)
        jitter = random.uniform(0, 0.5 * base_sleep)
        await asyncio.sleep(base_sleep + jitter)

    def _get_parallel_limiter(self):
        if not self.max_parallel_requests or self.max_parallel_requests <= 0:
            return None
        if self._parallel_limiter is None:
            self._parallel_limiter = asyncio.Semaphore(self.max_parallel_requests)
        return self._parallel_limiter

    async def _request_with_parallel_limit(self, func, *args, **kwargs):
        limiter = self._get_parallel_limiter()
        if limiter is None:
            return await func(*args, **kwargs)
        async with limiter:
            return await func(*args, **kwargs)

    @staticmethod
    def _parse_response(response) -> Any:
        content = response.text.strip()
        if not content:
            return {}
        try:
            import json
            return json.loads(content)
        except (ValueError, TypeError):
            return content

    @staticmethod
    def _extract_error_message(response) -> str:
        try:
            import json
            data = json.loads(response.text)
            if isinstance(data, dict):
                msg = data.get("message") or data.get("error_text", "")
                errors = data.get("errors")
                if errors and isinstance(errors, list):
                    for err in errors:
                        if err.get("message"):
                            return err["message"]
                if msg:
                    return msg
        except (ValueError, TypeError):
            pass
        return response.text[:500] if response.text else "Unknown error"

    @staticmethod
    def _parse_error_json(response) -> Optional[Dict[str, Any]]:
        try:
            import json
            return json.loads(response.text)
        except (ValueError, TypeError):
            return None

    @staticmethod
    def _detect_rate_limit_type(response) -> str:
        data = AsyncBaseClient._parse_error_json(response)
        if isinstance(data, dict):
            errors = data.get("errors") or []
            if isinstance(errors, list):
                error_types = [e.get("error_type", "") for e in errors if isinstance(e, dict)]
                known_types = {
                    "quota_requests_by_ip": "IP rate limit exceeded",
                    "quota_parallel_requests": "Parallel request limit exceeded (max 3)",
                    "quota_requests_by_uid": "Daily request limit exceeded (5000)",
                    "quota_requests_by_counter_id": "Counter daily limit exceeded",
                }
                for error_type in error_types:
                    if error_type in known_types:
                        return known_types[error_type]
                if error_types:
                    return "Rate limited: " + str(error_types[0])
        return "Rate limit exceeded (HTTP {})".format(response.status_code)

    @staticmethod
    def _is_daily_quota_error(error_type: str) -> bool:
        return (
            "Daily request limit exceeded" in error_type
            or "Counter daily limit" in error_type
        )

    @staticmethod
    def _retry_after_seconds(response, fallback_min: float = 2.0, fallback_max: float = 10.0):
        retry_after = response.headers.get("Retry-After")
        if retry_after:
            try:
                return max(0.0, float(retry_after))
            except ValueError:
                pass
        return random.uniform(fallback_min, fallback_max)
