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
    YandexMetrikaRateLimitError,
)
from ym_api_client.rate_limiter import TokenBucket

logger = logging.getLogger(__name__)

API_BASE_URL = "https://api-metrika.yandex.net"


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
    ):
        self.access_token = access_token
        self.max_retries = max_retries
        self.base_url = base_url.rstrip("/")
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self._rate_limiter = TokenBucket(rate=rate_limit_rps, burst=int(rate_limit_rps))
        self._client: Optional[Any] = None

    async def _get_client(self):
        if self._client is None:
            import httpx
            self._client = httpx.AsyncClient(
                http2=True,
                timeout=httpx.Timeout(self.connect_timeout, read=self.read_timeout),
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
            self._rate_limiter.acquire(block=True)

            try:
                response = await client.request(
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

            if response.status_code == 429:
                logger.warning(
                    "Rate limited (429) on %s %s, attempt %d/%d",
                    method, path, attempt, self.max_retries,
                )
                if attempt < self.max_retries:
                    await asyncio.sleep(random.uniform(2.0, 10.0))
                    last_error = YandexMetrikaRateLimitError(
                        message="Rate limited",
                        response=response,
                    )
                    continue
                raise last_error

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
            self._rate_limiter.acquire(block=True)

            try:
                response = await client.get(url, params=params)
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

            if response.status_code == 429:
                if attempt < self.max_retries:
                    await asyncio.sleep(random.uniform(2.0, 5.0))
                    last_error = YandexMetrikaRateLimitError(
                        message=self._extract_error_message(response),
                        response=response,
                    )
                    continue
                raise last_error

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
