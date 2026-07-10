# -*- coding: utf-8 -*-
"""
Base API client with HTTP session management, authentication,
retry logic, and rate limiting.
"""

import json
import logging
import random
import threading
import time
from typing import Any, Callable, Dict, List, Optional

import requests
from requests.adapters import HTTPAdapter

from ym_api_client.exceptions import (
    YandexMetrikaApiError,
    YandexMetrikaAuthError,
    YandexMetrikaDownloadError,
    YandexMetrikaError,
    YandexMetrikaQuotaExceededError,
    YandexMetrikaRateLimitError,
)
from ym_api_client.rate_limiter import TokenBucket

logger = logging.getLogger(__name__)

# Default timeouts (in seconds)
DEFAULT_CONNECT_TIMEOUT = 30
DEFAULT_READ_TIMEOUT = 180

# Base URL for all Yandex Metrika API calls
API_BASE_URL = "https://api-metrika.yandex.net"
RATE_LIMIT_STATUS_CODES = {420, 429}


class BaseApiClient:
    """Base HTTP client for Yandex Metrika APIs.

    Handles:
    - OAuth authentication
    - Connection pooling via requests.Session
    - Token bucket rate limiting
    - Exponential backoff with jitter on retries
    - Error classification (403, 420/429, 5xx)
    """

    def __init__(
        self,
        access_token: str,
        rate_limit_rps: float = 8.0,
        max_retries: int = 5,
        base_url: str = API_BASE_URL,
        connect_timeout: int = DEFAULT_CONNECT_TIMEOUT,
        read_timeout: int = DEFAULT_READ_TIMEOUT,
        pool_connections: int = 10,
        pool_maxsize: int = 10,
        pool_block: bool = False,
        max_parallel_requests: int = 3,
    ):
        """
        Args:
            access_token: OAuth token for Yandex Metrika.
            rate_limit_rps: Max requests per second (token bucket rate).
            max_retries: Max number of retry attempts.
            base_url: API base URL.
            connect_timeout: Connection timeout in seconds.
            read_timeout: Read timeout in seconds.
            pool_connections: Number of urllib3 connection pools to cache.
            pool_maxsize: Max pooled connections per host.
            pool_block: Block when the connection pool is exhausted.
            max_parallel_requests: Max simultaneous HTTP requests from this
                client. Yandex Metrika quota is 3 per user.
        """
        self.access_token = access_token
        self.max_retries = max_retries
        self.base_url = base_url.rstrip("/")
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.max_parallel_requests = max_parallel_requests

        # Rate limiter: stay below the 10 req/s Logs API limit
        self._rate_limiter = TokenBucket(rate=rate_limit_rps, burst=int(rate_limit_rps))
        self._parallel_limiter = (
            threading.BoundedSemaphore(max_parallel_requests)
            if max_parallel_requests and max_parallel_requests > 0
            else None
        )

        # Reusable HTTP session with connection pooling
        self._session = requests.Session()
        adapter = HTTPAdapter(
            pool_connections=pool_connections,
            pool_maxsize=pool_maxsize,
            pool_block=pool_block,
        )
        self._session.mount("https://", adapter)
        self._session.mount("http://", adapter)
        self._session.headers.update({
            "Authorization": "OAuth {}".format(access_token),
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Accept-Encoding": "gzip, deflate",
            "User-Agent": "ym-api-client/0.2.0",
        })

    def close(self):
        """Close the underlying HTTP session."""
        if self._session:
            self._session.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    # ---- Public request methods ----

    def get(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """Send a GET request with retries and rate limiting."""
        return self._request("GET", path, params=params)

    def post(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        data: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """Send a POST request with retries and rate limiting."""
        return self._request("POST", path, params=params, json=data)

    def delete(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """Send a DELETE request with retries and rate limiting."""
        return self._request("DELETE", path, params=params)

    # ---- Internal HTTP machinery ----

    def _build_url(self, path: str) -> str:
        path = path.lstrip("/")
        return "{}/{}".format(self.base_url, path)

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        json: Optional[Dict[str, Any]] = None,
    ) -> Any:
        """Execute an HTTP request with rate limiting, retries, and error handling.

        Retry strategy:
        - 420/429 (rate limit): sleep with jitter, then retry (up to max_retries)
        - 5xx (server error): sleep with exponential backoff + jitter
        - 403 (auth): raise immediately, no retry
        - 4xx (other client error): raise immediately
        """
        url = self._build_url(path)
        last_error = None

        for attempt in range(1, self.max_retries + 1):
            # Acquire rate limiter token before each request
            self._rate_limiter.acquire(block=True)

            try:
                response = self._with_parallel_limit(
                    self._session.request,
                    method=method.upper(),
                    url=url,
                    params=params,
                    json=json,
                    timeout=(self.connect_timeout, self.read_timeout),
                )
            except requests.exceptions.Timeout as e:
                logger.warning(
                    "Timeout on %s %s (attempt %d/%d): %s",
                    method, url, attempt, self.max_retries, e,
                )
                last_error = e
                # Timeout is retryable with backoff
                self._sleep(attempt)
                continue
            except requests.exceptions.ConnectionError as e:
                logger.warning(
                    "Connection error on %s %s (attempt %d/%d): %s",
                    method, url, attempt, self.max_retries, e,
                )
                last_error = e
                self._sleep(attempt)
                continue
            except requests.exceptions.RequestException as e:
                logger.error(
                    "Request failed on %s %s: %s", method, url, e,
                )
                raise YandexMetrikaError(str(e), response=None) from e

            # Successful response (2xx)
            if 200 <= response.status_code < 300:
                return self._parse_response(response)

            # HTTP 403 — authentication error, not retryable
            if response.status_code == 403:
                raise YandexMetrikaAuthError(
                    message=_extract_error_message(response),
                    response=response,
                )

            # HTTP 420/429 — rate/quota exceeded, retry with jitter when useful
            if response.status_code in RATE_LIMIT_STATUS_CODES:
                error_type = _detect_rate_limit_type(response)
                if _is_daily_quota_error(error_type):
                    raise YandexMetrikaQuotaExceededError(
                        message=error_type,
                        response=response,
                    )

                logger.warning(
                    "Rate limited (%d) on %s %s (%s), attempt %d/%d",
                    response.status_code, method, path, error_type, attempt, self.max_retries,
                )

                if attempt < self.max_retries:
                    time.sleep(_retry_after_seconds(response))
                    last_error = YandexMetrikaRateLimitError(
                        message=error_type,
                        response=response,
                    )
                    continue
                else:
                    raise YandexMetrikaRateLimitError(
                        message=error_type + " (all retries exhausted)",
                        response=response,
                    )

            # HTTP 4xx — other client errors, not retryable
            if 400 <= response.status_code < 500:
                raise YandexMetrikaApiError(
                    message=_extract_error_message(response),
                    response=response,
                    code=response.status_code,
                    errors=_parse_error_errors(response),
                )

            # HTTP 5xx — server error, retry with exponential backoff
            if response.status_code >= 500:
                logger.warning(
                    "Server error %d on %s %s (attempt %d/%d)",
                    response.status_code, method, path, attempt, self.max_retries,
                )
                if attempt < self.max_retries:
                    self._sleep(attempt)
                    last_error = YandexMetrikaApiError(
                        message=_extract_error_message(response),
                        response=response,
                        code=response.status_code,
                    )
                    continue
                else:
                    raise YandexMetrikaApiError(
                        message=_extract_error_message(response),
                        response=response,
                        code=response.status_code,
                    )

        # If we exhausted retries
        raise last_error or YandexMetrikaError(
            "Request failed after {} retries".format(self.max_retries),
        )

    def _sleep(self, attempt: int) -> None:
        """Sleep with exponential backoff and jitter for retry."""
        base_sleep = min(2 ** attempt, 60)  # cap at 60 seconds
        jitter = random.uniform(0, 0.5 * base_sleep)
        sleep_time = base_sleep + jitter
        logger.debug("Backoff: sleeping %.2fs (attempt %d)", sleep_time, attempt)
        time.sleep(sleep_time)

    @staticmethod
    def _parse_response(response: requests.Response) -> Any:
        """Parse JSON response, handling edge cases."""
        content = response.text.strip()
        if not content:
            return {}
        try:
            return json.loads(content)
        except json.JSONDecodeError:
            # Handle tab-separated responses (Logs API download)
            return content

    def get_text(self, path: str, params: Optional[Dict[str, Any]] = None) -> str:
        """Fetch a raw text response (used for Logs API parts download)."""
        url = self._build_url(path)
        last_error = None

        for attempt in range(1, self.max_retries + 1):
            self._rate_limiter.acquire(block=True)

            try:
                response = self._with_parallel_limit(
                    self._session.get,
                    url,
                    params=params,
                    timeout=(self.connect_timeout, self.read_timeout),
                )
            except requests.exceptions.RequestException as e:
                last_error = e
                self._sleep(attempt)
                continue

            if response.status_code == 200:
                return response.text

            # Handle "not ready yet" specifically for download
            if response.status_code == 400:
                error_data = _parse_error_json(response)
                message = (error_data or {}).get("message", "")
                if "processed" in message:
                    raise YandexMetrikaDownloadError(
                        message="Report not ready yet: " + message,
                        response=response,
                    )

            if response.status_code in RATE_LIMIT_STATUS_CODES:
                error_type = _detect_rate_limit_type(response)
                if _is_daily_quota_error(error_type):
                    raise YandexMetrikaQuotaExceededError(
                        message=error_type,
                        response=response,
                    )

                if attempt < self.max_retries:
                    time.sleep(_retry_after_seconds(response, fallback_min=2.0, fallback_max=5.0))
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
                self._sleep(attempt)
                last_error = YandexMetrikaApiError(
                    message=_extract_error_message(response),
                    response=response,
                    code=response.status_code,
                )
                continue

            raise YandexMetrikaApiError(
                message=_extract_error_message(response),
                response=response,
                code=response.status_code,
            )

        raise last_error or YandexMetrikaError(
            "Failed to fetch text after {} retries".format(self.max_retries),
        )

    def _with_parallel_limit(self, func: Callable[..., Any], *args, **kwargs) -> Any:
        """Run one HTTP call within the per-user parallel request quota."""
        if self._parallel_limiter is None:
            return func(*args, **kwargs)
        with self._parallel_limiter:
            return func(*args, **kwargs)


# ---- Helper functions ----


def _extract_error_message(response: requests.Response) -> str:
    """Extract a human-readable error message from an API response."""
    try:
        data = json.loads(response.text)
        if isinstance(data, dict):
            message = data.get("message") or data.get("error_text", "")
            errors = data.get("errors")
            if errors and isinstance(errors, list):
                for err in errors:
                    msg = err.get("message", "")
                    if msg:
                        return msg
            if message:
                return message
    except (json.JSONDecodeError, ValueError, TypeError):
        pass
    return response.text[:500] if response.text else "Unknown error"


def _parse_error_json(response: requests.Response) -> Optional[Dict[str, Any]]:
    """Try to parse error response body as JSON."""
    try:
        return json.loads(response.text)
    except (json.JSONDecodeError, ValueError, TypeError):
        return None


def _parse_error_errors(response: requests.Response) -> List[Dict[str, Any]]:
    """Extract structured errors list from error response."""
    data = _parse_error_json(response)
    if isinstance(data, dict):
        return data.get("errors", []) or []
    return []


def _detect_rate_limit_type(response: requests.Response) -> str:
    """Classify which rate limit was exceeded from the error body."""
    data = _parse_error_json(response)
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
            for et in error_types:
                if et in known_types:
                    return known_types[et]
            if error_types:
                return "Rate limited: " + str(error_types[0])
    return "Rate limit exceeded (HTTP {})".format(response.status_code)


def _is_daily_quota_error(error_type: str) -> bool:
    return "Daily request limit exceeded" in error_type or "Counter daily limit" in error_type


def _retry_after_seconds(
    response: requests.Response,
    fallback_min: float = 2.0,
    fallback_max: float = 10.0,
) -> float:
    retry_after = response.headers.get("Retry-After")
    if retry_after:
        try:
            return max(0.0, float(retry_after))
        except ValueError:
            pass
    return random.uniform(fallback_min, fallback_max)
