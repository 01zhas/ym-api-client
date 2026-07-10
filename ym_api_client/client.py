# -*- coding: utf-8 -*-
"""
Main entry point for ym-api-client.

YandexMetrikaClient provides access to Logs API, Management API,
and Stats API through a single unified client.
"""

import logging

from ym_api_client.base import BaseApiClient
from ym_api_client.logs_api import LogsApiClient
from ym_api_client.management_api import ManagementApiClient

logger = logging.getLogger(__name__)


class YandexMetrikaClient:
    """Main client for Yandex Metrika APIs.

    Usage::

        from ym_api_client import YandexMetrikaClient

        client = YandexMetrikaClient(access_token="your_token")

        # Logs API
        visits = client.logs.download_visits("12345", "2026-06-01", "2026-06-07")

        # Multiple counters in parallel
        results = client.logs.fetch_visits_parallel(
            ["111", "222"], "2026-06-01", "2026-06-07", max_workers=3,
        )

        # Management API
        counters = client.management.list_counters()
    """

    def __init__(
        self,
        access_token: str,
        rate_limit_rps: float = 8.0,
        max_retries: int = 5,
        base_url: str = "https://api-metrika.yandex.net",
        connect_timeout: int = 30,
        read_timeout: int = 180,
        pool_connections: int = 10,
        pool_maxsize: int = 10,
        pool_block: bool = False,
        max_parallel_requests: int = 3,
    ):
        """
        Args:
            access_token: OAuth token for Yandex Metrika.
            rate_limit_rps: Max requests per second (default: 8, Logs API limit is 10).
            max_retries: Max retry attempts for failed requests.
            base_url: API base URL.
            connect_timeout: Connection timeout in seconds.
            read_timeout: Read timeout in seconds.
            pool_connections: Number of urllib3 connection pools to cache.
            pool_maxsize: Max pooled connections per host.
            pool_block: Block when the connection pool is exhausted.
            max_parallel_requests: Max simultaneous HTTP requests from this client.
        """
        self._base = BaseApiClient(
            access_token=access_token,
            rate_limit_rps=rate_limit_rps,
            max_retries=max_retries,
            base_url=base_url,
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
            pool_connections=pool_connections,
            pool_maxsize=pool_maxsize,
            pool_block=pool_block,
            max_parallel_requests=max_parallel_requests,
        )

        # API sub-clients
        self.logs = LogsApiClient(self._base)
        self.management = ManagementApiClient(self._base)

    def close(self):
        """Close underlying HTTP session."""
        self._base.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
