# -*- coding: utf-8 -*-

__author__ = "im01zhas"
__email__ = "im01zhas@users.noreply.github.com"
__version__ = "0.2.0"

from ym_api_client.client import YandexMetrikaClient
from ym_api_client.exceptions import (
    YandexMetrikaApiError,
    YandexMetrikaAuthError,
    YandexMetrikaDownloadError,
    YandexMetrikaError,
    YandexMetrikaQuotaExceededError,
    YandexMetrikaRateLimitError,
)

__all__ = [
    "YandexMetrikaClient",
    "YandexMetrikaError",
    "YandexMetrikaAuthError",
    "YandexMetrikaRateLimitError",
    "YandexMetrikaApiError",
    "YandexMetrikaDownloadError",
    "YandexMetrikaQuotaExceededError",
]

# Optional async imports
try:
    from ym_api_client.async_base import AsyncBaseClient  # noqa: F401
    from ym_api_client.async_logs_api import AsyncLogsApiClient  # noqa: F401

    class AsyncYandexMetrikaClient:
        """Async Yandex Metrika client with HTTP/2 support.

        Requires: pip install ym-api-client[async]

        Usage::

            from ym_api_client import AsyncYandexMetrikaClient

            async with AsyncYandexMetrikaClient(access_token="token") as client:
                data = await client.logs.download_visits("123", "2026-06-01", "2026-06-07")

            # Parallel downloads with HTTP/2 multiplexing:
            results = await client.logs.fetch_visits_parallel(
                ["111", "222"], "2026-06-01", "2026-06-07",
            )
        """

        def __init__(
            self,
            access_token: str,
            rate_limit_rps: float = 8.0,
            max_retries: int = 5,
            base_url: str = "https://api-metrika.yandex.net",
            connect_timeout: int = 30,
            read_timeout: int = 180,
            max_connections: int = 20,
            max_keepalive_connections: int = 10,
            max_parallel_requests: int = 3,
        ):
            self._base = AsyncBaseClient(
                access_token=access_token,
                rate_limit_rps=rate_limit_rps,
                max_retries=max_retries,
                base_url=base_url,
                connect_timeout=connect_timeout,
                read_timeout=read_timeout,
                max_connections=max_connections,
                max_keepalive_connections=max_keepalive_connections,
                max_parallel_requests=max_parallel_requests,
            )
            self.logs = AsyncLogsApiClient(self._base)

        async def close(self):
            await self._base.close()

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc_val, exc_tb):
            await self.close()

except ImportError:
    pass
