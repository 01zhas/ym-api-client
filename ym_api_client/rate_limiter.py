# -*- coding: utf-8 -*-
"""
Token-bucket rate limiter for Yandex Metrika API.

Yandex Metrika limits:
  - Logs API:  10 requests/second per IP
  - Reports:   30 requests/second per IP
  - Parallel:  3 concurrent requests per user
  - Daily:     5000 requests per user

We default to 8 req/s for Logs API to stay safely under the limit.
"""

import threading
import time
from typing import Optional


class TokenBucket:
    """Thread-safe token bucket rate limiter.

    Allows burst up to `burst` tokens, then refills at `rate` tokens/second.
    """

    def __init__(self, rate: float, burst: Optional[int] = None):
        """
        Args:
            rate: Tokens added per second (i.e., max sustained requests/sec).
            burst: Maximum accumulated tokens (defaults to rate, meaning no burst).
        """
        self.rate = float(rate)
        self.burst = float(burst) if burst is not None else self.rate
        self._tokens = self.burst
        self._last_refill = time.monotonic()
        self._lock = threading.Lock()

    def _refill(self):
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(self.burst, self._tokens + elapsed * self.rate)
        self._last_refill = now

    def acquire(self, block: bool = True) -> bool:
        """Acquire one token.

        Args:
            block: If True, block until token is available.
                   If False, return False immediately if no token.

        Returns:
            True if token acquired, False otherwise.
        """
        with self._lock:
            self._refill()
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return True
            if not block:
                return False

            # Calculate wait time
            deficit = 1.0 - self._tokens
            wait_time = deficit / self.rate

        # Release lock while sleeping to allow refill from other threads
        time.sleep(wait_time)

        with self._lock:
            self._refill()
            self._tokens -= 1.0
            return True

    def __enter__(self):
        self.acquire(block=True)
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass


class AsyncTokenBucket:
    """Async token bucket rate limiter.

    Same behavior as TokenBucket, but waits with asyncio.sleep so async clients
    do not block the event loop while throttling.
    """

    def __init__(self, rate: float, burst: Optional[int] = None):
        self.rate = float(rate)
        self.burst = float(burst) if burst is not None else self.rate
        self._tokens = self.burst
        self._last_refill = time.monotonic()
        self._lock = None

    def _refill(self):
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(self.burst, self._tokens + elapsed * self.rate)
        self._last_refill = now

    async def acquire(self, block: bool = True) -> bool:
        """Acquire one token without blocking the event loop."""
        import asyncio

        if self._lock is None:
            self._lock = asyncio.Lock()

        while True:
            async with self._lock:
                self._refill()
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return True
                if not block:
                    return False

                deficit = 1.0 - self._tokens
                wait_time = deficit / self.rate

            await asyncio.sleep(wait_time)
