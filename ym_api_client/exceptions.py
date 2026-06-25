# -*- coding: utf-8 -*-
"""
Custom exceptions for the Yandex Metrika API client.
"""


class YandexMetrikaError(Exception):
    """Base exception for all Yandex Metrika API errors."""

    def __init__(self, message=None, response=None):
        self.response = response
        self.message = message or str(response) if response else None
        super().__init__(self.message)

    def __str__(self):
        if self.response is not None:
            try:
                status = self.response.status_code
                return "HTTP {}: {}".format(status, self.message or self.response.text)
            except Exception:
                pass
        return self.message or "Yandex Metrika API error"


class YandexMetrikaAuthError(YandexMetrikaError):
    """Authentication error (HTTP 403 or invalid token)."""


class YandexMetrikaRateLimitError(YandexMetrikaError):
    """Rate limit exceeded (HTTP 429)."""


class YandexMetrikaQuotaExceededError(YandexMetrikaError):
    """Daily quota exceeded for the user or counter."""


class YandexMetrikaApiError(YandexMetrikaError):
    """Generic API error with structured error info."""

    def __init__(self, message=None, response=None, code=None, errors=None):
        super().__init__(message=message, response=response)
        self.code = code
        self.errors = errors or []

    def __str__(self):
        return "code={}, message={}, errors={}".format(
            self.code, self.message, self.errors
        )


class YandexMetrikaDownloadError(YandexMetrikaError):
    """Error during report download (not ready yet or already cleaned)."""
