"""Errors the SDK raises. The API key never appears in one."""

from __future__ import annotations

from typing import Any, Mapping, cast

import httpx

__all__ = [
    "APIConnectionError",
    "APIError",
    "APITimeoutError",
    "AtriumError",
    "AuthenticationError",
    "BadRequestError",
    "ConflictError",
    "InsufficientCreditsError",
    "InternalServerError",
    "InvalidResponseError",
    "NotFoundError",
    "PermissionDeniedError",
    "RateLimitError",
    "StreamError",
    "WebhookVerificationError",
    "WorkspaceUnavailableError",
]


class AtriumError(Exception):
    """The base of every error this SDK raises."""


class APIError(AtriumError):
    """The API answered with an error: ``status``, a stable ``code``, ``message``, ``request_id``."""

    status: int
    code: str
    message: str
    request_id: str | None
    fields: list[dict[str, str]]
    headers: httpx.Headers

    def __init__(self, status: int, body: Mapping[str, Any] | None, headers: httpx.Headers) -> None:
        body = body or {}
        self.status = status
        self.code = str(body.get("code") or "unknown")
        self.message = str(body.get("message") or f"The API answered {status}.")
        self.request_id = body.get("request_id") or headers.get("x-request-id")
        fields = body.get("fields")
        self.fields = cast("list[dict[str, str]]", fields) if isinstance(fields, list) else []
        self.headers = headers
        super().__init__(self.message)

    def __repr__(self) -> str:
        return f"{type(self).__name__}(status={self.status}, code={self.code!r}, request_id={self.request_id!r})"


class BadRequestError(APIError):
    """400: the request was malformed; ``fields`` names what to fix."""


class AuthenticationError(APIError):
    """401: the key is missing, wrong, revoked, expired or no longer acts for its person."""


class InsufficientCreditsError(APIError):
    """402: the workspace has no credits left."""


class PermissionDeniedError(APIError):
    """403: refused. ``code`` says why: ``forbidden`` (role), ``insufficient_scope`` (key) and others."""


class NotFoundError(APIError):
    """404: it doesn't exist, or the key's person can't see it."""


class ConflictError(APIError):
    """409: a conflict. ``retryable`` is true only while the same idempotency key is being handled."""

    @property
    def retryable(self) -> bool:
        return self.code == "idempotency_in_progress"


class WorkspaceUnavailableError(APIError):
    """410 or 423: the workspace is being deleted or is suspended."""


class RateLimitError(APIError):
    """429: too many requests; the SDK has already waited and retried."""


class InternalServerError(APIError):
    """5xx: the API failed or is unavailable."""


class StreamError(APIError):
    """A failure the API reported in the middle of a run's event stream.

    The stream's own HTTP status was 200, so ``status`` is made to fit the error instead: 503 for a
    code ending in ``_unavailable``, 500 for any other.
    """

    @classmethod
    def from_event(cls, body: Mapping[str, Any] | None, headers: httpx.Headers) -> StreamError:
        code = str((body or {}).get("code") or "")
        return cls(503 if code.endswith("_unavailable") else 500, body, headers)


class InvalidResponseError(AtriumError):
    """The API answered, but with something this SDK could not read (a body that is not JSON or does
    not fit the expected model, an event that does not parse)."""


class APIConnectionError(AtriumError):
    """The API couldn't be reached."""


class APITimeoutError(APIConnectionError):
    """The API didn't answer in time."""


class WebhookVerificationError(AtriumError):
    """A webhook's signature is missing, wrong or too old: answer 400 and don't act on it."""


def error_for(status: int, body: Any, headers: httpx.Headers) -> APIError:
    """The error for an answer, by status."""
    inner: Any = cast("dict[str, Any]", body).get("error") if isinstance(body, dict) else None
    parsed = cast("dict[str, Any]", inner) if isinstance(inner, dict) else None
    kind: type[APIError]
    if status == 400:
        kind = BadRequestError
    elif status == 401:
        kind = AuthenticationError
    elif status == 402:
        kind = InsufficientCreditsError
    elif status == 403:
        kind = PermissionDeniedError
    elif status == 404:
        kind = NotFoundError
    elif status == 409:
        kind = ConflictError
    elif status in (410, 423):
        kind = WorkspaceUnavailableError
    elif status == 429:
        kind = RateLimitError
    elif status >= 500:
        kind = InternalServerError
    else:
        kind = APIError
    return kind(status, parsed, headers)
