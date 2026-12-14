"""The official Python SDK for the Atrium API: run agents and manage your workspace, as far as
your role allows.

    from atrium import Atrium

    client = Atrium()  # reads ATRIUM_API_KEY and ATRIUM_BASE_URL
    run = client.runs.create_and_wait(agent_id, input="Summarise yesterday's tickets")
"""

from . import types
from ._base import NOT_GIVEN, NotGiven, RequestOptions
from ._client import AsyncAtrium, Atrium
from ._errors import (
    APIConnectionError,
    APIError,
    APITimeoutError,
    AtriumError,
    AuthenticationError,
    BadRequestError,
    ConflictError,
    InsufficientCreditsError,
    InternalServerError,
    InvalidResponseError,
    NotFoundError,
    PermissionDeniedError,
    RateLimitError,
    StreamError,
    WebhookVerificationError,
    WorkspaceUnavailableError,
)
from ._events import UnknownEvent
from ._pagination import AsyncPage, SyncPage
from ._resources import API_VERSION
from ._streaming import AsyncRunStream, RunEvent, RunStream
from ._version import __version__
from .webhooks import WebhookEvent, verify_webhook

__all__ = [
    "API_VERSION",
    "APIConnectionError",
    "APIError",
    "APITimeoutError",
    "AsyncAtrium",
    "AsyncPage",
    "AsyncRunStream",
    "Atrium",
    "AtriumError",
    "AuthenticationError",
    "BadRequestError",
    "ConflictError",
    "InsufficientCreditsError",
    "InternalServerError",
    "InvalidResponseError",
    "NOT_GIVEN",
    "NotFoundError",
    "NotGiven",
    "PermissionDeniedError",
    "RateLimitError",
    "RequestOptions",
    "RunEvent",
    "RunStream",
    "StreamError",
    "SyncPage",
    "UnknownEvent",
    "WebhookEvent",
    "WebhookVerificationError",
    "WorkspaceUnavailableError",
    "__version__",
    "types",
    "verify_webhook",
]
