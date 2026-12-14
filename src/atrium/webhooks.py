"""Verifies a webhook Atrium sent, in the Standard Webhooks format: an HMAC-SHA256 of
``<webhook-id>.<webhook-timestamp>.<body>`` with the endpoint's ``whsec_`` secret. Pass the body
exactly as received (before any JSON parsing), then dedupe on ``webhook-id``."""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import time
from typing import Any, Mapping, Union, cast

from pydantic import TypeAdapter, ValidationError

from . import types
from ._errors import WebhookVerificationError
from ._events import UnknownEvent

__all__ = ["WebhookEvent", "verify_webhook"]

WebhookEvent = Union[
    types.WebhookRunCompleted,
    types.WebhookRunFailed,
    types.WebhookRunCancelled,
    types.WebhookRunInterrupted,
    types.WebhookRunWaiting,
    types.WebhookTestEvent,
    UnknownEvent,
]
"""A delivery's event: one of the typed events (``event.type`` names it), or ``UnknownEvent`` for a type
this SDK version doesn't know. A signed delivery of a new type is not an error: acknowledge it."""

_Known = Union[
    types.WebhookRunCompleted,
    types.WebhookRunFailed,
    types.WebhookRunCancelled,
    types.WebhookRunInterrupted,
    types.WebhookRunWaiting,
    types.WebhookTestEvent,
]
_known: TypeAdapter[Any] = TypeAdapter(_Known)  # pyright: ignore[reportArgumentType, reportUnknownVariableType]


def _header(headers: Mapping[str, str], name: str) -> str | None:
    for k, v in headers.items():
        if k.lower() == name and isinstance(v, str):  # pyright: ignore[reportUnnecessaryIsInstance]
            return v
    return None


def verify_webhook(
    raw_body: str | bytes,
    headers: Mapping[str, str],
    secret: str,
    *,
    tolerance: int = 300,
    now: int | None = None,
) -> WebhookEvent:
    """Checks the signature and returns the event; raises ``WebhookVerificationError`` otherwise.

    Whatever a sender puts in the headers or body, the only error raised is
    ``WebhookVerificationError``. The signature is checked over the bytes as received. An event of
    a type this SDK doesn't know comes back as ``UnknownEvent``.
    """
    msg_id = _header(headers, "webhook-id")
    ts = _header(headers, "webhook-timestamp")
    sigs = _header(headers, "webhook-signature")
    if not msg_id or not ts or not sigs:
        raise WebhookVerificationError("The webhook headers are missing.")
    current = int(time.time()) if now is None else now
    # isdigit() alone accepts "²" and other non-ASCII digits that int() then refuses.
    if not (ts.isascii() and ts.isdigit()) or abs(current - int(ts)) > tolerance:
        raise WebhookVerificationError("The webhook timestamp is too old or too far ahead.")
    if not secret.startswith("whsec_"):
        raise WebhookVerificationError("The secret must start with whsec_.")
    try:
        key = base64.b64decode(secret[len("whsec_") :], validate=True)
    except (binascii.Error, ValueError) as e:
        raise WebhookVerificationError("The secret is not valid base64.") from e
    try:
        body = raw_body.encode("utf-8") if isinstance(raw_body, str) else bytes(raw_body)
        signed = f"{msg_id}.{ts}.".encode() + body
    except (UnicodeError, TypeError) as e:
        raise WebhookVerificationError("The webhook could not be read.") from e
    expected = base64.b64encode(hmac.new(key, signed, hashlib.sha256).digest())
    # During a secret rotation two signatures are sent; either one will do. Compared as bytes: a
    # non-ASCII signature must be a mismatch, not a TypeError.
    ok = False
    for part in sigs.split(" "):
        version, _, sig = part.partition(",")
        if version == "v1" and hmac.compare_digest(sig.encode("utf-8", "replace"), expected):
            ok = True
    if not ok:
        raise WebhookVerificationError("The webhook signature does not match.")
    try:
        obj: Any = json.loads(body.decode("utf-8"))
    except ValueError as e:
        raise WebhookVerificationError("The webhook body is not JSON.") from e
    if not isinstance(obj, dict) or not isinstance(cast("dict[str, Any]", obj).get("type"), str):
        raise WebhookVerificationError("The webhook body is not an event (it has no type).")
    try:
        return _known.validate_python(obj)
    except ValidationError:
        return UnknownEvent.model_validate(obj)
