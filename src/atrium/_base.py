"""Pieces the generated resource methods and the clients share."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Generator, Literal, Mapping, TypedDict, TypeVar, cast
from urllib.parse import quote

import httpx
from pydantic import BaseModel, ValidationError

from ._errors import AtriumError, InvalidResponseError

M = TypeVar("M", bound=BaseModel)


def validate_model(model: type[M], body: Any) -> M:
    """The model for an answer, or ``InvalidResponseError`` when the answer does not fit it."""
    try:
        return model.model_validate(body)
    except ValidationError:
        raise InvalidResponseError(f"The API's answer did not fit {model.__name__}.") from None

__all__ = ["NOT_GIVEN", "validate_model", "NotGiven", "Request", "RequestOptions", "body_of", "query_of", "quote_path"]

_HEADER_NAME = re.compile(r"^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
_HEADER_VALUE = re.compile(r"^[\t\x20-\x7e\x80-\xff]*$")


def checked_headers(headers: Mapping[str, str] | None, where: str) -> dict[str, str]:
    """Header names lower-cased and values checked, so two spellings of one name can't both be sent.

    Errors name the header, never its value: a transport library's own error would quote the value
    (the API key, for ``authorization``).
    """
    out: dict[str, str] = {}
    for name, value in (headers or {}).items():
        if not _HEADER_NAME.match(name):
            raise AtriumError(f"A header name in {where} is not valid.")
        if not isinstance(value, str) or not _HEADER_VALUE.match(value):  # pyright: ignore[reportUnnecessaryIsInstance]
            raise AtriumError(f'The value of the "{name.lower()}" header in {where} holds characters a header cannot.')
        out[name.lower()] = value.strip()
    return out


class Secret:
    """Holds the API key. Printing it, in a traceback or a repr, shows only a mask."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        self._value = value

    def reveal(self) -> str:
        return self._value

    def __repr__(self) -> str:
        return "Secret('****')"

    __str__ = __repr__

    def __reduce__(self) -> str:
        raise TypeError("An API key is not copied or pickled.")


class BearerAuth(httpx.Auth):
    """Adds ``Authorization: Bearer <key>`` as the request is sent, so no variable in the SDK's own
    frames ever holds the token (a traceback that shows locals can't print it)."""

    def __init__(self, key: Secret) -> None:
        self._key = key

    def auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        request.headers["authorization"] = f"Bearer {self._key.reveal()}"
        yield request

    def __repr__(self) -> str:
        return "BearerAuth(key=Secret('****'))"



class NotGiven:
    """Marks an argument left out, as opposed to one set to ``None`` (which clears a field)."""

    _instance: NotGiven | None = None

    def __new__(cls) -> NotGiven:
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __bool__(self) -> Literal[False]:
        return False

    def __repr__(self) -> str:
        return "NOT_GIVEN"


NOT_GIVEN = NotGiven()


class RequestOptions(TypedDict, total=False):
    """Per-call settings."""

    idempotency_key: str
    """For creates: a key of your own, to make a retry of your own call safe. One is made otherwise."""
    timeout: float
    """Seconds one attempt may take in all (connecting, waiting and reading the answer); a retry gets
    a fresh allowance."""
    max_retries: int
    headers: Mapping[str, str]


@dataclass(frozen=True)
class Request:
    """One API call, as a resource method describes it."""

    method: Literal["GET", "POST", "PATCH", "PUT", "DELETE"]
    path: str
    query: dict[str, Any] | None = None
    body: dict[str, Any] | None = None
    idempotent: bool = False
    """Honours ``Idempotency-Key``: the SDK sends one, so connection failures can be retried."""
    safe: bool = False
    """Safe to send twice: reads, updates, deletes, idempotent creates, run stops."""
    headers: dict[str, str] = field(default_factory=lambda: cast("dict[str, str]", {}))


def quote_path(value: object) -> str:
    """A path segment, escaped so an id can't change the path. Empty ids, ``.`` and ``..`` are
    refused: they survive escaping and URL normalisation would rewrite the path."""
    text = str(value)
    if text in ("", ".", ".."):
        raise AtriumError("An id in the request path is empty or not a valid id.")
    return quote(text, safe="")


def query_of(values: dict[str, Any]) -> dict[str, Any]:
    """Query parameters that were given (``None`` leaves one out)."""
    return {k: v for k, v in values.items() if v is not None and not isinstance(v, NotGiven)}


def _plain(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json", exclude_unset=True)
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in cast("list[Any]", value)]
    if isinstance(value, dict):
        return {str(k): _plain(v) for k, v in cast("dict[Any, Any]", value).items()}
    return value


def body_of(values: dict[str, Any]) -> dict[str, Any]:
    """Body fields that were given; ``None`` is sent, to clear a field that allows it."""
    return {k: _plain(v) for k, v in values.items() if not isinstance(v, NotGiven)}
