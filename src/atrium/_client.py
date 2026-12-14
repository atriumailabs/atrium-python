"""The Atrium clients. Each resource (``client.agents``, ``client.runs``, ...) has one method per API
operation, generated from the OpenAPI document; a call does only what the key's person may do in
Atrium and the key's scopes allow. The transport (key, retries, idempotency, errors) is here."""

from __future__ import annotations

import asyncio
import email.utils
import os
import random
import time
import uuid
from datetime import datetime
from contextlib import aclosing, asynccontextmanager, closing, contextmanager
from typing import Any, AsyncGenerator, Callable, Generator, Mapping, TypeVar
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel

from . import _resources as R
from . import types
from ._base import (
    NOT_GIVEN,
    BearerAuth,
    NotGiven,
    Request,
    RequestOptions,
    Secret,
    checked_headers,
    quote_path,
    validate_model,
)
from ._errors import APIConnectionError, APIError, APITimeoutError, AtriumError, InvalidResponseError, error_for
from ._pagination import AsyncPage, SyncPage
from ._resources import API_VERSION
from ._streaming import AsyncRunStream, RunStream
from ._version import __version__
from .webhooks import WebhookEvent, verify_webhook

__all__ = ["AsyncAtrium", "Atrium"]

T = TypeVar("T", bound=BaseModel)
M = TypeVar("M", bound=BaseModel)

_RETRY_STATUSES = frozenset({408, 500, 502, 503, 504})
_MAX_RETRY_WAIT = 60.0
_FINAL_STATUSES = frozenset({"completed", "failed", "cancelled", "interrupted"})
_BODY_HEADERS = frozenset({"content-encoding", "content-length", "transfer-encoding"})


def _checked_base_url(raw: str) -> str:
    """``https``, except for a local development address."""
    parts = urlsplit(raw)
    host = parts.hostname or ""
    local = host in ("localhost", "127.0.0.1", "::1") or host.endswith(".localhost")
    if parts.scheme not in ("http", "https") or not host:
        raise AtriumError("The base URL is not a valid address. Copy it from the Developer page in Atrium.")
    if parts.scheme != "https" and not local:
        raise AtriumError("The base URL must use https (http only for a local development address).")
    if parts.username or parts.password:
        raise AtriumError("The base URL must not hold a user name or password.")
    return raw.rstrip("/")


def _http_date_in(value: str) -> float:
    """Seconds until an HTTP date, or -1 when it isn't one."""
    try:
        when: datetime = email.utils.parsedate_to_datetime(value)  # pyright: ignore[reportUnknownMemberType]
    except (TypeError, ValueError):
        return -1.0
    return when.timestamp() - time.time()


def retry_delay(attempt: int, headers: httpx.Headers | None = None) -> float | None:
    """Seconds to wait before retry ``attempt`` (0-based): ``Retry-After`` when sent, else back-off.

    ``None`` means the API asked for longer than the 60 s cap: don't wait, give up."""
    after: str | None = headers.get("retry-after") if headers is not None else None
    if after:
        try:
            secs = float(after)
        except ValueError:
            secs = _http_date_in(after)
        if secs >= 0:
            return None if secs > _MAX_RETRY_WAIT else secs
    base = min(0.5 * 2**attempt, 8.0)
    return base * (0.75 + random.random() * 0.25)


class _Base:
    _http: Any

    def __init__(
        self,
        *,
        api_key: str | None,
        base_url: str | None,
        timeout: float,
        max_retries: int,
        default_headers: Mapping[str, str] | None,
    ) -> None:
        key = (api_key or os.environ.get("ATRIUM_API_KEY") or "").strip()
        if not key:
            raise AtriumError("No API key: pass api_key or set ATRIUM_API_KEY.")
        if not key.isascii() or not key.isprintable() or " " in key:
            raise AtriumError("The API key holds spaces, line breaks or other characters a key never has.")
        base = base_url or os.environ.get("ATRIUM_BASE_URL")
        if not base:
            raise AtriumError("No API address: pass base_url or set ATRIUM_BASE_URL (it ends in /public/v1).")
        # The key lives in a masked wrapper and is added to each request by `BearerAuth`.
        self._auth = BearerAuth(Secret(key))
        self.base_url = _checked_base_url(base)
        self.timeout = timeout
        self.max_retries = max_retries
        self._default_headers = checked_headers(default_headers, "default_headers")

    def __repr__(self) -> str:
        return f"{type(self).__name__}(base_url={self.base_url!r})"

    def _headers(self, request: Request, options: RequestOptions | None, idempotency_key: str | None) -> dict[str, str]:
        """Request headers, one per name; ours win over anything sent under another capitalisation.
        The authorization header is added by `BearerAuth`, not here."""
        h = {
            "user-agent": f"atrium-sdk-python/{__version__}",
            **self._default_headers,
            **checked_headers(request.headers, "the call"),
            **checked_headers((options or {}).get("headers"), "the request options"),
            "accept": "application/json",
            "atrium-version": API_VERSION,
        }
        h.pop("authorization", None)
        if idempotency_key:
            h["idempotency-key"] = idempotency_key
        return h

    def _url(self, path: str) -> str:
        return f"{self.base_url}{path}"

    @staticmethod
    def _idempotency_key(request: Request, options: RequestOptions | None) -> str | None:
        # One key for every attempt of this call, so a retry can't do the work twice.
        if not request.idempotent:
            return None
        return (options or {}).get("idempotency_key") or str(uuid.uuid4())

    @staticmethod
    def _retry(request: Request, res: httpx.Response, code: str) -> bool:
        # A 429 was refused before any work, and the same key still being handled is waiting work.
        return (
            res.status_code == 429
            or (res.status_code == 409 and code == "idempotency_in_progress")
            or (request.safe and res.status_code in _RETRY_STATUSES)
        )

    def _handle(self, request: Request, res: httpx.Response, attempt: int, retries: int) -> float | None:
        """``None`` when the answer is final and good; seconds to wait before a retry; raises the API's
        error when it is final and bad."""
        if res.is_success:
            return None
        # A retried delete that finds nothing: the first attempt had done it before its answer was lost.
        if res.status_code == 404 and request.method == "DELETE" and attempt > 0:
            return None
        error = self._error(res)
        if self._retry(request, res, error.code) and attempt < retries:
            delay = retry_delay(attempt, res.headers)
            if delay is not None:  # asked to wait longer than the cap: give up now instead
                return delay
        raise error

    @staticmethod
    def _transport_failed(request: Request, e: BaseException, attempt: int, retries: int) -> float:
        """Seconds to wait before retrying a call that got no answer, or raises the SDK's error.
        Without an answer we can't know whether the API did the work: retry only what's safe.
        The error names the kind of failure only: a transport library's message could quote a header."""
        if request.safe and attempt < retries:
            return retry_delay(attempt) or 0.0
        if isinstance(e, (httpx.TimeoutException, asyncio.TimeoutError)):
            raise APITimeoutError("The API did not answer in time.") from None
        raise APIConnectionError(f"Could not reach the API ({type(e).__name__}).") from None

    @staticmethod
    def _decode(res: httpx.Response) -> Any:
        if res.status_code == 204 or not res.content or not res.is_success:
            return None
        try:
            return res.json()
        except ValueError:
            raise InvalidResponseError("The API answered with something that is not JSON.") from None

    @staticmethod
    def _error(res: httpx.Response) -> APIError:
        try:
            body = res.json()
        except ValueError:
            body = None
        return error_for(res.status_code, body, res.headers)

    @staticmethod
    def _stream_headers(headers: dict[str, str], last_event_id: str | None) -> dict[str, str]:
        headers = {**headers, "accept": "text/event-stream", "accept-encoding": "identity"}
        if last_event_id:
            headers["last-event-id"] = last_event_id
        return headers

    @staticmethod
    def _stream_timeout(idle: float | None) -> httpx.Timeout:
        # No total limit: the read timeout is an idle timeout (the API sends a heartbeat every 15 s).
        return httpx.Timeout(connect=30.0, read=idle or None, write=30.0, pool=30.0)

    @staticmethod
    def _buffered(res: httpx.Response, body: bytes) -> httpx.Response:
        """The answer with its body read (and any content-encoding already undone)."""
        keep = [(k, v) for k, v in res.headers.multi_items() if k.lower() not in _BODY_HEADERS]
        return httpx.Response(res.status_code, headers=keep, content=body, request=res.request)


def _clip(options: RequestOptions | None, default: float, deadline: float | None) -> RequestOptions | None:
    """The call's options with its per-attempt timeout cut to what is left of an overall deadline."""
    if deadline is None:
        return options
    left = deadline - time.monotonic()
    if left <= 0:
        raise APITimeoutError("The run did not finish in time.")
    merged: RequestOptions = {**(options or {})}
    merged["timeout"] = min((options or {}).get("timeout", default), left)
    return merged


class Runs(R.Runs):
    _client: Atrium

    def stream(
        self,
        run_id: str,
        *,
        last_event_id: str | None = None,
        start_wait: float = 60.0,
        max_reconnects: int = 5,
        idle_timeout: float | None = 60.0,
        reconnect_delay: Callable[[int], float] | None = None,
    ) -> RunStream:
        """The run's events as they happen, resuming by itself; ends with the run's final event.

        ``max_reconnects`` counts reconnects in a row that brought no event. ``idle_timeout`` is the
        seconds of silence (the API sends a heartbeat every 15 s) after which the connection counts as
        lost and is resumed. A stream has no total time limit.
        """
        return RunStream(
            self._client,
            run_id,
            last_event_id=last_event_id,
            start_wait=start_wait,
            max_reconnects=max_reconnects,
            idle_timeout=idle_timeout,
            reconnect_delay=reconnect_delay,
        )

    def create_and_wait(
        self,
        agent_id: str,
        *,
        input: str,
        conversation_id: str | NotGiven = NOT_GIVEN,
        metadata: dict[str, str] | NotGiven = NOT_GIVEN,
        start_wait: float = 60.0,
        timeout: float | None = None,
        options: RequestOptions | None = None,
    ) -> types.Run:
        """Starts a run and waits until it finishes or needs an answer, then returns it.

        Check ``status``: ``waiting`` means ``pending`` says what it needs. Takes every field of
        ``runs.create``. ``timeout`` is the seconds the whole call may take, from starting the run to
        getting it back: when it runs out the call raises ``APITimeoutError`` (the run itself keeps
        going). There is no limit by default. Each request inside has the usual per-attempt timeout
        too. A sync call can't be interrupted from outside; use ``timeout`` (or the async client).
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        run = self.create(
            agent_id,
            input=input,
            conversation_id=conversation_id,
            metadata=metadata,
            options=_clip(options, self._client.timeout, deadline),
        )
        if run.status in _FINAL_STATUSES:
            return run
        stream = RunStream(self._client, run.id, start_wait=start_wait, deadline=deadline)
        # `closing` releases the connection at once when we stop reading.
        with closing(stream):
            for event in stream:
                if event.type in ("approval.requested", "clarify.requested"):
                    break
        return self.get(run.id, options=_clip(options, self._client.timeout, deadline))


class AsyncRuns(R.AsyncRuns):
    _client: AsyncAtrium

    def stream(
        self,
        run_id: str,
        *,
        last_event_id: str | None = None,
        start_wait: float = 60.0,
        max_reconnects: int = 5,
        idle_timeout: float | None = 60.0,
        reconnect_delay: Callable[[int], float] | None = None,
    ) -> AsyncRunStream:
        """The run's events as they happen, resuming by itself; ends with the run's final event."""
        return AsyncRunStream(
            self._client,
            run_id,
            last_event_id=last_event_id,
            start_wait=start_wait,
            max_reconnects=max_reconnects,
            idle_timeout=idle_timeout,
            reconnect_delay=reconnect_delay,
        )

    async def create_and_wait(
        self,
        agent_id: str,
        *,
        input: str,
        conversation_id: str | NotGiven = NOT_GIVEN,
        metadata: dict[str, str] | NotGiven = NOT_GIVEN,
        start_wait: float = 60.0,
        timeout: float | None = None,
        options: RequestOptions | None = None,
    ) -> types.Run:
        """Starts a run and waits until it finishes or needs an answer, then returns it.

        Takes every field of ``runs.create``. ``timeout`` is the seconds the whole call may take; when
        it runs out the call raises ``APITimeoutError`` (the run itself keeps going). Cancelling the
        task cancels the call and releases the stream.
        """
        try:
            return await asyncio.wait_for(
                self._create_and_wait(agent_id, input, conversation_id, metadata, start_wait, options), timeout
            )
        except asyncio.TimeoutError:
            raise APITimeoutError("The run did not finish in time.") from None

    async def _create_and_wait(
        self,
        agent_id: str,
        input: str,
        conversation_id: str | NotGiven,
        metadata: dict[str, str] | NotGiven,
        start_wait: float,
        options: RequestOptions | None,
    ) -> types.Run:
        run = await self.create(agent_id, input=input, conversation_id=conversation_id, metadata=metadata, options=options)
        if run.status in _FINAL_STATUSES:
            return run
        # `aclosing` releases the connection at once when we stop reading.
        async with aclosing(self.stream(run.id, start_wait=start_wait).__aiter__()) as events:
            async for event in events:
                if event.type in ("approval.requested", "clarify.requested"):
                    break
        return await self.get(run.id, options=options)


class Webhooks(R.Webhooks):
    @staticmethod
    def verify(
        raw_body: str | bytes,
        headers: Mapping[str, str],
        secret: str,
        *,
        tolerance: int = 300,
        now: int | None = None,
    ) -> WebhookEvent:
        """Checks a delivery's signature and returns its event. See ``atrium.verify_webhook``."""
        return verify_webhook(raw_body, headers, secret, tolerance=tolerance, now=now)


class AsyncWebhooks(R.AsyncWebhooks):
    @staticmethod
    def verify(
        raw_body: str | bytes,
        headers: Mapping[str, str],
        secret: str,
        *,
        tolerance: int = 300,
        now: int | None = None,
    ) -> WebhookEvent:
        """Checks a delivery's signature and returns its event. See ``atrium.verify_webhook``."""
        return verify_webhook(raw_body, headers, secret, tolerance=tolerance, now=now)


class Atrium(_Base):
    """The Atrium API client. ``Atrium()`` reads ``ATRIUM_API_KEY`` and ``ATRIUM_BASE_URL``.

    ``timeout`` is the seconds each attempt may take in all (connecting, waiting and reading the
    answer; a retry gets a fresh allowance). A ``http_client`` you pass in is yours: ``close()`` leaves it open.
    """

    activity: R.Activity
    agents: R.Agents
    audit: R.Audit
    billing: R.Billing
    channels: R.Channels
    connected_agents: R.ConnectedAgents
    connectors: R.Connectors
    conversations: R.Conversations
    marketplace: R.Marketplace
    me: R.Me
    members: R.Members
    runs: Runs
    service_accounts: R.ServiceAccounts
    teams: R.Teams
    usage: R.Usage
    webhooks: Webhooks

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        timeout: float = 60.0,
        max_retries: int = 2,
        default_headers: Mapping[str, str] | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        super().__init__(
            api_key=api_key,
            base_url=base_url,
            timeout=timeout,
            max_retries=max_retries,
            default_headers=default_headers,
        )
        self._owns_http = http_client is None
        self._http = http_client or httpx.Client(timeout=timeout)
        for name, (sync, _) in R.RESOURCES.items():
            setattr(self, name, sync(self))
        self.runs = Runs(self)
        self.webhooks = Webhooks(self)

    def close(self) -> None:
        """Closes the connections the SDK opened; a ``http_client`` you passed in is left alone."""
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> Atrium:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _attempt(self, request: Request, headers: dict[str, str], timeout: float) -> httpx.Response:
        """One try, with the answer's body read inside the ``timeout`` (a total, not per phase)."""
        deadline = time.monotonic() + timeout
        req = self._http.build_request(
            request.method,
            self._url(request.path),
            params=request.query,
            json=request.body,
            headers=headers,
            timeout=timeout,
        )
        res = self._http.send(req, auth=self._auth, stream=True)
        try:
            body = bytearray()
            for chunk in res.iter_bytes():
                body += chunk
                if time.monotonic() > deadline:
                    raise httpx.ReadTimeout("The answer took too long.", request=req)
        finally:
            res.close()
        return self._buffered(res, bytes(body))

    def _send(self, request: Request, options: RequestOptions | None) -> httpx.Response:
        retries = (options or {}).get("max_retries", self.max_retries)
        key = self._idempotency_key(request, options)
        headers = self._headers(request, options, key)
        timeout = (options or {}).get("timeout", self.timeout)
        attempt = 0
        while True:
            try:
                res = self._attempt(request, headers, timeout)
            except httpx.TransportError as e:
                delay = self._transport_failed(request, e, attempt, retries)
            else:
                maybe = self._handle(request, res, attempt, retries)
                if maybe is None:
                    return res
                delay = maybe
            time.sleep(delay)
            attempt += 1

    def _request_json(self, request: Request, options: RequestOptions | None) -> Any:
        return self._decode(self._send(request, options))

    def _request(self, request: Request, cast_to: type[M] | None, options: RequestOptions | None) -> Any:
        body = self._request_json(request, options)
        return None if cast_to is None else validate_model(cast_to, body)

    def _list(self, request: Request, item: type[T], options: RequestOptions | None) -> SyncPage[T]:
        return SyncPage(self, request, item, options, self._request_json(request, options))

    def _connect_stream(self, run_id: str, last_event_id: str | None, idle: float | None) -> httpx.Response:
        """Opens a run's event stream, retrying like any safe read; returns the open response."""
        request = Request("GET", f"/runs/{quote_path(run_id)}/events", safe=True)
        headers = self._stream_headers(self._headers(request, None, None), last_event_id)
        attempt = 0
        while True:
            req = self._http.build_request(
                "GET", self._url(request.path), headers=headers, timeout=self._stream_timeout(idle)
            )
            try:
                res = self._http.send(req, auth=self._auth, stream=True)
                if res.is_success:
                    return res
                try:
                    res.read()
                    delay = self._handle(request, res, attempt, self.max_retries)
                finally:
                    res.close()
            except httpx.TransportError as e:
                delay = self._transport_failed(request, e, attempt, self.max_retries)
            time.sleep(delay or 0.0)
            attempt += 1

    @contextmanager
    def _open_stream(
        self, run_id: str, last_event_id: str | None, idle: float | None = 60.0
    ) -> Generator[httpx.Response, None, None]:
        res = self._connect_stream(run_id, last_event_id, idle)
        try:
            yield res
        finally:
            res.close()


class AsyncAtrium(_Base):
    """The Atrium API client for asyncio. ``AsyncAtrium()`` reads ``ATRIUM_API_KEY`` and ``ATRIUM_BASE_URL``.

    ``timeout`` is the seconds each attempt may take in all; cancelling the task cancels the call.
    A ``http_client`` you pass in is yours: ``close()`` leaves it open.
    """

    activity: R.AsyncActivity
    agents: R.AsyncAgents
    audit: R.AsyncAudit
    billing: R.AsyncBilling
    channels: R.AsyncChannels
    connected_agents: R.AsyncConnectedAgents
    connectors: R.AsyncConnectors
    conversations: R.AsyncConversations
    marketplace: R.AsyncMarketplace
    me: R.AsyncMe
    members: R.AsyncMembers
    runs: AsyncRuns
    service_accounts: R.AsyncServiceAccounts
    teams: R.AsyncTeams
    usage: R.AsyncUsage
    webhooks: AsyncWebhooks

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        timeout: float = 60.0,
        max_retries: int = 2,
        default_headers: Mapping[str, str] | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(
            api_key=api_key,
            base_url=base_url,
            timeout=timeout,
            max_retries=max_retries,
            default_headers=default_headers,
        )
        self._owns_http = http_client is None
        self._http = http_client or httpx.AsyncClient(timeout=timeout)
        for name, (_, asyncs) in R.RESOURCES.items():
            setattr(self, name, asyncs(self))
        self.runs = AsyncRuns(self)
        self.webhooks = AsyncWebhooks(self)

    async def close(self) -> None:
        """Closes the connections the SDK opened; a ``http_client`` you passed in is left alone."""
        if self._owns_http:
            await self._http.aclose()

    async def __aenter__(self) -> AsyncAtrium:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def _read(self, request: Request, headers: dict[str, str], timeout: float) -> httpx.Response:
        req = self._http.build_request(
            request.method,
            self._url(request.path),
            params=request.query,
            json=request.body,
            headers=headers,
            timeout=timeout,
        )
        res = await self._http.send(req, auth=self._auth, stream=True)
        try:
            body = bytearray()
            async for chunk in res.aiter_bytes():
                body += chunk
        finally:
            await res.aclose()
        return self._buffered(res, bytes(body))

    async def _attempt(self, request: Request, headers: dict[str, str], timeout: float) -> httpx.Response:
        """One try, the whole of it (connecting, waiting, reading the body) inside ``timeout``."""
        return await asyncio.wait_for(self._read(request, headers, timeout), timeout)

    async def _send(self, request: Request, options: RequestOptions | None) -> httpx.Response:
        retries = (options or {}).get("max_retries", self.max_retries)
        key = self._idempotency_key(request, options)
        headers = self._headers(request, options, key)
        timeout = (options or {}).get("timeout", self.timeout)
        attempt = 0
        while True:
            try:
                res = await self._attempt(request, headers, timeout)
            except (httpx.TransportError, asyncio.TimeoutError) as e:
                delay = self._transport_failed(request, e, attempt, retries)
            else:
                maybe = self._handle(request, res, attempt, retries)
                if maybe is None:
                    return res
                delay = maybe
            await asyncio.sleep(delay)
            attempt += 1

    async def _request_json(self, request: Request, options: RequestOptions | None) -> Any:
        return self._decode(await self._send(request, options))

    async def _request(self, request: Request, cast_to: type[M] | None, options: RequestOptions | None) -> Any:
        body = await self._request_json(request, options)
        return None if cast_to is None else validate_model(cast_to, body)

    def _list(self, request: Request, item: type[T], options: RequestOptions | None) -> AsyncPage[T]:
        return AsyncPage(self, request, item, options)

    async def _connect_stream(self, run_id: str, last_event_id: str | None, idle: float | None) -> httpx.Response:
        """Opens a run's event stream, retrying like any safe read; returns the open response."""
        request = Request("GET", f"/runs/{quote_path(run_id)}/events", safe=True)
        headers = self._stream_headers(self._headers(request, None, None), last_event_id)
        attempt = 0
        while True:
            req = self._http.build_request(
                "GET", self._url(request.path), headers=headers, timeout=self._stream_timeout(idle)
            )
            try:
                res = await self._http.send(req, auth=self._auth, stream=True)
                if res.is_success:
                    return res
                try:
                    await res.aread()
                    delay = self._handle(request, res, attempt, self.max_retries)
                finally:
                    await res.aclose()
            except httpx.TransportError as e:
                delay = self._transport_failed(request, e, attempt, self.max_retries)
            await asyncio.sleep(delay or 0.0)
            attempt += 1

    @asynccontextmanager
    async def _open_stream(
        self, run_id: str, last_event_id: str | None, idle: float | None = 60.0
    ) -> AsyncGenerator[httpx.Response, None]:
        res = await self._connect_stream(run_id, last_event_id, idle)
        try:
            yield res
        finally:
            await res.aclose()
