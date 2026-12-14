"""A run's events as they happen (server-sent events). The stream resumes by itself from the last
event it saw (``Last-Event-ID``) when the API asks it to reconnect or the connection drops, and ends
with the run's final event.

Every connection is closed as soon as the stream stops being read (a final event, an error, or the
caller leaving the loop), so an abandoned stream never holds one of the API's stream slots. Use
``with stream:`` / ``async with stream:`` (or ``close()``) to be sure when you stop early.
"""

from __future__ import annotations

import asyncio
import codecs
import json
import re
import time
from typing import TYPE_CHECKING, Any, AsyncGenerator, Callable, Generator, NamedTuple, Union, cast

import httpx
from pydantic import TypeAdapter, ValidationError

from . import types
from ._errors import APIConnectionError, APITimeoutError, AuthenticationError, InvalidResponseError, StreamError
from ._events import UnknownEvent

if TYPE_CHECKING:
    from ._client import AsyncAtrium, Atrium

__all__ = ["AsyncRunStream", "FINAL_EVENTS", "RunEvent", "RunStream", "SseParser", "UnknownEvent"]

FINAL_EVENTS = frozenset({"run.completed", "run.failed", "run.cancelled", "run.interrupted", "stream.gap"})

RunEvent = Union[
    types.RunStreamEventRunStarted,
    types.RunStreamEventMessageDelta,
    types.RunStreamEventMessageInterim,
    types.RunStreamEventToolStarted,
    types.RunStreamEventToolCompleted,
    types.RunStreamEventApprovalRequested,
    types.RunStreamEventClarifyRequested,
    types.RunStreamEventRunCompleted,
    types.RunStreamEventRunFailed,
    types.RunStreamEventRunCancelled,
    types.RunStreamEventRunInterrupted,
    types.RunStreamEventStreamGap,
    UnknownEvent,
]
"""What a run stream yields: the API's typed events (``event.type`` names one), or ``UnknownEvent`` for a
type this SDK version doesn't know. ``stream.closed`` and ``error`` are handled by the stream itself."""

_known: TypeAdapter[Any] = TypeAdapter(types.RunStreamEvent)


class Frame(NamedTuple):
    """One server-sent event: ``id`` is the last event id seen so far (it carries over from earlier
    events); ``data`` is ``None`` for a frame that only set an id."""

    id: str | None
    data: str | None


_EOL = re.compile(r"\r\n|\r|\n")


class SseParser:
    """Splits server-sent event bytes into frames, as the standard says: bytes are decoded as UTF-8
    (a character split between chunks is kept whole), lines end in CRLF, CR or LF only (not at other
    Unicode separators, which may sit inside JSON), a CRLF split between chunks is one line end,
    comments (heartbeats) are skipped, the last event id persists across events and an ``id:`` line
    with no data still updates it. Sync and async streams share this one parser."""

    def __init__(self) -> None:
        self._decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        self._buf = ""
        self._skip_lf = False
        self._started = False
        self._data: list[str] = []
        self._id: str | None = None
        self._id_set = False

    def feed(self, chunk: bytes) -> list[Frame]:
        text = self._decoder.decode(chunk)
        if not self._started and text:
            self._started = True
            text = text.removeprefix("﻿")
        if self._skip_lf and text:
            self._skip_lf = False
            text = text.removeprefix("\n")
        self._buf += text
        out: list[Frame] = []
        pos = 0
        while True:
            m = _EOL.search(self._buf, pos)
            if m is None:
                break
            line = self._buf[pos : m.start()]
            pos = m.end()
            if m.group() == "\r" and pos == len(self._buf):
                self._skip_lf = True  # the \n of a CRLF may open the next chunk
            self._line(line, out)
        self._buf = self._buf[pos:]
        return out

    def _line(self, line: str, out: list[Frame]) -> None:
        if line == "":
            if self._data:
                out.append(Frame(self._id, "\n".join(self._data)))
            elif self._id_set:
                out.append(Frame(self._id, None))
            self._data = []
            self._id_set = False
        elif not line.startswith(":"):
            name, _, value = line.partition(":")
            value = value.removeprefix(" ")
            if name == "data":
                self._data.append(value)
            elif name == "id" and "\0" not in value:
                self._id = value
                self._id_set = True


def parse_event(data: str) -> Any:
    """The typed event for a frame's data; ``UnknownEvent`` when its type isn't known (or doesn't fit
    the model); ``InvalidResponseError`` when it isn't an event at all."""
    try:
        obj: Any = json.loads(data)
    except ValueError:
        raise InvalidResponseError("The API sent an event that could not be read.") from None
    if not isinstance(obj, dict) or not isinstance(cast("dict[str, Any]", obj).get("type"), str):
        raise InvalidResponseError("The API sent an event that could not be read.")
    try:
        parsed = _known.validate_python(obj)
    except ValidationError:
        return UnknownEvent.model_validate(obj)
    return getattr(parsed, "root", parsed)


def _error_body(event: Any) -> dict[str, Any] | None:
    err: Any = getattr(event, "error", None)
    if hasattr(err, "model_dump"):
        return err.model_dump()
    return cast("dict[str, Any]", err) if isinstance(err, dict) else None


def _default_delay(attempt: int) -> float:
    from ._client import retry_delay  # here: _client imports this module

    return retry_delay(attempt) or 0.0


class _Cursor:
    """What one run stream remembers between connections, and the decisions after each one."""

    def __init__(
        self,
        last_event_id: str | None,
        max_reconnects: int,
        start_wait: float,
        reconnect_delay: Callable[[int], float] | None,
        deadline: float | None = None,
    ) -> None:
        self.last_event_id = last_event_id
        self.deadline = deadline
        self.max_reconnects = max_reconnects
        self.wait_until = time.monotonic() + start_wait
        self.reconnect_delay = reconnect_delay or _default_delay
        self.failures = 0  # reconnects in a row after a connection that delivered no event
        self.closed: Any = None
        self.delivered = False

    def begin(self) -> None:
        self.closed, self.delivered = None, False
        self.check_deadline()

    def check_deadline(self) -> None:
        if self.deadline is not None and time.monotonic() > self.deadline:
            raise APITimeoutError("The run did not finish in time.")

    def handle(self, frame: Frame, headers: httpx.Headers) -> Any:
        """The event to hand out for a frame, or ``None`` (an id-only frame, or ``stream.closed``,
        which sets ``closed``). Raises for an ``error`` event."""
        if frame.id:
            self.last_event_id = frame.id
        if frame.data is None:
            return None
        event = parse_event(frame.data)
        if event.type == "stream.closed":
            self.closed = event
            return None
        self.delivered = True
        if event.type == "error":
            raise StreamError.from_event(_error_body(event), headers)
        return event

    def after(self, headers: httpx.Headers, why: str) -> float:
        """Seconds to wait before the next connection; raises when the stream should give up."""
        closed = self.closed
        if closed is not None:
            reason = getattr(closed, "reason", None)
            if reason == "api_key_invalid":
                raise AuthenticationError(
                    401,
                    {"code": "api_key_invalid", "message": "The API key stopped working during the stream."},
                    headers,
                )
            resume = getattr(closed, "resume_from", None)
            if isinstance(resume, str) and resume:
                self.last_event_id = resume
            if reason == "not_started":
                if time.monotonic() > self.wait_until:
                    raise APIConnectionError("The run did not start in time.")
                return 1.0
            # The API closes long streams on purpose (hourly): reconnect at once, it's not a failure.
            if reason == "reconnect":
                self.failures = 0
                return 0.0
            why = str(reason)
        # Only reconnects that bring no event count against the limit; one that did resets it.
        if self.delivered:
            self.failures = 0
        else:
            self.failures += 1
            if self.failures > self.max_reconnects:
                raise APIConnectionError(f"The run's event stream kept closing ({why}).")
        return self.reconnect_delay(self.failures - 1) if self.failures else 0.0


_DROPPED = (httpx.TransportError, httpx.StreamError, httpx.DecodingError)


class RunStream:
    """A run's event stream. Iterate it; ``last_event_id`` says where it got to.

    The connection closes when the loop ends or you leave it. To be sure at a given point use
    ``with client.runs.stream(run_id) as events:`` or call ``close()``.
    """

    def __init__(
        self,
        client: Atrium,
        run_id: str,
        *,
        last_event_id: str | None = None,
        max_reconnects: int = 5,
        start_wait: float = 60.0,
        idle_timeout: float | None = 60.0,
        reconnect_delay: Callable[[int], float] | None = None,
        deadline: float | None = None,
    ) -> None:
        self._client = client
        self.run_id = run_id
        self._cursor = _Cursor(last_event_id, max_reconnects, start_wait, reconnect_delay, deadline)
        self._idle = idle_timeout
        self._active: Generator[RunEvent, None, None] | None = None

    @property
    def last_event_id(self) -> str | None:
        return self._cursor.last_event_id

    def __iter__(self) -> Generator[RunEvent, None, None]:
        self._active = self._events()
        return self._active

    def close(self) -> None:
        """Closes the connection now, if one is open."""
        active = self._active
        if active is not None:
            active.close()

    def __enter__(self) -> RunStream:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _events(self) -> Generator[RunEvent, None, None]:
        cur = self._cursor
        while True:
            cur.begin()
            why = "ended early"
            # The response is closed on leaving the block, however that happens.
            with self._client._open_stream(self.run_id, cur.last_event_id, self._idle) as res:
                parser = SseParser()
                try:
                    for chunk in res.iter_bytes():
                        cur.check_deadline()
                        for frame in parser.feed(chunk):
                            event = cur.handle(frame, res.headers)
                            if cur.closed is not None:
                                break
                            if event is not None:
                                yield event
                                if event.type in FINAL_EVENTS:
                                    return
                        if cur.closed is not None:
                            break
                except _DROPPED:
                    why = "connection lost"
            delay = cur.after(res.headers, why)
            if delay:
                time.sleep(delay)


class AsyncRunStream:
    """A run's event stream, async. ``async for`` it; ``last_event_id`` says where it got to.

    A plain ``async for`` that you leave early is only closed when Python gets round to finalising
    it: use ``async with client.runs.stream(run_id) as events:`` (or ``await events.aclose()``) to
    release the connection at once.
    """

    def __init__(
        self,
        client: AsyncAtrium,
        run_id: str,
        *,
        last_event_id: str | None = None,
        max_reconnects: int = 5,
        start_wait: float = 60.0,
        idle_timeout: float | None = 60.0,
        reconnect_delay: Callable[[int], float] | None = None,
    ) -> None:
        self._client = client
        self.run_id = run_id
        self._cursor = _Cursor(last_event_id, max_reconnects, start_wait, reconnect_delay)
        self._idle = idle_timeout
        self._active: AsyncGenerator[RunEvent, None] | None = None

    @property
    def last_event_id(self) -> str | None:
        return self._cursor.last_event_id

    def __aiter__(self) -> AsyncGenerator[RunEvent, None]:
        self._active = self._events()
        return self._active

    async def aclose(self) -> None:
        """Closes the connection now, if one is open."""
        active = self._active
        if active is not None:
            await active.aclose()

    async def __aenter__(self) -> AsyncRunStream:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def _events(self) -> AsyncGenerator[RunEvent, None]:
        cur = self._cursor
        while True:
            cur.begin()
            why = "ended early"
            async with self._client._open_stream(self.run_id, cur.last_event_id, self._idle) as res:
                parser = SseParser()
                try:
                    async for chunk in res.aiter_bytes():
                        for frame in parser.feed(chunk):
                            event = cur.handle(frame, res.headers)
                            if cur.closed is not None:
                                break
                            if event is not None:
                                yield event
                                if event.type in FINAL_EVENTS:
                                    return
                        if cur.closed is not None:
                            break
                except _DROPPED:
                    why = "connection lost"
            delay = cur.after(res.headers, why)
            if delay:
                await asyncio.sleep(delay)
