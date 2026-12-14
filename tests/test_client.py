from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import inspect
import json
import re
import time
import typing
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Iterator

import httpx
import pydantic
import pytest

import atrium
from atrium import (
    API_VERSION,
    APIConnectionError,
    AsyncAtrium,
    Atrium,
    AuthenticationError,
    ConflictError,
    NotFoundError,
    PermissionDeniedError,
    RateLimitError,
    StreamError,
    WebhookVerificationError,
    verify_webhook,
)
from atrium import types as T
from atrium._base import quote_path
from atrium._streaming import SseParser

KEY = "atr_test_secretsecretsecret"
BASE = "https://atrium.example.com/api/public/v1"
NO_WAIT = {"retry-after": "0"}

Reply = httpx.Response | Exception | Callable[[httpx.Request], httpx.Response]


class Stub:
    """A stand-in API: answers each request with the next reply."""

    def __init__(self, *replies: Reply) -> None:
        self.replies = list(replies)
        self.seen: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.seen.append(request)
        if not self.replies:
            raise AssertionError("no more replies")
        r = self.replies.pop(0)
        if isinstance(r, Exception):
            raise r
        return r(request) if callable(r) else r


def client(*replies: Reply) -> tuple[Atrium, Stub]:
    stub = Stub(*replies)
    return Atrium(api_key=KEY, base_url=BASE, http_client=httpx.Client(transport=httpx.MockTransport(stub))), stub


def async_client(*replies: Reply) -> tuple[AsyncAtrium, Stub]:
    stub = Stub(*replies)
    http = httpx.AsyncClient(transport=httpx.MockTransport(stub))
    return AsyncAtrium(api_key=KEY, base_url=BASE, http_client=http), stub


def answer(status: int, body: Any = None, headers: dict[str, str] | None = None) -> httpx.Response:
    return httpx.Response(status, json=body if status != 204 else None, headers=headers)


def refused(status: int, code: str, headers: dict[str, str] | None = None) -> httpx.Response:
    return answer(status, {"error": {"code": code, "message": f"Refused: {code}.", "request_id": "req_1"}}, headers)


def page(ids: list[str], nxt: str | None) -> httpx.Response:
    data = [{"id": i, "name": i, "description": "", "scope": "personal", "object": "agent"} for i in ids]
    return answer(200, {"object": "list", "data": data, "has_more": nxt is not None, "next_cursor": nxt})


RUN = {
    "id": "r1",
    "object": "run",
    "agent_id": "a1",
    "conversation_id": "c1",
    "status": "running",
    "output": None,
    "error": None,
    "usage": None,
    "pending": None,
    "metadata": {},
    "created_at": "2026-12-14T10:00:00Z",
    "finished_at": None,
    "started_by": {"type": "api_key", "id": "k1", "name": "Key"},
}


def run(**over: Any) -> dict[str, Any]:
    return {**RUN, **over}


class TestSettings:
    def test_needs_a_key_and_address_and_keeps_http_local(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("ATRIUM_API_KEY", raising=False)
        monkeypatch.delenv("ATRIUM_BASE_URL", raising=False)
        with pytest.raises(atrium.AtriumError, match="API key"):
            Atrium(base_url=BASE)
        with pytest.raises(atrium.AtriumError, match="API address"):
            Atrium(api_key=KEY)
        with pytest.raises(atrium.AtriumError, match="https"):
            Atrium(api_key=KEY, base_url="http://atrium.example.com/public/v1")
        with pytest.raises(atrium.AtriumError, match="user name"):
            Atrium(api_key=KEY, base_url="https://u:p@atrium.example.com")
        assert Atrium(api_key=KEY, base_url="http://localhost:4011/public/v1/").base_url.endswith("/public/v1")
        monkeypatch.setenv("ATRIUM_API_KEY", KEY)
        monkeypatch.setenv("ATRIUM_BASE_URL", BASE)
        assert Atrium().base_url == BASE
        assert KEY not in repr(Atrium())

    def test_version_matches_pyproject(self) -> None:
        text = (Path(__file__).parents[1] / "pyproject.toml").read_text()
        found = re.search(r'^version = "([^"]+)"', text, re.M)
        assert found and atrium.__version__ == found.group(1)


class TestRequests:
    def test_sends_key_version_and_name_and_parses_models(self) -> None:
        c, stub = client(
            answer(
                200,
                {
                    "object": "key_owner",
                    "key": {"id": "k", "name": "n", "prefix": "atr_", "scopes": [], "agent_ids": None, "expires_at": "x"},
                    "principal": {"type": "person", "id": "u", "name": "U", "email": "u@x.test"},
                    "workspace": {"id": "w", "name": "W"},
                    "role": "member",
                    "management_enabled": False,
                    "added_later": 1,
                },
            )
        )
        me = c.me.get()
        assert me.role == "member" and me.principal.email == "u@x.test"
        h = stub.seen[0].headers
        assert h["authorization"] == f"Bearer {KEY}"
        assert h["atrium-version"] == API_VERSION
        assert h["user-agent"] == f"atrium-sdk-python/{atrium.__version__}"
        assert stub.seen[0].url.path == "/api/public/v1/me"

    def test_escapes_path_ids_and_drops_empty_query_values(self) -> None:
        c, stub = client(answer(200, {"object": "list", "data": [], "has_more": False, "next_cursor": None}), answer(204))
        c.runs.list(agent_id="a/b", status=None)
        assert str(stub.seen[0].url).endswith("/runs?agent_id=a%2Fb")
        c.conversations.delete("a b", "c?d")
        assert stub.seen[1].url.raw_path == b"/api/public/v1/agents/a%20b/conversations/c%3Fd"

    def test_bodies_send_given_fields_and_none_to_clear(self) -> None:
        endpoint: dict[str, Any] = {
            "id": "w1",
            "url": "https://x.example.com",
            "description": None,
            "audience": "own",
            "event_types": [],
            "api_version": API_VERSION,
            "enabled": True,
            "disabled_reason": None,
            "owner": {"id": "u", "name": "U"},
            "mine": True,
            "created_at": "2026-12-14T10:00:00Z",
            "last_delivery_at": None,
            "last_status": None,
            "secret_rotating": False,
            "service_account": False,
        }
        c, stub = client(answer(200, endpoint))
        c.webhooks.update("w1", description=None)
        assert json.loads(stub.seen[0].content) == {"description": None}

    def test_errors_are_typed_and_never_hold_the_key(self) -> None:
        c, _ = client(refused(403, "insufficient_scope"), refused(404, "not_found"))
        with pytest.raises(PermissionDeniedError) as e:
            c.members.list()
        assert (e.value.status, e.value.code, e.value.request_id) == (403, "insufficient_scope", "req_1")
        assert KEY not in str(e.value) + repr(e.value)
        with pytest.raises(NotFoundError):
            c.runs.get("x")


class TestRetries:
    def test_retries_reads(self) -> None:
        c, stub = client(refused(503, "unavailable", NO_WAIT), httpx.ConnectError("reset"), answer(200, run()))
        assert c.runs.get("r1").id == "r1"
        assert len(stub.seen) == 3

    def test_creates_keep_one_idempotency_key_and_other_writes_are_not_retried(self) -> None:
        c, stub = client(
            refused(503, "unavailable", NO_WAIT),
            refused(409, "idempotency_in_progress", NO_WAIT),
            answer(201, {"id": "a1"}),
        )
        c.agents.create(name="A", scope="personal")
        keys = {r.headers.get("idempotency-key") for r in stub.seen}
        assert len(keys) == 1 and None not in keys
        assert json.loads(stub.seen[0].content) == {"name": "A", "scope": "personal"}

        once, seen = client(refused(503, "unavailable", NO_WAIT))
        with pytest.raises(atrium.InternalServerError):
            once.webhooks.create(url="https://x.example.com")
        assert len(seen.seen) == 1 and "idempotency-key" not in seen.seen[0].headers
        dropped, seen2 = client(httpx.ConnectError("reset"))
        with pytest.raises(APIConnectionError):
            dropped.webhooks.create(url="https://x.example.com")
        assert len(seen2.seen) == 1

    def test_own_idempotency_key_and_giving_up_on_429(self) -> None:
        c, stub = client(*[refused(429, "rate_limited", NO_WAIT)] * 3)
        with pytest.raises(RateLimitError):
            c.runs.create("a1", input="hi", options={"idempotency_key": "mine"})
        assert [r.headers["idempotency-key"] for r in stub.seen] == ["mine"] * 3

    def test_conflict_retryable_only_while_key_in_progress(self) -> None:
        c, _ = client(refused(409, "conversation_busy"))
        with pytest.raises(ConflictError) as e:
            c.runs.create("a1", input="x", options={"max_retries": 0})
        assert e.value.retryable is False


class TestPages:
    def test_one_page_or_every_item(self) -> None:
        c, stub = client(page(["a", "b"], "c2"), page(["c"], None), page(["a", "b"], "c2"))
        assert [a.id for a in c.agents.list(limit=2)] == ["a", "b", "c"]
        assert stub.seen[1].url.params["cursor"] == "c2" and stub.seen[1].url.params["limit"] == "2"
        first = c.agents.list(limit=2)
        assert len(first.data) == 2 and first.has_next_page()

    async def test_async_pages(self) -> None:
        c, _ = async_client(page(["a"], "n"), page(["b"], None), page(["a"], "n"))
        assert [a.id async for a in c.agents.list()] == ["a", "b"]
        first = await c.agents.list()
        assert [a.id for a in first.data] == ["a"]


def frame(fid: str | None, data: dict[str, Any]) -> str:
    return f"{f'id: {fid}' + chr(10) if fid else ''}event: {data['type']}\ndata: {json.dumps(data)}\n\n"


def sse(*frames: str) -> httpx.Response:
    return httpx.Response(200, content="".join(frames).encode(), headers={"content-type": "text/event-stream"})


class TestStreams:
    def test_resumes_where_it_stopped_and_ends_with_the_final_event(self) -> None:
        c, stub = client(
            sse(
                ": ping\n\n",
                frame("1", {"type": "message.delta", "text": "Hel"}),
                frame(None, {"type": "stream.closed", "reason": "reconnect", "status": "running", "resume_from": "1"}),
            ),
            sse(frame("2", {"type": "message.delta", "text": "lo"}), frame("3", {"type": "run.completed", "output": "Hello"})),
        )
        s = c.runs.stream("r1")
        assert [e.type for e in s] == ["message.delta", "message.delta", "run.completed"]  # type: ignore[attr-defined]
        assert stub.seen[1].headers["last-event-id"] == "1"
        assert s.last_event_id == "3"

    def test_reconnects_after_a_drop_and_stops_on_bad_key_or_error(self) -> None:
        class Dropping(httpx.SyncByteStream):
            def __iter__(self) -> Iterator[bytes]:
                yield frame("4", {"type": "message.delta", "text": "x"}).encode()
                raise httpx.ReadError("reset")

        c, stub = client(
            httpx.Response(200, stream=Dropping()),
            sse(frame("5", {"type": "run.failed", "error": {"code": "x", "message": "y"}})),
        )
        assert [e.type for e in c.runs.stream("r1")] == ["message.delta", "run.failed"]  # type: ignore[attr-defined]
        assert stub.seen[1].headers["last-event-id"] == "4"

        bad, _ = client(sse(frame(None, {"type": "stream.closed", "reason": "api_key_invalid", "status": None, "resume_from": None})))
        with pytest.raises(AuthenticationError):
            list(bad.runs.stream("r1"))
        failed, _ = client(sse(frame(None, {"type": "error", "error": {"code": "engine_unavailable", "message": "m", "request_id": "q"}})))
        with pytest.raises(StreamError) as e:
            list(failed.runs.stream("r1"))
        assert e.value.code == "engine_unavailable"

    def test_create_and_wait(self) -> None:
        c, stub = client(
            answer(201, run(id="r9")),
            sse(frame("1", {"type": "approval.requested", "approval_id": "a", "command": "ls", "description": "d", "choices": ["once"]})),
            answer(200, run(id="r9", status="waiting", pending={"kind": "approval", "id": "a"})),
        )
        assert c.runs.create_and_wait("a1", input="go").status == "waiting"
        assert [f"{r.method} {r.url.path.removeprefix('/api/public/v1')}" for r in stub.seen] == [
            "POST /agents/a1/runs",
            "GET /runs/r9/events",
            "GET /runs/r9",
        ]
        assert stub.seen[0].headers.get("idempotency-key")

    async def test_async_stream_and_wait(self) -> None:
        c, _ = async_client(
            answer(201, run(id="r9")),
            sse(frame("1", {"type": "run.completed", "output": "done"})),
            answer(200, run(id="r9", status="completed", output="done")),
        )
        assert (await c.runs.create_and_wait("a1", input="go")).output == "done"


class TestWebhooks:
    SECRET = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
    HEADERS = {
        "webhook-id": "msg_p5jXN8AQM9LWM0D4loKWxJek",
        "webhook-timestamp": "1614265330",
        "webhook-signature": "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=",
    }
    BODY = '{"test": 2432232314}'

    def test_published_example_signature_matches(self) -> None:
        # The specification's body is no Atrium event: the signature passes, the body is refused.
        with pytest.raises(WebhookVerificationError, match="not an event"):
            verify_webhook(self.BODY, self.HEADERS, self.SECRET, now=1614265330)

    def test_rotation_tampering_age_and_bad_secrets(self) -> None:
        import base64
        import hashlib
        import hmac

        body = json.dumps(
            {
                "type": "webhook.test",
                "timestamp": "2026-12-14T10:00:00Z",
                "api_version": API_VERSION,
                "data": {"object": "test", "endpoint_id": "e1"},
            }
        )
        key = base64.b64decode(self.SECRET[6:])
        sig = base64.b64encode(hmac.new(key, f"evt_1.1700000000.{body}".encode(), hashlib.sha256).digest()).decode()
        headers = {"Webhook-Id": "evt_1", "webhook-timestamp": "1700000000", "webhook-signature": f"v1,bm90 v1,{sig}"}
        event = verify_webhook(body, headers, self.SECRET, now=1700000000)
        assert event.type == "webhook.test"
        assert Atrium.__init__ and atrium.Atrium(api_key=KEY, base_url=BASE).webhooks.verify
        with pytest.raises(WebhookVerificationError, match="does not match"):
            verify_webhook(body + " ", headers, self.SECRET, now=1700000000)
        with pytest.raises(WebhookVerificationError, match="too old"):
            verify_webhook(body, headers, self.SECRET, now=1700000301)
        with pytest.raises(WebhookVerificationError, match="missing"):
            verify_webhook(body, {"webhook-id": "x"}, self.SECRET)
        with pytest.raises(WebhookVerificationError, match="whsec_"):
            verify_webhook(body, headers, "nope", now=1700000000)


# --- Hardening ---------------------------------------------------------------------------------


def enc(s: str) -> bytes:
    return s.encode("utf-8")


class Body(httpx.SyncByteStream):
    """A stream body from chunks that records being closed; ``then`` says what happens after them."""

    def __init__(self, chunks: list[bytes], then: Exception | None = None, hold: float = 0.0) -> None:
        self.chunks, self.then, self.hold = chunks, then, hold
        self.closed = False

    def __iter__(self) -> Iterator[bytes]:
        yield from self.chunks
        if self.then:
            raise self.then
        if self.hold:
            end = time.monotonic() + self.hold
            while time.monotonic() < end:
                time.sleep(0.02)
                yield b": ping\n\n"

    def close(self) -> None:
        self.closed = True


class ABody(httpx.AsyncByteStream):
    def __init__(self, chunks: list[bytes], hold: bool = False) -> None:
        self.chunks, self.hold = chunks, hold
        self.closed = False

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for c in self.chunks:
            yield c
        while self.hold:
            await asyncio.sleep(0.02)
            yield b": ping\n\n"

    async def aclose(self) -> None:
        self.closed = True


def stream_of(body: httpx.SyncByteStream | httpx.AsyncByteStream) -> httpx.Response:
    return httpx.Response(200, stream=body)


def delta(i: int, text: str = "x") -> str:
    return frame(str(i), {"type": "message.delta", "text": text})


def reconnect(i: int) -> str:
    return frame(None, {"type": "stream.closed", "reason": "reconnect", "status": "running", "resume_from": str(i)})


def fast(c: Atrium, run_id: str = "r1", **kw: Any) -> Any:
    return c.runs.stream(run_id, reconnect_delay=lambda n: 0.0, **kw)


APPROVAL = {"type": "approval.requested", "approval_id": "a", "command": "ls", "description": "d", "choices": ["once"]}


class TestStreamRelease:
    def test_leaving_the_loop_or_ending_it_closes_the_connection(self) -> None:
        body = Body([enc(delta(1))], hold=5)
        c, _ = client(stream_of(body))
        with c.runs.stream("r1") as events:
            for _ in events:
                break
        assert body.closed
        final = Body([enc(frame("1", {"type": "run.completed", "output": "x"}))])
        c2, _ = client(stream_of(final))
        assert [e.type for e in c2.runs.stream("r1")] == ["run.completed"]
        assert final.closed

    def test_create_and_wait_releases_the_stream_on_approval(self) -> None:
        body = Body([enc(frame("1", APPROVAL))], hold=5)
        c, _ = client(answer(201, run(id="r9")), stream_of(body), answer(200, run(id="r9", status="waiting")))
        assert c.runs.create_and_wait("a1", input="go").status == "waiting"
        assert body.closed

    async def test_async_create_and_wait_and_async_with_release_the_stream(self) -> None:
        body = ABody([enc(frame("1", APPROVAL))], hold=True)
        c, _ = async_client(answer(201, run(id="r9")), stream_of(body), answer(200, run(id="r9", status="waiting")))
        await c.runs.create_and_wait("a1", input="go")
        assert body.closed
        body2 = ABody([enc(delta(1))], hold=True)
        c2, _ = async_client(stream_of(body2))
        async with c2.runs.stream("r1") as events:
            async for _ in events:
                break
        assert body2.closed


class TestReconnects:
    def test_only_reconnects_without_an_event_count(self) -> None:
        replies = [sse(delta(i), reconnect(i)) for i in range(1, 8)]
        c, _ = client(*replies, sse(frame("8", {"type": "run.completed", "output": "ok"})))
        assert len(list(fast(c))) == 8

    def test_a_quiet_run_keeps_going_across_hourly_reconnects(self) -> None:
        replies = [sse(reconnect(3)) for _ in range(7)]
        c, _ = client(*replies, sse(frame("4", {"type": "run.completed", "output": "ok"})))
        waits: list[int] = []

        def delay(n: int) -> float:
            waits.append(n)
            return 0.0

        got = [e.type for e in c.runs.stream("r1", max_reconnects=2, reconnect_delay=delay)]
        assert got == ["run.completed"] and waits == []

    def test_gives_up_after_max_reconnects_in_a_row_and_backs_off(self) -> None:
        closed = frame(None, {"type": "stream.closed", "reason": "slow_consumer", "status": "running", "resume_from": None})
        c, stub = client(sse(closed), sse(closed), sse(closed))
        waits: list[int] = []

        def delay(n: int) -> float:
            waits.append(n)
            return 0.0

        with pytest.raises(APIConnectionError, match="kept closing"):
            list(c.runs.stream("r1", max_reconnects=2, reconnect_delay=delay))
        assert len(stub.seen) == 3 and waits == [0, 1]

    async def test_async_counts_the_same_way(self) -> None:
        replies = [sse(delta(i), reconnect(i)) for i in range(1, 8)]
        c, _ = async_client(*replies, sse(frame("8", {"type": "run.completed", "output": "ok"})))
        got = [e async for e in c.runs.stream("r1", reconnect_delay=lambda n: 0.0)]
        assert len(got) == 8


class TestParsing:
    def test_unicode_separators_inside_json_do_not_split_lines(self) -> None:
        text = "a b\u0085c\x0bd\x0ce\x1cf\x1dg\x1eh"
        raw = enc(f"id: 1\ndata: {json.dumps({'type': 'message.delta', 'text': text}, ensure_ascii=False)}\n\n")
        done = enc(frame("2", {"type": "run.completed", "output": "x"}))
        for cut in (len(raw), 7, 25, 30):  # whole, and split inside the multi-byte characters
            c, _ = client(httpx.Response(200, content=raw[:cut] + raw[cut:] + done))
            first = next(iter(c.runs.stream("r1")))
            assert first.text == text  # type: ignore[union-attr]
        mid = 30
        c2, _ = client(httpx.Response(200, stream=Body([raw[:mid], raw[mid:], done])))
        assert [e.type for e in c2.runs.stream("r1")] == ["message.delta", "run.completed"]

    async def test_async_stream_shares_the_parser(self) -> None:
        text = "x y\u0085z"
        raw = enc(delta(1, text)) + enc(frame("2", {"type": "run.completed", "output": "x"}))
        c, _ = async_client(httpx.Response(200, stream=ABody([raw[:20], raw[20:]])))
        got = [e async for e in c.runs.stream("r1")]
        assert got[0].text == text  # type: ignore[union-attr]

    def test_crlf_split_between_chunks_keeps_the_id(self) -> None:
        data = json.dumps({"type": "message.delta", "text": "a"})
        p = SseParser()
        out = p.feed(b"id: 5\r") + p.feed(f"\ndata: {data}\r\n\r\n".encode())
        assert [(f.id, f.data) for f in out] == [("5", data)]
        c, _ = client(httpx.Response(200, stream=Body([b"id: 5\r", f"\ndata: {data}\r\n\r\n".encode(), enc(frame("6", {"type": "run.completed", "output": "x"}))])))
        s = c.runs.stream("r1")
        seen: list[str | None] = []
        for _ in s:
            seen.append(s.last_event_id)
        assert seen == ["5", "6"]

    def test_an_id_only_frame_moves_the_last_event_id(self) -> None:
        c, stub = client(
            sse("id: 7\n\n", frame(None, {"type": "stream.closed", "reason": "reconnect", "status": "running", "resume_from": None})),
            sse(frame("8", {"type": "run.completed", "output": "x"})),
        )
        list(fast(c))
        assert stub.seen[1].headers["last-event-id"] == "7"

    def test_unknown_event_types_pass_through(self) -> None:
        c, _ = client(sse(frame("1", {"type": "tool.reasoned", "note": "n"}), frame("2", {"type": "run.completed", "output": "x"})))
        events = list(c.runs.stream("r1"))
        assert isinstance(events[0], atrium.UnknownEvent)
        assert events[0].type == "tool.reasoned" and events[0].model_dump()["note"] == "n"
        assert events[1].type == "run.completed"

    def test_a_frame_that_is_not_json_fails_at_once_with_a_clear_error(self) -> None:
        c, stub = client(sse("data: {nope\n\n"))
        with pytest.raises(atrium.InvalidResponseError, match="could not be read") as e:
            list(fast(c))
        assert isinstance(e.value, atrium.AtriumError) and len(stub.seen) == 1

    def test_mid_stream_errors_get_a_status_that_fits(self) -> None:
        def fail(code: str) -> StreamError:
            c, _ = client(sse(frame(None, {"type": "error", "error": {"code": code, "message": "m", "request_id": "q"}})))
            with pytest.raises(StreamError) as e:
                list(c.runs.stream("r1"))
            return e.value

        assert fail("engine_unavailable").status == 503 and fail("boom").status == 500


class TestRunEventType:
    def test_the_union_matches_the_generated_model(self) -> None:
        generated = set(typing.get_args(T.RunStreamEvent.model_fields["root"].annotation))
        ours = set(typing.get_args(atrium.RunEvent)) - {atrium.UnknownEvent}
        # stream.closed and error are handled by the stream and never yielded.
        assert ours | {T.RunStreamEventStreamClosed, T.RunStreamEventError} == generated


class TestStreamOpening:
    def test_opening_is_retried_like_any_safe_read(self) -> None:
        c, stub = client(refused(503, "unavailable", NO_WAIT), refused(429, "rate_limited", NO_WAIT), sse(frame("1", {"type": "run.completed", "output": "x"})))
        assert [e.type for e in c.runs.stream("r1")] == ["run.completed"]
        assert len(stub.seen) == 3

    def test_every_transport_error_is_mapped(self) -> None:
        for exc, kind in (
            (httpx.RemoteProtocolError("x"), APIConnectionError),
            (httpx.ReadError("x"), APIConnectionError),
            (httpx.ProxyError("x"), APIConnectionError),
            (httpx.ReadTimeout("x"), atrium.APITimeoutError),
        ):
            stub = Stub(exc)
            c = Atrium(api_key=KEY, base_url=BASE, max_retries=0, http_client=httpx.Client(transport=httpx.MockTransport(stub)))
            with pytest.raises(kind) as e:
                list(c.runs.stream("r1"))
            assert KEY not in str(e.value)

    def test_a_far_retry_after_is_not_waited_for(self) -> None:
        c, stub = client(refused(429, "rate_limited", {"retry-after": "3600"}))
        started = time.monotonic()
        with pytest.raises(RateLimitError):
            c.runs.get("r1")
        assert time.monotonic() - started < 1 and len(stub.seen) == 1
        from atrium._client import retry_delay

        assert retry_delay(0, httpx.Headers({"retry-after": "60"})) == 60.0
        assert retry_delay(0, httpx.Headers({"retry-after": "61"})) is None

    def test_a_silent_connection_is_cut_by_the_idle_timeout_and_resumed(self) -> None:
        c, stub = client(
            httpx.Response(200, stream=Body([enc(delta(1))], then=httpx.ReadTimeout("idle"))),
            sse(frame("2", {"type": "run.completed", "output": "x"})),
        )
        assert [e.type for e in fast(c, idle_timeout=0.5)] == ["message.delta", "run.completed"]
        assert stub.seen[0].extensions["timeout"] == {"connect": 30.0, "read": 0.5, "write": 30.0, "pool": 30.0}
        assert stub.seen[1].headers["last-event-id"] == "1"


class TestSecurity:
    def test_the_key_is_masked_and_sent_through_auth(self) -> None:
        c, stub = client(answer(200, {"object": "list", "data": [], "has_more": False, "next_cursor": None}))
        c.agents.list()
        assert stub.seen[0].headers["authorization"] == f"Bearer {KEY}"
        assert KEY not in repr(vars(c)) + repr(c._auth) + str(c._auth) + repr(c)

    def test_a_bad_key_or_header_is_refused_without_showing_it(self) -> None:
        with pytest.raises(atrium.AtriumError) as e:
            Atrium(api_key=KEY + "\nx", base_url=BASE)
        assert "secret" not in str(e.value)
        assert Atrium(api_key=f"  {KEY}\n", base_url=BASE)
        with pytest.raises(atrium.AtriumError, match="x-team") as e2:
            Atrium(api_key=KEY, base_url=BASE, default_headers={"X-Team": "a\nb"})
        assert "a\nb" not in str(e2.value)

    def test_transport_errors_never_quote_their_message(self) -> None:
        c, _ = client(httpx.LocalProtocolError(f"Illegal header value b'Bearer {KEY}'"))
        with pytest.raises(APIConnectionError) as e:
            c.runs.get("r1", options={"max_retries": 0})
        assert KEY not in str(e.value) and "LocalProtocolError" in str(e.value)

    def test_one_header_per_name_and_ours_win(self) -> None:
        stub = Stub(answer(201, {"id": "a1"}))
        c = Atrium(
            api_key=KEY,
            base_url=BASE,
            default_headers={"Authorization": "Bearer other", "X-Team": "x"},
            http_client=httpx.Client(transport=httpx.MockTransport(stub)),
        )
        c.agents.create(name="A", scope="personal", options={"headers": {"Idempotency-Key": "theirs", "ATRIUM-VERSION": "1"}})
        h = stub.seen[0].headers
        assert h.get_list("authorization") == [f"Bearer {KEY}"]
        assert h.get_list("atrium-version") == [API_VERSION]
        assert h.get_list("idempotency-key") != ["theirs"] and len(h.get_list("idempotency-key")) == 1
        assert h["x-team"] == "x"


class TestPathsAndAnswers:
    def test_unsafe_path_ids_are_refused(self) -> None:
        for bad in ("", ".", ".."):
            with pytest.raises(atrium.AtriumError, match="path"):
                quote_path(bad)
            c, stub = client()
            with pytest.raises(atrium.AtriumError):
                c.runs.get(bad)
            assert not stub.seen

    def test_a_404_on_a_retried_delete_is_done(self) -> None:
        c, _ = client(refused(503, "unavailable", NO_WAIT), refused(404, "not_found"))
        assert c.agents.delete("a1") is None
        c2, _ = client(refused(404, "not_found"))
        with pytest.raises(NotFoundError):
            c2.agents.delete("a1")

    def test_unreadable_answers_are_a_clear_error(self) -> None:
        c, _ = client(httpx.Response(200, content=b"<html>"))
        with pytest.raises(atrium.InvalidResponseError, match="not JSON"):
            c.runs.get("r1")
        c2, _ = client(answer(200, {"id": 1}))
        with pytest.raises(atrium.InvalidResponseError, match="Run"):
            c2.runs.get("r1")

    def test_a_body_that_times_out_while_read_is_a_timeout_and_a_read_is_retried(self) -> None:
        slow = httpx.Response(200, stream=Body([b"{"], then=httpx.ReadTimeout("slow")))
        c, stub = client(slow, answer(200, run()))
        assert c.runs.get("r1").id == "r1" and len(stub.seen) == 2
        c2, _ = client(httpx.Response(201, stream=Body([b"{"], then=httpx.ReadTimeout("slow"))))
        with pytest.raises(atrium.APITimeoutError):
            c2.webhooks.create(url="https://x.example.com")

    def test_the_request_timeout_is_a_total_for_the_attempt(self) -> None:
        c, _ = client(httpx.Response(200, stream=Body([b"{"], hold=2)))
        started = time.monotonic()
        with pytest.raises(atrium.APITimeoutError):
            c.runs.get("r1", options={"timeout": 0.2, "max_retries": 0})
        assert time.monotonic() - started < 1.5

    async def test_async_total_timeout(self) -> None:
        c, _ = async_client(httpx.Response(200, stream=ABody([b"{"], hold=True)))
        with pytest.raises(atrium.APITimeoutError):
            await c.runs.get("r1", options={"timeout": 0.2, "max_retries": 0})


class TestWaiting:
    def test_create_and_wait_has_an_overall_deadline(self) -> None:
        c, _ = client(answer(201, run(id="r9")), httpx.Response(200, stream=Body([], hold=5)))
        started = time.monotonic()
        with pytest.raises(atrium.APITimeoutError):
            c.runs.create_and_wait("a1", input="go", timeout=0.3)
        assert time.monotonic() - started < 3

    async def test_async_create_and_wait_has_an_overall_deadline(self) -> None:
        c, _ = async_client(answer(201, run(id="r9")), httpx.Response(200, stream=ABody([], hold=True)))
        with pytest.raises(atrium.APITimeoutError):
            await c.runs.create_and_wait("a1", input="go", timeout=0.2)

    def test_create_and_wait_takes_every_field_of_create(self) -> None:
        def names(fn: Callable[..., Any]) -> set[str]:
            return set(inspect.signature(fn).parameters) - {"self", "options", "agent_id"}

        assert names(client()[0].runs.create) <= names(client()[0].runs.create_and_wait)
        c, stub = client(answer(201, run(id="r9", status="completed")))
        c.runs.create_and_wait("a1", input="go", conversation_id="c1", metadata={"k": "v"})
        assert json.loads(stub.seen[0].content) == {"input": "go", "conversation_id": "c1", "metadata": {"k": "v"}}


class TestOwnership:
    def test_close_leaves_a_caller_supplied_client_open(self) -> None:
        http = httpx.Client(transport=httpx.MockTransport(Stub()))
        Atrium(api_key=KEY, base_url=BASE, http_client=http).close()
        assert not http.is_closed
        own = Atrium(api_key=KEY, base_url=BASE)
        own.close()
        assert own._http.is_closed

    async def test_async_close_leaves_a_caller_supplied_client_open(self) -> None:
        http = httpx.AsyncClient(transport=httpx.MockTransport(Stub()))
        await AsyncAtrium(api_key=KEY, base_url=BASE, http_client=http).close()
        assert not http.is_closed
        await http.aclose()


class TestWebhookInput:
    SECRET = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"

    def signed(self, body: bytes, ts: str = "1700000000", mid: str = "evt_1") -> dict[str, str]:
        key = base64.b64decode(self.SECRET[6:])
        sig = base64.b64encode(hmac.new(key, f"{mid}.{ts}.".encode() + body, hashlib.sha256).digest()).decode()
        return {"webhook-id": mid, "webhook-timestamp": ts, "webhook-signature": f"v1,{sig}"}

    def test_attacker_input_only_ever_raises_the_verification_error(self) -> None:
        body = b'{"type":"webhook.test"}'
        good = self.signed(body)
        for headers, raw in (
            ({**good, "webhook-timestamp": "²"}, body),
            ({**good, "webhook-timestamp": "٣"}, body),
            ({**good, "webhook-signature": "v1,é中"}, body),
            (self.signed(b"\xff\xfe{"), b"\xff\xfe{"),
        ):
            with pytest.raises(WebhookVerificationError):
                verify_webhook(raw, headers, self.SECRET, now=1700000000)

    def test_the_signature_covers_the_bytes_as_received(self) -> None:
        text = '{"type":"webhook.test","timestamp":"2026-12-14T10:00:00Z","api_version":"x","data":{"object":"test","endpoint_id":"e"},"n":"é"}'
        raw = text.encode("utf-8")
        assert verify_webhook(raw, self.signed(raw), self.SECRET, now=1700000000).type == "webhook.test"
        assert verify_webhook(text, self.signed(raw), self.SECRET, now=1700000000).type == "webhook.test"
        with pytest.raises(WebhookVerificationError, match="does not match"):
            verify_webhook(raw, self.signed(raw.replace(b"\xc3\xa9", b"e")), self.SECRET, now=1700000000)

    def test_a_signed_event_of_a_new_type_is_returned_not_refused(self) -> None:
        raw = b'{"type":"run.paused","data":{"id":"r1"}}'
        event = verify_webhook(raw, self.signed(raw), self.SECRET, now=1700000000)
        assert isinstance(event, atrium.UnknownEvent) and event.type == "run.paused"
        c, _ = client()
        assert c.webhooks.verify(raw, self.signed(raw), self.SECRET, now=1700000000).type == "run.paused"


class TestForwardCompatibility:
    def test_answers_take_enum_values_a_newer_api_adds(self) -> None:
        from atrium.types import Agent, AgentCreate

        agent = Agent.model_validate(
            {"id": "a1", "object": "agent", "name": "Ops", "description": "", "scope": "project"}
        )
        assert agent.scope == "project"
        # What callers send stays exact, and so do the single values that tell union members apart.
        with pytest.raises(pydantic.ValidationError):
            AgentCreate.model_validate({"name": "Ops", "scope": "project"})
        with pytest.raises(pydantic.ValidationError):
            Agent.model_validate({"id": "a1", "object": "robot", "name": "Ops", "description": "", "scope": "team"})
