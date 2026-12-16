# Changelog

This SDK follows [semantic versioning](https://semver.org). Each release names the dated API
version it was generated from (sent as `Atrium-Version`).

## 1.1.0 — 16 December 2026

API version `2026-12-13` (additive changes only).

- Runs: `approvals`, every approval a run waits on (tools run in parallel), beside `pending`; each
  carries `approvable`, whether the calling key may approve it (a service key only for a command
  Atrium holds in full).
- Audit log: filter by area and period (`area`, `from`, `to`).
- Members: when each member was last active (`last_active_at`).
- Errors a run's answer can return for runs started over A2A (`a2a_run`).

## 1.0.0 — 14 December 2026

API version `2026-12-13`.

- First release, sync and async: every operation of the Atrium public API, generated from its OpenAPI document,
  organised by resource.
- Runs: create, list, get, stop, answer approvals and questions; `stream` (resumes by itself) and
  `create_and_wait`.
- Workspace management: agents, members, teams, connectors, channels, marketplace items, connected
  agents, webhooks, service accounts, usage, credits, the audit and activity logs.
- Typed errors, retries with back-off, idempotency keys for creates, cursor pages.
- Webhook signature verification (Standard Webhooks).

### Reliability and security

- Run streams: connections are closed when you stop reading (`break`, final event, error); the
  reconnect limit counts only reconnects in a row with no event; reconnects back off; a connection
  silent for 60 s is resumed (`idle timeout`, no total limit); frames split across chunks, CRLF split
  between chunks and id-only frames are handled; an unreadable event raises `InvalidResponseError`
  at once; a mid-stream `StreamError` has status 503 (`*_unavailable`) or 500.
- Retries: `Retry-After` over 60 s is not waited for; a retried delete that finds 404 counts as done;
  a body that times out while read is a timeout (retried when safe); a 2xx body that isn't JSON is
  `InvalidResponseError`. Timeouts are a total per attempt; `create_and_wait` takes an overall `timeout`.
- Security: the key and header values are validated and never echoed in errors; header names are
  one-per-name, ours winning; empty ids, `.` and `..` are refused in paths.
- Webhooks: the signature covers the bytes as received; odd input only raises
  `WebhookVerificationError`; an unknown event type comes back as `UnknownEvent`.
- Packaging: LICENSE, repository metadata, tests left out of the sdist.
- Python: `RunStream` yields a typed `RunEvent`; `create_and_wait` takes every `runs.create` field; `Webhooks.verify` takes `now`; `stream()` takes `max_reconnects`; `close()` leaves a caller-supplied client open; the key is masked and sent through `httpx.Auth`; argument names that are Python keywords or builtins get a trailing underscore (for example `all_`).
