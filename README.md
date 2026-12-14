# Atrium Python SDK

The official Python client for the Atrium API. Run your agents from your own code, follow their
runs live, answer their approvals, and manage your workspace, as far as your role and your key
allow.

```sh
pip install atrium-ai
```

Python 3.10 or later. Sync (`Atrium`) and async (`AsyncAtrium`) clients, with typed Pydantic models.

## Set up

Make an API key on the **Developer** page in Atrium and copy the API address shown there.

```sh
export ATRIUM_API_KEY=atr_...
export ATRIUM_BASE_URL=https://your-atrium.example.com/api/public/v1
```

```python
from atrium import Atrium

client = Atrium()  # reads ATRIUM_API_KEY and ATRIUM_BASE_URL

me = client.me.get()
print(me.role, me.key.scopes)  # what this key may do
```

## What a key can do

A key acts for the person who made it, with that person's role in the workspace read live on every
call, narrowed to the scopes picked for the key. If the person's role changes, so does what the key
can do; if they leave the workspace, the key stops working. Workspace management (agents, members,
webhooks, logs) works only while an owner has turned on **Let keys manage the workspace** on the
Developer page; `me.get()` always works and `management_enabled` says whether it's on.

| Role | Can do through the API |
|---|---|
| Member | Run their own and their teams' agents; read and delete their own conversations; make personal agents; their own webhooks |
| Agent builder | All of the above, plus team agents |
| Admin, owner | All of the above, plus workspace agents, members, teams, connectors, channels, workspace webhooks, service accounts, usage, the audit and activity logs |
| Billing admin | Credits and usage only (keys with billing scopes and no agents) |
| Service account | What an admin gave it: the agents and scopes on its key |

Anything else raises `PermissionDeniedError` (code `forbidden` for the role, `insufficient_scope`
for the key) or `NotFoundError` for things the key's person can't see.

## Run an agent

```python
agent = client.agents.list().data[0]

# Start a run and wait until it finishes or needs an answer.
run = client.runs.create_and_wait(agent.id, input="Summarise yesterday's tickets")
if run.status == "completed":
    print(run.output)
elif run.status == "waiting":
    print("Needs an answer:", run.pending)
```

Follow a run as it happens. The stream resumes by itself if the connection drops, and ends with
the run's final event:

```python
run = client.runs.create(agent.id, input="Draft the weekly update")
for event in client.runs.stream(run.id):
    if event.type == "message.delta":
        print(event.text, end="")
    elif event.type == "approval.requested":
        client.runs.answer_approval(run.id, approval_id=event.approval_id, decision="once")
```

Keep talking in the same conversation by passing `conversation_id` from the first run.
`event` is typed: `RunEvent` is the union of the API's events, plus `UnknownEvent` for a type this
SDK version doesn't know (it keeps `type` and every field).

Leaving the loop closes the connection at once with `with` (async: `async with`), which is the way
to be sure when you stop early; an abandoned stream never holds one of the API's stream slots:

```python
with client.runs.stream(run.id) as events:
    for event in events:
        if event.type == "approval.requested":
            break
```

The stream reconnects when the API asks or the connection drops, counting only reconnects in a row
that brought no event (`max_reconnects`, default 5), with back-off between them. A connection silent
for 60 s (the API sends a heartbeat every 15 s) is treated as lost and resumed (`idle_timeout`); a
stream has no total time limit. `create_and_wait(agent_id, input=..., timeout=...)` takes every
field of `runs.create` and an overall deadline in seconds; it raises `APITimeoutError` when it runs
out (the run keeps going).

Async works the same way:

```python
import asyncio
from atrium import AsyncAtrium

async def main() -> None:
    async with AsyncAtrium() as client:
        run = await client.runs.create_and_wait(agent_id, input="Hello")
        async for r in client.runs.list(status="failed"):
            print(r.id)

asyncio.run(main())
```

## Pages

Lists come a page at a time. Take one page, or iterate every item:

```python
page = client.runs.list(agent_id=agent.id, limit=20)
page.data, page.has_next_page()

for r in client.runs.list(status="failed"):
    print(r.id)
```

## Manage the workspace (admins and owners)

```python
for m in client.members.list():
    print(m.email, m.role)

team = client.teams.list().data[0]
client.agents.create(name="Support triage", description="First look at new tickets", scope="team", team_id=team.id)

for e in client.audit.list(outcome="denied"):
    print(e.action, e.actor)
```

Billing admins read credits and usage:

```python
credits = client.billing.credits()
usage = client.usage.get(days=30)
```

## Webhooks

```python
endpoint = client.webhooks.create(
    url="https://example.com/atrium-hook",
    audience="own",
    event_types=["run.completed", "run.failed", "run.waiting"],
)
# endpoint.secret is shown once: store it now.
```

Verify each delivery before acting on it, using the body exactly as received:

```python
from atrium import WebhookVerificationError, verify_webhook

@app.post("/atrium-hook")
async def hook(request: Request) -> Response:
    try:
        event = verify_webhook(await request.body(), request.headers, os.environ["ATRIUM_WEBHOOK_SECRET"])
    except WebhookVerificationError:
        return Response(status_code=400)
    # Dedupe on the webhook-id header; deliveries can repeat.
    if event.type == "run.completed":
        print(event.data.id)
    # A new event type from a newer API comes back as UnknownEvent: acknowledge it.
    return Response(status_code=204)
```

## Errors and retries

Errors are typed: `AuthenticationError` (401), `InsufficientCreditsError` (402),
`PermissionDeniedError` (403), `NotFoundError` (404), `ConflictError` (409), `RateLimitError`
(429), `InternalServerError` (5xx), and `APIConnectionError` / `APITimeoutError`. Each API error has
`status`, a stable `code`, `message` and `request_id` (quote it to support).

The client retries what is safe to send twice: reads, updates, deletes, run stops, and creates,
which carry an `Idempotency-Key` made once per call (pass `options={"idempotency_key": ...}` to use
your own). It waits as `Retry-After` says. Webhook endpoint creation is never retried, because its
answer holds the secret. Change the defaults with `Atrium(max_retries=..., timeout=...)` or per call
through `options`.

To clear a field in an update, pass `None`; leave an argument out to keep the field as it is.

Request timeouts are a total per attempt (connecting, waiting and reading the answer); a retry gets
a fresh allowance. The async client can be cancelled by cancelling the task; the sync client
can't be interrupted from outside, so use `timeout`. If `Retry-After` asks for more than 60
seconds the client doesn't wait: the error is raised at once. A delete that is retried and then
finds nothing counts as done. `InvalidResponseError` means the API sent something unreadable;
`StreamError.status` is 503 for codes ending in `_unavailable`, else 500.

The key is held in a masked wrapper and added to each request by an `httpx.Auth`, so a traceback
that prints locals can't show it; it and your header values are checked when the client is made and
never appear in an error. `close()` closes only an `httpx` client the SDK made, not one you passed in.
Ids that are empty, `.` or `..` are refused before any request is sent.

## Versions

The SDK follows semantic versioning. Each release is generated from one dated API version, sent
on every request as `Atrium-Version` (`atrium.API_VERSION`). See the [changelog](CHANGELOG.md).
