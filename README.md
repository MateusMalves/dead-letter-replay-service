# Dead Letter Replay Service

Triage service for dead-letter queues: ingest messages that exhausted their
delivery attempts, classify *why* they failed, quarantine the ones that will
never succeed, and replay the rest with exponential backoff and a full audit
trail.

The core distinction is **poison vs transient**:

- **Poison** (validation/schema/deserialization/parse errors) — the payload
  itself is broken, so replaying it unchanged will fail forever. These are
  quarantined at ingest and only move again when an operator releases them
  after fixing the root cause.
- **Transient** (timeouts, connection errors, throttling, 502/503) — the
  downstream was unavailable; the same payload will likely succeed later.
  These stay `pending` and can be scheduled for replay.
- **Unknown** — neither marker matched; treated as replayable but visible in
  stats so operators can spot a new failure mode.

## State machine

```
pending --schedule-replay--> replay_scheduled --success--> replayed
pending --schedule-replay--> replay_scheduled --failure--> pending (backoff)
pending --replay budget exhausted--> quarantined
quarantined --release (operator fixed root cause)--> pending (budget reset)
pending|quarantined --discard (with reason)--> discarded
```

Replay delay is exponential per queue policy: `base * 2**replay_count`,
capped at `max_backoff_seconds`. Each queue has its own policy
(`max_replay_attempts`, base/max backoff); queues without an explicit policy
get defaults (3 attempts, 60s base, 3600s cap).

## Features

- **Idempotent ingest** keyed by `(queue_name, message_id)` with a SHA-256
  fingerprint of queue + message + canonical payload + error class.
  Re-ingesting the same message returns the existing row; the same
  `message_id` with a different payload is a `409`, because silently
  overwriting a dead letter would destroy operator evidence.
- **Bulk ingest** (up to 500) reporting created / duplicates / conflicts
  per item instead of failing the whole batch.
- **Due list** (`GET /dead-letters/due`) for a replay worker to poll:
  scheduled letters whose backoff has elapsed, oldest first.
- **History** per letter: every replay attempt plus an append-only audit
  log (`ingested`, `quarantined`, `replay_scheduled`, `replay_failed`,
  `replayed`, `released`, `discarded`).
- **Stats** by status, error category, and queue (with quarantine counts).
- API-key auth (`x-api-key`) on everything except `GET /health`.

## Stack

Python 3.12, FastAPI, SQLAlchemy 2, Alembic migrations, Pydantic validation.
SQLite for local dev/tests, PostgreSQL 16 in CI and docker-compose.

## Run locally

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
alembic upgrade head
python -m scripts.seed          # idempotent demo data
uvicorn app.main:app --reload   # http://localhost:8000/docs
```

All endpoints except `/health` need the header `x-api-key: dev-key-change-me`
(override with the `API_KEY` env var; set `DATABASE_URL` for PostgreSQL).

```bash
curl -X POST localhost:8000/dead-letters \
  -H 'x-api-key: dev-key-change-me' -H 'content-type: application/json' \
  -d '{"queue_name":"events","message_id":"m-1",
       "payload":{"event":"user.created","user_id":42},
       "error_class":"TimeoutError","error_message":"upstream timeout",
       "delivery_attempts":3}'
curl localhost:8000/stats -H 'x-api-key: dev-key-change-me'
```

Or with Docker (API + PostgreSQL):

```bash
docker compose up --build
```

## Tests

```bash
ruff check app tests scripts migrations
pytest -q   # 24 tests
```

CI runs ruff, `alembic upgrade head`, and the test suite against
PostgreSQL 16.

## Limitations

- This service tracks and schedules replays; it does not publish to a real
  broker. A worker polls `/dead-letters/due`, republishes, and reports the
  outcome back — that split keeps broker credentials out of this service.
- Error classification is marker-based on the error class/message text. It
  is deliberately simple and auditable; a production version would let each
  queue register its own poison/transient patterns.
- Single shared API key, no per-operator identity; audit events record what
  happened, not who did it.
- No payload redaction: payloads are stored as received, so producers must
  not send secrets in dead-letter payloads.
