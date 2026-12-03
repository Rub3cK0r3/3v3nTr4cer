# 3v3nTr4cer

Event ingestion with FastAPI, PostgreSQL, `httpx`, and a bounded C++17 worker
pool exposed to Python through pybind11.

## Flow

1. `POST /v1/events` validates the event and writes a durable outbox record.
2. The backend's C++ worker pool claims queued records.
3. A Python worker delivers each event with `httpx` to the internal event route.
4. The internal route stores the event in PostgreSQL. Repeated deliveries are
   idempotent by event ID.

The PostgreSQL outbox is the durable queue; the native worker pool handles
in-process concurrency. Delivery retries use capped exponential backoff. An
exhausted item remains recorded as failed in the outbox.

## Requirements

- Python 3.11+
- PostgreSQL 14+ or Docker Compose
- A C++17 compiler and Python development headers when building locally

## Install and run

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r deploy/requirements.txt
pip install -e .
```

Start the backend and database:

```bash
docker compose -f deploy/compose.yml up -d --build
```

For local development, create a database, initialize the schema, and start
Uvicorn:

```bash
createdb eventdb
psql -d eventdb -f db/init/V1_schema_dev.sql
export DATABASE_URL="postgresql://devuser:devpass@localhost:5432/eventdb"
export SECRET_KEY="replace-me"
export INTERNAL_TOKEN="replace-me"
PYTHONPATH=src uvicorn core.backend.main:app --host 127.0.0.1 --port 8000
```

## API

- `GET /health` checks the process; `GET /ready` checks PostgreSQL.
- `POST /token` returns a Bearer token for a user in the `users` table.
- `POST /v1/events` queues an event; `GET /v1/events` and
  `GET /v1/events/{event_id}` read persisted events. These routes require a
  Bearer token.
- `POST /internal/pipeline/events` is reserved for workers and requires the
  `X-Internal-Token` header.

A public create returns the event representation when it is accepted into the
outbox. It becomes visible to event reads after a worker persists it.

## Tests

```bash
pip install -e .
PYTHONPATH=src python -m unittest discover -s src/tests -v
```

The tests cover the native worker queue, HTTP delivery and retries, outbox
state, and backend authentication without requiring a running database.

## License

MIT. See [LICENSE](LICENSE).
