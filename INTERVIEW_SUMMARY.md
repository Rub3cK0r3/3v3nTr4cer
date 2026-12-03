# Interview Summary

## What it is

`3v3nTr4cer` is a small FastAPI event-ingestion service backed by PostgreSQL.
Public writes enter a transactional outbox; a bounded C++17 worker pool calls
the internal persistence route with `httpx`.

## Technical choices

- PostgreSQL is both the system of record and durable handoff.
- The accepted event payload is committed durably to the outbox before delivery.
- `FOR UPDATE SKIP LOCKED` lets publishers claim work without duplicate claims.
- Event IDs make internal persistence idempotent.
- Python owns HTTP delivery and capped exponential retries; C++ coordinates the
  bounded worker queue.

## Failure handling

Transient HTTP errors are retried by the worker. After retries are exhausted,
the outbox row is marked failed with its last error. Failed rows remain available
for inspection, but automatic replay and a DLQ are intentionally out of scope.

## Limitations

The publisher runs in the backend process, and the worker queue itself is
in-memory. PostgreSQL is the durable boundary. Internal calls use a shared token;
production deployment still needs managed secrets, metrics, and an operational
workflow for replaying failed outbox rows.

## Typical questions

**Why an outbox instead of Kafka or RabbitMQ?** PostgreSQL is already the system
of record, so the outbox avoids a dual-write failure without another service.

**Why keep a native worker queue?** It provides bounded concurrent dispatch for
I/O-bound handlers while keeping event validation, retries, and HTTP behavior in
Python.

**What happens after retries are exhausted?** The outbox row stays in PostgreSQL
with status `failed` and the last error. There is no separate DLQ service.
