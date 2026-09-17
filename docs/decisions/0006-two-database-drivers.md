# 6. Two database drivers: asyncpg for services, psycopg (sync) for tools

Date: 2026-09-17

## Status

Accepted

## Context

The services are async (FastAPI, async consumers) and use SQLAlchemy's asyncpg
driver. Alembic migrations and the seed script, however, are one-shot,
transactional programs where async buys nothing and adds ceremony (an async
Alembic env, `asyncio.run` wrappers).

## Decision

Keep one database, two drivers:

- **asyncpg** (`postgresql+asyncpg://…`) for the running services.
- **psycopg v3** (`postgresql+psycopg://…`) for Alembic and the seed script.

`Settings.sync_database_url` derives the sync URL from the async one by swapping
the driver, so there is a single source of truth for host/port/credentials. The
Alembic env uses a caller-supplied URL when present (so integration tests can
point it at a Testcontainer) and otherwise the sync URL.

## Consequences

- Migrations and seeding are plain synchronous SQLAlchemy — simpler to read and
  to debug.
- One extra dependency (`psycopg[binary]`). Both drivers talk to the same
  Postgres, so there is no behavioural divergence.
- The shared ledger repository (`shared/ledger_repo.py`) is currently sync and
  used by the seed script and tests; settlement (Phase 5) will add the async
  path it needs.
