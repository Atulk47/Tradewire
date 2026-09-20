# Tradewire

An **event-sourced stock exchange**: clients place orders over an API, a per-symbol
matching engine pairs them with price-time priority, trades settle into a double-entry
ledger, and live market data streams to browsers over WebSocket. Every state change is a
Kafka event, so the entire exchange can be rebuilt exactly by replaying its history.

> Built for correctness first — no money or shares are ever created, lost or
> double-counted, even under crashes, retries and duplicate delivery.

## Status

Built in ten phases (see [docs/SPEC.md](docs/SPEC.md) §9). Complete so far:

- **Phase 0 — Foundations**: repo, tooling, CI, infra stack.
- **Phase 1 — Matching engine core**: deterministic price-time engine (`core/`),
  limit/market/IOC/cancel, partial fills, self-trade prevention; 50 unit +
  property tests; ~13k orders/sec single-symbol in-process benchmark.
- **Phase 2 — Ledger core + database**: pure double-entry ledger, full Postgres
  schema (Alembic), zero-sum trigger (I1) and balance CHECK (I3) enforced by the
  database, seed script; integration tests prove the DB rejects bad postings.
- **Phase 3 — Order API**: FastAPI gateway with API-key auth, Redis token-bucket
  rate limiting, validation, idempotency keys, fund holds, and order + outbox
  written in one transaction; RFC 7807 errors; containerized in the stack.
- **Phase 4 — Outbox relay + engine service**: outbox relay (SKIP LOCKED batches,
  at-least-once), matching-engine service with read-process-write Kafka
  transactions (exactly-once) and command dedup, and an order-status projector;
  Kafka topic setup. An order placed via the API flows to `orders.events` and
  `trades`, and duplicate commands produce no duplicate events (verified on real
  Kafka/Postgres/Redis via Testcontainers).
- **Phase 5 — Settlement**: consumes `trades` and settles each into the
  double-entry ledger exactly once (`processed_events` + UNIQUE `trade_id`),
  releasing the buyer's excess hold and drawing both holds down; releases
  remaining holds on cancel/reject; poison messages go to a DLQ with backoff. Two
  traders cross and balances land exact to the paisa, and duplicate trade messages
  change nothing (I7) — verified end-to-end on real infra.
- **Phase 6 — Snapshots, recovery & replay**: the engine snapshots its state every
  N commands and, on restart, restores the latest snapshot, seeks back and replays
  to the committed offset without re-publishing — so a killed engine recovers with
  zero lost or duplicated trades. `make replay` rebuilds the event stream from
  offset 0 and diffs it against the live log. A 100k-command session is
  byte-identical rebuilt from zero or from a snapshot (I9) with a gap-free sequence
  (I10), and the crash-recovery path is verified on real Kafka/Postgres.
- **Phase 7 — Market data + web UI**: a market-data service folds `orders.events` /
  `trades` into Redis views (top-of-book depth, trade tape, 1-minute candles, last
  price) and publishes to pub/sub; a WebSocket server fans updates out to clients
  (with a bounded queue that drops slow consumers) alongside REST snapshots. A
  React/Vite UI shows a live book ladder, tape, candle chart, order entry, open
  orders and balances for the demo traders. Views are derived, so a Redis flush
  rebuilds from the log — verified on real infra, and the live WebSocket fan-out is
  tested end to end.
- **Phase 8 — Reconciler, observability & chaos**: a reconciler service re-checks
  invariants I1–I8 against Postgres every 30s (and `make reconcile` on demand),
  exporting `reconciliation_failures_total`. A provisioned Grafana dashboard shows
  API rate/latency, 429s, outbox lag, engine apply latency, trades/sec per symbol,
  settlement lag, reconciliation failures and WebSocket connections; logs carry a
  `trace_id` end to end. Chaos scripts (`kill_*`, `pause_postgres`,
  `duplicate_trades`) each end by running the reconciler + replay check — verified
  live: re-publishing every trade settles nothing twice and all invariants hold.

## Architecture (target)

```mermaid
flowchart LR
  C[Client / Web UI] -->|REST| API[Order API]
  API -->|reserve funds + outbox row, 1 txn| PG[(PostgreSQL)]
  PG --> RELAY[Outbox relay]
  RELAY -->|orders.commands| K[(Kafka)]
  K --> ENG[Matching engine, 1 per partition]
  ENG -->|orders.events / trades| K
  K --> SET[Settlement]
  SET -->|ledger postings| PG
  K --> MD[Market data]
  MD --> R[(Redis)]
  MD -->|WebSocket| C
  REC[Reconciler] --> PG
```

## Quick start

Requires Docker Desktop, [uv](https://docs.astral.sh/uv/), and (optionally) GNU Make.

```bash
make install     # sync the Python environment (uv, Python 3.12)
make up          # start the whole stack: infra + API, relay, engine, projector,
                 # settlement and market data (an init step migrates, seeds and
                 # creates topics automatically)
make test        # run the test suite
make down        # stop the stack

# The web UI (separate dev server; proxies to the API and market-data services):
cd web && npm install && npm run dev   # http://localhost:5173
```

On Windows without GNU Make, use `.\make.ps1 <target>` (e.g. `.\make.ps1 up`).

Open the UI at http://localhost:5173, pick two demo traders (alice/bob) in two tabs,
and trade against each other — the book, tape, candles and balances update live.

Services once running: web UI at http://localhost:5173, Order API at
http://localhost:8000, market data (REST + `/ws`) at http://localhost:8001, Grafana at
http://localhost:3000 (admin/admin), Prometheus at http://localhost:9090, Kafka on
`localhost:29092`, Postgres on `localhost:5432`, Redis on `localhost:6379`.

> **Building on OneDrive (Windows):** if the repo lives under a OneDrive folder, its
> files are "Files On-Demand" reparse points that Docker's BuildKit can't read. Build
> the images with the legacy builder once: `DOCKER_BUILDKIT=0 docker build -t
> tradewire-app:latest .` and `DOCKER_BUILDKIT=0 docker build -f services/api/Dockerfile
> -t tradewire-api:latest .`, then `docker compose up -d --no-build`.

## Tech stack

Python 3.12 · FastAPI · Apache Kafka (KRaft) · PostgreSQL 16 · Redis 7 · React/Vite/TS ·
Prometheus + Grafana · pytest / Hypothesis / Testcontainers · uv · ruff · mypy · Docker Compose.

## Docs

- [docs/SPEC.md](docs/SPEC.md) — the full build specification.
- [docs/architecture.md](docs/architecture.md) — service-by-service walkthrough.
- [docs/decisions/](docs/decisions/) — architecture decision records (ADRs).
- [docs/learning/](docs/learning/) — one teaching note per phase.
