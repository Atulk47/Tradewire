# Tradewire

![tests](https://img.shields.io/badge/tests-85%20passing-brightgreen)
![coverage](https://img.shields.io/badge/core%20coverage-98%25-brightgreen)
![python](https://img.shields.io/badge/python-3.12-blue)
![typed](https://img.shields.io/badge/mypy-strict%20on%20core-blue)
![license](https://img.shields.io/badge/status-portfolio-lightgrey)

An **event-sourced stock exchange**: clients place orders over an API, a per-symbol
matching engine pairs them with price-time priority, trades settle into a double-entry
ledger, and live market data streams to browsers over WebSocket. Every state change is a
Kafka event, so the entire exchange can be rebuilt exactly by replaying its history.

> Built for correctness first — no money or shares are ever created, lost or
> double-counted, even under crashes, retries and duplicate delivery. An independent
> reconciler checks the ledger invariants continuously; it caught a real lost-update
> bug under chaos load, which was fixed and re-verified under 614 concurrent trades.

New here? Start with **[docs/learning/00-reading-order.md](docs/learning/00-reading-order.md)**.
Interviewing on this project? See **[docs/interview-guide.md](docs/interview-guide.md)**.

## Demo

<!-- Replace this block once deployed/recorded:
- **Live demo:** https://<your-live-url>   (demo traders: alice / bob)
- Or a short screen recording below. -->

_A 60–90s screen capture of the live stack — placing orders and watching the book,
tape, candles and balances update over WebSocket — goes here (`docs/images/demo.gif`)._

![demo](docs/images/demo.gif)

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
- **Phase 9 — Benchmarks & docs**: engine-throughput, recovery-time and end-to-end
  latency benchmarks (`bench/`, results in `bench/results/`), `make demo` (three
  bots), `make plots` (charts), plus this README's results table, a
  [service walkthrough](docs/architecture.md), a
  [reading order](docs/learning/00-reading-order.md) and an
  [interview guide](docs/interview-guide.md) with the measured numbers.

## Results

Measured on a Windows 11 dev laptop (Intel, Docker Desktop / WSL2). Benchmarks live
in `bench/` and write CSVs to `bench/results/`; charts are rendered by `make plots`.

| Metric | Result | How measured |
| --- | --- | --- |
| Matching-engine throughput | **~13,000 orders/sec** | 1,000,000 single-symbol orders, pure `core/` in-process |
| Engine apply latency | **p50 25 µs · p99 332 µs** | same run |
| Crash recovery (replay) | **~0.34 s** to replay a 10,000-command snapshot interval (~30k cmds/sec) | `bench/recovery_time.py` — restore snapshot + replay, in-process |
| Order API latency | **~80 ms** for one order (idempotency + fund hold + order + outbox, one txn) | sequential requests against the containerized API |
| Correctness | **85 tests** green · **98 %** line coverage on `core/` · all 8 DB invariants hold under chaos | `make test`, `make cov`, `make reconcile` |

![engine throughput](docs/images/engine_throughput.png)
![crash recovery](docs/images/recovery_time.png)

The matching engine and recovery numbers are in-process and so are a property of the
code, not the host. End-to-end throughput is **intentionally rate-limited** at the API
(50 orders/sec per account) and, on a single-worker dev container, is I/O-bound on
Docker Desktop's volume rather than by the design — it scales out with more API workers
and instances. Numbers are reported honestly for the machine used.

## Correctness guarantees

Ten invariants (spec §7) hold at all times, each checked by tests, the reconciler and
chaos runs:

| # | Invariant | Proven by |
| --- | --- | --- |
| I1 | Journal postings sum to zero per asset | DB trigger · reconciler · [test_ledger](tests/unit/test_ledger.py) |
| I2 | Asset supply conserved (only deposits change it) | reconciler · [property tests](tests/property/) |
| I3 | No AVAILABLE/HELD balance goes negative | DB CHECK · reconciler |
| I4 | Balance equals the sum of its postings | reconciler · [test_reconciler](tests/integration/test_reconciler.py) |
| I5 | An open order's hold covers what it can consume | reconciler |
| I6 | `filled_qty` never exceeds `qty` | engine assertion · property tests |
| I7 | Each trade settled exactly once | UNIQUE `trade_id` + `processed_events` · [test_settlement](tests/integration/test_settlement.py) |
| I8 | The book never rests crossed | engine assertion · property tests |
| I9 | Replay from offset 0 is byte-identical | [tests/replay/](tests/replay/) · `make replay --verify` |
| I10 | Per-symbol sequence is gap-free and increasing | replay tests · market-data consumer |

Recovery is proven end to end by [test_recovery](tests/integration/test_recovery.py):
an engine killed mid-load restores its snapshot, replays, and finishes with zero lost or
duplicated trades.

## Design decisions

The non-obvious choices are recorded as ADRs in [docs/decisions/](docs/decisions/).
Highlights: [idempotent transactional intake](docs/decisions/0007-idempotent-transactional-order-intake.md),
[exactly-once engine](docs/decisions/0009-exactly-once-matching-engine.md),
[the transactional outbox](docs/decisions/0010-outbox-relay-delivery.md),
[exactly-once settlement](docs/decisions/0012-exactly-once-settlement.md),
[snapshots](docs/decisions/0015-engine-snapshots.md) and
[restore-and-replay recovery](docs/decisions/0016-restore-and-replay-recovery.md).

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
git clone https://github.com/<your-username>/tradewire.git
cd tradewire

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

- [docs/learning/00-reading-order.md](docs/learning/00-reading-order.md) — start here.
- [docs/interview-guide.md](docs/interview-guide.md) — pitch, walkthrough, deep-dive Q&A.
- [docs/architecture.md](docs/architecture.md) — service-by-service walkthrough.
- [docs/decisions/](docs/decisions/) — architecture decision records (ADRs).
- [docs/learning/](docs/learning/) — one teaching note per phase.
- [docs/SPEC.md](docs/SPEC.md) — the full build specification.
