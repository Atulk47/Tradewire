# Event-Sourced Trading Platform â€” Build Specification

2026-09-17 Â· @author

## 1. Overview

Build **Tradewire**, a small but production-grade stock exchange: clients place orders over an API, a per-symbol matching engine pairs them, trades settle into a double-entry ledger, and live market data streams to browsers. Every state change is an event in Kafka, so the entire exchange can be rebuilt exactly by replaying its history.

### Goals
- **Correctness first.** No money or shares are ever created, lost or double-counted, even under crashes, retries and duplicate message delivery.
- **Deterministic, replayable core.** Replaying the event log from zero reproduces identical order books, trades and balances.
- **Measured performance.** Throughput and p50/p99 latency are benchmarked and reported with graphs.
- **Failure recovery.** Any single service can be killed under load and the system recovers with no lost or duplicated trades.
- **Readable, teachable codebase.** Clean module boundaries, typed code, tests for every rule, and a learning note for every phase.

### Non-goals
- Real money, real market connectivity, or regulatory compliance.
- Short selling, margin, options, auctions, or circuit breakers.
- Multi-region deployment or Kubernetes.
- User sign-up flows beyond simple API keys.

### Scope in one table

| Feature | Included |
| --- | --- |
| Order types | Limit, market; cancel |
| Time in force | GTC (good till cancelled), IOC (immediate or cancel) |
| Matching rule | Price-time priority, partial fills |
| Assets | Cash (INR, integer paise) and 5â€“10 seeded stock symbols (integer share quantities) |
| Settlement | Immediate, double-entry ledger |
| Market data | Top of book, depth (top 10 levels), trade tape, 1-minute OHLC candles |
| Clients | REST API, WebSocket stream, simple React web UI |

## 2. Instructions for Claude Code

Claude Code builds this project end to end, one phase at a time (section 9), and teaches it as it goes. The person reading this repo is a final-year CS student who will learn the system step by step and later explain it in interviews.

### Working rules
- **One phase at a time.** Finish a phase, make all its acceptance checks pass, commit, then stop and summarize before starting the next.
- **Small, meaningful commits.** Conventional commit messages (`feat(engine): add partial fills`). Never one giant commit per phase.
- **Tests before moving on.** Every business rule has a unit test; every service has an integration test. `make test` must pass at the end of each phase.
- **No silent shortcuts.** If a spec detail is impractical, choose the simplest correct alternative and record it in `docs/decisions/` as a short ADR (context, decision, consequences).
- **Keep the core pure.** The matching engine and ledger rules are plain Python with no I/O, so they are easy to test and to explain.
- **Run it, don't assume it.** After each phase, start the stack with `make up`, exercise the new feature, and paste the observed output into the phase learning note.

### Learning notes (required every phase)

At the end of each phase, write `docs/learning/phase-N-.md` containing:
- **What was built** in 3â€“5 sentences, with a small Mermaid diagram of the pieces touched.
- **Concepts explained from first principles** (for example: what a Kafka partition is, why idempotency keys exist), written for a student who knows Python and basic databases.
- **Code walkthrough:** the 3â€“5 most important files and functions, in the order to read them, with a short explanation of each.
- **Design decisions and trade-offs:** what was chosen, what the alternatives were, and why.
- **Try it yourself:** exact commands to run and what output to expect, including one deliberate failure to observe.
- **Interview questions:** 5â€“8 likely questions on this phase, each with a model answer of 3â€“6 sentences.

### Quality bar
- Python 3.12, full type hints, `mypy --strict` clean on `core/`, `ruff` clean everywhere.
- Money and quantities are integers only (paise and shares). Floats are forbidden in any money path.
- Structured JSON logs with a `trace_id` carried from API request to settlement.
- Every service has `/healthz` and `/metrics` endpoints.
- No secrets in the repo; configuration comes from environment variables with a checked-in `.env.example`.

## 3. Tech stack and repository layout

The stack is Python services around Kafka, PostgreSQL and Redis, all run locally with Docker Compose.

| Layer | Choice | Why |
| --- | --- | --- |
| Language | Python 3.12 | Fast to build and read; the engine is designed so a later rewrite in Go or Rust is optional |
| API | FastAPI + Pydantic v2 + Uvicorn | Typed request validation, async, OpenAPI docs for free |
| Event log | Apache Kafka (KRaft mode, no ZooKeeper) via `confluent-kafka` | Durable ordered log, partitions, consumer groups, replay |
| Database | PostgreSQL 16 via SQLAlchemy 2.0 (async) + Alembic | Transactions for ledger, outbox and idempotency |
| Cache / realtime | Redis 7 via `redis-py` (async) | Rate limiting, top-of-book cache, pub/sub fan-out |
| Serialization | JSON event envelopes validated by Pydantic, with a `schema_version` field | Readable while learning; versioned for evolution |
| Frontend | React + Vite + TypeScript, `lightweight-charts` for candles | Simple, fast UI for the demo |
| Observability | Prometheus + Grafana, `prometheus-client` | Latency histograms and dashboards |
| Load testing | Locust (API) + a custom async order generator (engine throughput) | Realistic traders and raw throughput |
| Testing | pytest, pytest-asyncio, Hypothesis, Testcontainers | Unit, property-based and real-infrastructure tests |
| Tooling | uv, ruff, mypy, pre-commit, GitHub Actions, Makefile | Reproducible, clean, CI-checked |

### Repository layout
```
tradewire/
â”œâ”€â”€ CLAUDE.md                  # short pointer to this spec + working rules
â”œâ”€â”€ README.md
â”œâ”€â”€ Makefile                   # up, down, test, lint, bench, replay, chaos
â”œâ”€â”€ docker-compose.yml
â”œâ”€â”€ .env.example
â”œâ”€â”€ pyproject.toml
â”œâ”€â”€ core/                      # pure domain logic, no I/O
â”‚   â”œâ”€â”€ money.py               # integer paise / share types
â”‚   â”œâ”€â”€ orders.py              # Order, Side, OrderType, TimeInForce
â”‚   â”œâ”€â”€ orderbook.py           # price levels, FIFO queues
â”‚   â”œâ”€â”€ matching.py            # MatchingEngine.apply(event) -> list[event]
â”‚   â”œâ”€â”€ ledger.py              # double-entry posting rules
â”‚   â””â”€â”€ events.py              # event envelope + all event types
â”œâ”€â”€ services/
â”‚   â”œâ”€â”€ api/                   # order gateway (FastAPI)
â”‚   â”œâ”€â”€ outbox_relay/          # Postgres outbox -> Kafka
â”‚   â”œâ”€â”€ engine/                # Kafka consumer running core.matching
â”‚   â”œâ”€â”€ settlement/            # trades -> ledger
â”‚   â”œâ”€â”€ marketdata/            # Redis cache + WebSocket server
â”‚   â””â”€â”€ reconciler/            # periodic invariant checks
â”œâ”€â”€ shared/                    # kafka, db, redis, logging, metrics helpers
â”œâ”€â”€ migrations/                # Alembic
â”œâ”€â”€ web/                       # React UI
â”œâ”€â”€ tests/
â”‚   â”œâ”€â”€ unit/
â”‚   â”œâ”€â”€ property/
â”‚   â”œâ”€â”€ integration/
â”‚   â””â”€â”€ replay/
â”œâ”€â”€ bench/                     # load generators, result CSVs, plotting
â”œâ”€â”€ chaos/                     # failure-injection scripts
â”œâ”€â”€ infra/                     # prometheus.yml, grafana dashboards
â””â”€â”€ docs/
    â”œâ”€â”€ SPEC.md                # this document
    â”œâ”€â”€ architecture.md
    â”œâ”€â”€ decisions/             # ADRs
    â””â”€â”€ learning/              # one note per phase
```

## 4. Architecture and data flow

All writes enter through the API, become events in Kafka, and every other service derives its state from those events.
```mermaid
flowchart LR
  C[Client / Web UI] -->|REST| API[Order API]
  API -->|reserve funds +<br/>outbox row, 1 txn| PG[(PostgreSQL)]
  PG --> RELAY[Outbox relay]
  RELAY -->|orders.commands| K[(Kafka)]
  K --> ENG[Matching engine<br/>1 per partition]
  ENG -->|orders.events<br/>trades| K
  K --> SET[Settlement]
  SET -->|ledger postings| PG
  K --> MD[Market data]
  MD --> R[(Redis)]
  MD -->|WebSocket| C
  REC[Reconciler] --> PG
```

One sentence per hop: the API validates and reserves funds in one database transaction that also writes an outbox row; the relay publishes that row to Kafka; the engine matches and emits order and trade events; settlement posts trades to the ledger and releases reservations; market data maintains Redis views and streams them; the reconciler checks invariants.

### Order lifecycle
```mermaid
sequenceDiagram
  participant U as Client
  participant A as Order API
  participant D as Postgres
  participant K as Kafka
  participant E as Engine
  participant S as Settlement
  U->>A: POST /orders (Idempotency-Key)
  A->>D: txn: idempotency row, hold funds, order row, outbox row
  A-->>U: 202 Accepted (order_id, status=PENDING)
  D->>K: relay publishes OrderSubmitted
  K->>E: consume in partition order
  E->>K: OrderAccepted, TradeExecuted, OrderFilled
  K->>S: consume trades
  S->>D: txn: ledger postings, release holds, mark processed
  K-->>U: order + trade updates via WebSocket
```

### Order state machine
```mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> REJECTED
  PENDING --> OPEN
  OPEN --> PARTIALLY_FILLED
  PARTIALLY_FILLED --> PARTIALLY_FILLED
  OPEN --> FILLED
  PARTIALLY_FILLED --> FILLED
  OPEN --> CANCELLED
  PARTIALLY_FILLED --> CANCELLED
  FILLED --> [*]
  CANCELLED --> [*]
  REJECTED --> [*]
```

An IOC or market order that cannot fill fully goes to CANCELLED for its remainder in the same engine step.

### Key architectural decisions

| Decision | Choice | Reason |
| --- | --- | --- |
| Engine concurrency | Single-threaded per partition, no locks | Deterministic ordering (LMAX-style); scale by adding partitions |
| Partition key | Stock symbol | All events for one symbol stay strictly ordered |
| Partitions | 6 for `orders.commands` | Symbols spread across 6 engine instances in one consumer group |
| API to Kafka | Transactional outbox, not a direct produce | A DB commit and its event can never diverge |
| Consumer semantics | At-least-once delivery + idempotent handlers | Simpler and more robust than end-to-end exactly-once |
| Engine recovery | Snapshot every N events + replay after snapshot offset | Bounded recovery time |
| Balance model | Ledger is the source of truth; balances are a derived projection | Auditable and reconcilable |

## 5. Domain model, events, topics and schema

Events are the source of truth; database tables are either write-side safety (idempotency, holds, outbox) or projections that can be rebuilt.

### Units
- Cash: integer **paise** (â‚¹1 = 100). Prices: integer paise per share, with a tick size of 5 paise.
- Quantity: integer shares, lot size 1.
- Timestamps: UTC, nanosecond integers in events; `timestamptz` in Postgres.

### Event envelope
```json
{
  "event_id": "uuid",
  "event_type": "TradeExecuted",
  "schema_version": 1,
  "symbol": "INFY",
  "sequence": 184223,
  "causation_id": "uuid of the event that caused this one",
  "trace_id": "uuid carried from the API request",
  "ts_ns": 1789600000000000000,
  "payload": { }
}
```

`sequence` is a gap-free, per-symbol counter assigned by the engine. Consumers use it to detect gaps and ignore duplicates.

### Event types

| Event | Emitted by | Payload (key fields) |
| --- | --- | --- |
| OrderSubmitted | API (via outbox) | order_id, account_id, side, type, tif, price, qty, idempotency_key |
| CancelRequested | API (via outbox) | order_id, account_id |
| OrderAccepted | Engine | order_id, resting_qty |
| OrderRejected | Engine | order_id, reason |
| TradeExecuted | Engine | trade_id, buy_order_id, sell_order_id, buyer, seller, price, qty, aggressor_side |
| OrderFilled / OrderPartiallyFilled | Engine | order_id, filled_qty, remaining_qty, avg_price |
| OrderCancelled | Engine | order_id, cancelled_qty, reason (USER, IOC_REMAINDER, MARKET_NO_LIQUIDITY) |
| BookSnapshotTaken | Engine | snapshot_id, kafka_offset, sequence |
| TradeSettled | Settlement | trade_id, journal_id |

### Kafka topics

| Topic | Key | Partitions | Retention | Producers â†’ consumers |
| --- | --- | --- | --- | --- |
| `orders.commands` | symbol | 6 | infinite (compaction off) | outbox relay â†’ engine |
| `orders.events` | symbol | 6 | infinite | engine â†’ market data, API status projector |
| `trades` | symbol | 6 | infinite | engine â†’ settlement, market data |
| `settlement.events` | account_id | 6 | 7 days | settlement â†’ market data (balance pushes) |
| `*.dlq` | same as source | 1 | 30 days | any consumer â†’ operators |

Producers use `acks=all` and `enable.idempotence=true`. Consumers commit offsets only after their side effects are durable.

### PostgreSQL schema (core tables)

| Table | Purpose | Key columns and constraints |
| --- | --- | --- |
| `accounts` | Traders | id, api_key_hash, created_at |
| `instruments` | Tradable symbols | symbol PK, tick_size, active |
| `idempotency_keys` | Retry-safe API | (account_id, key) PK, request_hash, response_json, created_at |
| `orders` | Order projection | id PK, account_id, symbol, side, type, tif, price, qty, filled_qty, status, updated_at |
| `holds` | Reserved cash or shares | order_id PK, account_id, asset, amount_remaining, CHECK amount_remaining >= 0 |
| `outbox` | Events waiting for Kafka | id bigserial, topic, key, payload jsonb, published_at NULL |
| `ledger_accounts` | Chart of accounts | id, owner_account_id, asset (INR or symbol), kind (AVAILABLE, HELD, EXCHANGE) |
| `journal_entries` | One business transaction | id, trade_id UNIQUE NULL, kind, created_at |
| `postings` | Debits and credits | id, journal_id, ledger_account_id, amount (signed bigint) |
| `balances` | Derived projection | (ledger_account_id) PK, amount, CHECK amount >= 0 for AVAILABLE and HELD |
| `processed_events` | Consumer dedup | (consumer, event_id) PK |
| `engine_snapshots` | Recovery points | symbol, sequence, kafka_offset, blob (bytea), created_at |

A database constraint (deferred trigger) enforces that postings in each journal entry sum to zero per asset. Deposits in the seed script credit AVAILABLE and debit an EXCHANGE funding account, so the ledger balances from day one.

## 6. Component specifications

Six services plus a pure core library; each service is small and owns one responsibility.

### 6.1 Order API (`services/api`)

| Method and path | Purpose |
| --- | --- |
| `POST /v1/orders` | Place an order; requires `Idempotency-Key` header; returns 202 with `order_id` |
| `DELETE /v1/orders/{id}` | Request cancel; returns 202 |
| `GET /v1/orders/{id}` | Order status from the projection |
| `GET /v1/orders?status=&symbol=` | List own orders, cursor pagination |
| `GET /v1/accounts/me/balances` | Available and held cash and shares |
| `GET /v1/trades?symbol=` | Own trade history |
| `GET /v1/marketdata/{symbol}/book` | Depth from Redis |
| `GET /v1/marketdata/{symbol}/candles` | 1-minute OHLC |
| `GET /healthz`, `GET /metrics` | Ops |

Behaviour:
- **Auth:** `Authorization: Bearer `; keys stored as SHA-256 hashes.
- **Rate limit:** Redis token bucket implemented as a Lua script, 50 requests/second per account, burst 100; returns 429 with `Retry-After`.
- **Validation:** price is a positive multiple of the tick size; qty > 0; market orders carry no price; symbol exists and is active.
- **Idempotency:** in the same transaction, insert into `idempotency_keys`. Same key + same request hash returns the stored response. Same key + different body returns 422. Keys expire after 24 hours.
- **Fund reservation:** buy limit holds `price Ã— qty`; buy market holds `qty Ã— collar price` (last trade price + 5%, rejected if no reference price); sell holds `qty` shares. Holds move money from AVAILABLE to HELD through a journal entry. Insufficient funds returns 422 immediately and nothing is published.
- **Outbox:** the same transaction writes the `orders` row (status PENDING) and an `outbox` row with `OrderSubmitted`.
- **Errors:** RFC 7807 problem-details JSON everywhere.

### 6.2 Outbox relay (`services/outbox_relay`)
- Polls `outbox` with `SELECT â€¦ WHERE published_at IS NULL ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED`.
- Produces to Kafka with idempotent producer settings, waits for acks, then sets `published_at`.
- A crash between produce and update causes a re-publish; downstream deduplicates by `event_id`.
- Exposes `outbox_lag_rows` and `outbox_oldest_unpublished_seconds` metrics.

### 6.3 Matching engine (`core/matching.py` + `services/engine`)

Core rules (pure code):
- Order book per symbol: bids sorted high to low, asks low to high, each price level a FIFO queue. Use `sortedcontainers.SortedDict` for levels and a dict `order_id â†’ node` for O(1) cancel.
- **Price-time priority.** The incoming (aggressor) order matches against the best opposite level while prices cross. The trade price is always the resting order's price.
- Partial fills leave the remainder resting (GTC limit) or cancelled (IOC, market).
- **Self-trade prevention:** if an order would match the same account's resting order, cancel the resting order (cancel-oldest policy) and continue.
- Market buy stops when the collar price is exceeded or the hold is used up.
- `apply(command) -> list[event]` is deterministic: the same command sequence always yields the same events and the same `sequence` numbers. Trade IDs are derived deterministically (`symbol-sequence`), never random.

Service wrapper:
- One consumer group; each instance owns the partitions Kafka assigns it and runs one engine per symbol in a single thread.
- For each command: apply, produce the resulting events in one Kafka **transaction** together with the consumed offset (read-process-write), so input progress and output events commit atomically.
- Snapshot every 10,000 commands per symbol to `engine_snapshots` (serialized book + sequence + input offset).
- **Recovery:** on partition assignment, load the latest snapshot, seek to its offset, and replay. Output events whose sequence is at or below the last published sequence are suppressed.
- Metrics: `engine_apply_seconds` histogram, `engine_book_depth`, `engine_orders_total{result}`.

### 6.4 Settlement (`services/settlement`)
- Consumes `trades` (at-least-once). For each `TradeExecuted`, in one DB transaction:Insert into `processed_events`; on conflict, skip (duplicate).
- Create a journal entry with `trade_id` UNIQUE.
- Buyer: HELD cash â†’ seller AVAILABLE cash for `price Ã— qty`. Release any excess hold (limit price above trade price) back to buyer AVAILABLE.
- Seller: HELD shares â†’ buyer AVAILABLE shares for `qty`.
- Decrement `holds.amount_remaining`; update `balances`.
- Write `TradeSettled` to the outbox.
- Also consumes `OrderCancelled` and `OrderRejected` from `orders.events` to release the remaining hold.
- Commits the Kafka offset after the DB commit. Poison messages go to `trades.dlq` after 5 retries with exponential backoff.

### 6.5 Market data (`services/marketdata`)
- Consumes `orders.events` and `trades`, and maintains per symbol in Redis:`book:{symbol}` top-10 depth (hash, updated per event),
- `trades:{symbol}` capped list of the last 200 trades,
- `candles:{symbol}:1m` sorted set of OHLCV buckets.
- Publishes compact updates to Redis pub/sub channel `md:{symbol}`.
- WebSocket endpoint `/ws`: clients subscribe to `book`, `trades` and `candles` per symbol, plus a private `orders` channel authenticated by API key. Each WebSocket server instance subscribes to Redis pub/sub, so any number of instances can serve clients.
- Gap handling: every message carries the symbol `sequence`; clients that detect a gap refetch a snapshot over REST.
- Slow consumers: bounded per-connection queue (1,000 messages); overflow drops the connection with close code 1013.

### 6.6 Reconciler (`services/reconciler`)

Runs every 30 seconds and on demand (`make reconcile`). Checks every invariant in section 7 against Postgres, exports `reconciliation_failures_total`, and logs the exact rows involved when a check fails.

### 6.7 Web UI (`web/`)

One page: symbol picker, candle chart, order book ladder, trade tape, order entry form (with an auto-generated idempotency key), open orders with cancel buttons, and balances. Account selector for three seeded demo traders. No design polish beyond clean and readable.

## 7. Correctness invariants and failure handling

These invariants must hold at all times; tests, the reconciler and chaos runs all check the same list.

### Invariants

| ID | Invariant | Checked by |
| --- | --- | --- |
| I1 | Postings in every journal entry sum to zero per asset | DB trigger, reconciler |
| I2 | Total supply of each asset (cash, each symbol) never changes except through explicit deposit entries | Reconciler, property tests |
| I3 | No AVAILABLE or HELD balance is ever negative | DB CHECK, reconciler |
| I4 | `balances` equals the sum of `postings` per ledger account | Reconciler |
| I5 | For every open order, its hold is â‰¥ what it can still consume | Reconciler |
| I6 | An order's `filled_qty` never exceeds its `qty` | Engine assertion, property tests |
| I7 | Each `trade_id` is settled exactly once | UNIQUE constraint, reconciler |
| I8 | A book never rests crossed (best bid .md` written with all six parts from section 2
- Commits pushed; short phase summary given before starting the next phase

### Stretch goals (only after phase 9)
- Rewrite `core/matching.py` in Rust with PyO3 and compare throughput against the Python version.
- Stop orders and a simple opening auction.
- Per-account position limits and a pre-trade risk check.
- Avro or Protobuf event schemas with a schema registry.
- Deploy the stack to a single cloud VM with a public read-only demo.

## 10. Deliverables, README and interview prep

The finished repo must let a recruiter understand the project in two minutes and let the author defend every design choice.

### Final deliverables
- Working system started with `make up && make seed && make demo` (the demo script runs three bots trading for 60 seconds).
- README with: one-paragraph pitch, architecture diagram, 30-second demo GIF of the web UI, feature list, results table (throughput, p50/p99, recovery time), benchmark charts, correctness guarantees with links to the tests that prove them, and a "Design decisions" section linking the ADRs.
- `docs/architecture.md`: deeper walkthrough of every service and topic.
- `docs/learning/`: one note per phase (section 2), plus `docs/learning/00-reading-order.md` that tells a newcomer which notes and files to read first.
- `docs/interview-guide.md` (below).
- Green CI badge and coverage badge.

### `docs/interview-guide.md` contents

Claude Code writes this last, using the real numbers and code from the finished repo:
- **60-second pitch** and a **5-minute walkthrough** script that follows the order lifecycle diagram.
- **Deep-dive answers (with file references)** to at least these questions:Why is the matching engine single-threaded, and how does the system still scale?
- How does a retried API request avoid placing two orders?
- What happens if the API crashes after the database commit but before Kafka? Explain the outbox pattern.
- Kafka delivered a trade twice. Walk through why settlement stays correct.
- Exactly-once vs at-least-once plus idempotency: what does this system use where, and why?
- How is the order book recovered after a crash? Why snapshots?
- Why partition by symbol, and what breaks with one very hot symbol?
- Why double-entry accounting instead of a balance column?
- Why integers for money?
- How do you know replay is deterministic? What would break determinism?
- What happens to WebSocket clients that fall behind?
- How would you scale this to 10,000 symbols or 100Ã— the traffic?
- **Known limitations** stated honestly (single region, Python engine speed, no auction, simplified risk checks) and how each would be addressed.
- **Resume bullets** filled in with the measured numbers, for example: *Built an event-sourced trading platform (FastAPI, Kafka, PostgreSQL, Redis) with a deterministic price-time matching engine, double-entry settlement, transactional outbox and idempotent consumers; [X] orders/sec per symbol, p99 [Y] ms, crash recovery in [Z] s with replay tests proving zero lost or duplicated trades.*

### Definition of done

All ten phases pass their acceptance checks, all invariants hold after every chaos script, benchmark results and charts are committed, and every phase has its learning note.
