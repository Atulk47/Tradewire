# Architecture

Tradewire is an **event-sourced** exchange. The Kafka log is the source of truth for
the order flow; Postgres holds the authoritative ledger and the read projections;
Redis holds the market-data views. Every service is small, single-purpose, and either
pure or an idempotent consumer.

```mermaid
flowchart LR
  C[Client / React UI] -->|REST| API[Order API]
  API -->|reserve funds + outbox row, 1 txn| PG[(PostgreSQL)]
  PG --> RELAY[Outbox relay]
  RELAY -->|orders.commands| K[(Kafka)]
  K --> ENG[Matching engine]
  ENG -->|orders.events / trades| K
  K --> SET[Settlement] -->|journal postings| PG
  K --> PROJ[Projector] -->|order status| PG
  K --> MD[Market data] --> R[(Redis)]
  MD -->|WebSocket| C
  REC[Reconciler] --> PG
```

## The order lifecycle in one paragraph

A client `POST`s an order. The **API** authenticates it, rate-limits it, reserves
funds (a ledger hold), and writes the `orders` row **and** an `outbox` row in one
Postgres transaction. The **outbox relay** ships that row to `orders.commands`. The
**matching engine** consumes it, matches against its in-memory book, and produces
`orders.events` and `trades` in one Kafka transaction that also commits the consumed
offset (exactly-once). **Settlement** consumes `trades` and moves cash and shares in
the double-entry ledger, exactly once. The **projector** folds `orders.events` into the
`orders` table so reads reflect matching. **Market data** folds events into Redis views
and pushes them to browsers over WebSocket. The **reconciler** independently checks the
ledger invariants every 30 seconds.

## Services

| Service | Consumes | Produces / writes | Guarantee |
| --- | --- | --- | --- |
| **Order API** (`services/api`) | REST | `orders` + `outbox` (1 txn), fund holds | Idempotent intake; order and event never diverge |
| **Outbox relay** (`services/outbox_relay`) | `outbox` (SKIP LOCKED) | `orders.commands` | At-least-once; dedup downstream |
| **Matching engine** (`services/engine` + `core/matching.py`) | `orders.commands` | `orders.events`, `trades` | Exactly-once (read-process-write txn); deterministic |
| **Settlement** (`services/settlement`) | `trades`, cancels/rejects | ledger journals, `settlement.events` | Exactly-once (I7); balances exact to the paisa |
| **Projector** (`services/projector`) | `orders.events` | `orders.status` / `filled_qty` | At-least-once + idempotent absolute writes |
| **Market data** (`services/marketdata`) | `orders.events`, `trades`, `settlement.events` | Redis views + pub/sub; REST + `/ws` | Derived, rebuilt from the log on start |
| **Reconciler** (`services/reconciler`) | Postgres | `reconciliation_failures_total` | Independent invariant check (I1–I8) |

`core/` is pure Python — `money`, `orders`, `orderbook`, `matching`, `ledger`, `events`,
`snapshot` — with no I/O, so it is deterministic and easy to test. All side effects live
in `services/`; `shared/` holds the Kafka/DB/Redis/logging/metrics helpers.

## Topics

| Topic | Key | Retention | Producer → consumer |
| --- | --- | --- | --- |
| `orders.commands` | symbol | infinite | relay → engine |
| `orders.events` | symbol | infinite | engine → projector, market data |
| `trades` | symbol | infinite | engine → settlement, market data |
| `settlement.events` | account | 7 days | settlement → market data |
| `*.dlq` | source key | 30 days | poison messages |

Keying by **symbol** makes each symbol a single ordered stream on one partition, so one
engine instance owns a symbol and matching is deterministic per symbol while the system
still scales across symbols/partitions.

## Where correctness comes from

- **Producer/consumer never diverge** — the transactional outbox (API writes order +
  outbox in one txn; the relay ships it).
- **No duplicate trades under retries** — the engine's exactly-once Kafka transaction
  and command dedup; settlement's `processed_events` + UNIQUE `trade_id`.
- **No money created or lost** — double-entry postings that sum to zero (I1), atomic
  balance increments (no lost updates), and a DB CHECK against negative balances (I3).
- **Bounded, lossless recovery** — periodic engine snapshots plus restore-and-replay,
  so a killed engine resumes in a fraction of a second with zero lost/duplicated trades.
- **An independent witness** — the reconciler recomputes the invariants from committed
  state, out of band from the write path.

See the per-phase notes in [learning/](learning/) and the ADRs in
[decisions/](decisions/) for the reasoning behind each choice.
