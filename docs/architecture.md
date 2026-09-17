# Tradewire architecture

This document grows with the build. See [SPEC.md](SPEC.md) §4 for the authoritative
architecture and data-flow description. Each service gets a detailed section here as it
is implemented.

## Data flow (summary)

All writes enter through the API, become events in Kafka, and every other service derives
its state from those events:

1. **API** validates an order and, in **one Postgres transaction**, reserves funds
   (AVAILABLE → HELD), writes the `orders` row (PENDING), and writes an `outbox` row.
2. **Outbox relay** publishes unpublished outbox rows to Kafka `orders.commands`.
3. **Matching engine** (one per partition, single-threaded, deterministic) consumes
   commands and emits `orders.events` and `trades`.
4. **Settlement** posts trades to the double-entry ledger and releases holds.
5. **Market data** maintains Redis views (book, tape, candles) and streams them over
   WebSocket.
6. **Reconciler** periodically checks the correctness invariants (I1–I10).

## Services

- **api** — order gateway. _(Phase 3)_
- **outbox_relay** — Postgres outbox → Kafka. _(Phase 4)_
- **engine** — Kafka consumer running the pure `core.matching`. _(Phase 4, 6)_
- **settlement** — trades → ledger. _(Phase 5)_
- **marketdata** — Redis views + WebSocket. _(Phase 7)_
- **reconciler** — periodic invariant checks. _(Phase 8)_

## Pure core

`core/` holds I/O-free domain logic: `money`, `orders`, `orderbook`, `matching`,
`ledger`, `events`. It is unit- and property-tested in isolation and is the part a reader
should understand first.
