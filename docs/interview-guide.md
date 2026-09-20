# Interview guide

Everything you need to present and defend Tradewire, with the real numbers from this
repo and file references you can open live.

## 60-second pitch

> Tradewire is a small but production-grade, event-sourced stock exchange. Clients
> place orders over a REST API; a per-symbol matching engine pairs them with price-time
> priority; trades settle into a double-entry ledger; and live market data streams to
> browsers over WebSocket. Every state change is a Kafka event, so the whole exchange
> can be rebuilt by replaying the log. It's built correctness-first — no money or shares
> are ever created, lost, or double-counted, even under crashes, retries, and duplicate
> delivery — and I prove that with property tests, replay tests, an independent
> reconciler, and chaos scripts. The matching core does ~13,000 orders/sec in-process,
> crash recovery replays a snapshot interval in about a third of a second, and the
> reconciler actually caught a real concurrency bug under chaos load that I then fixed.

## 5-minute walkthrough (follow the order lifecycle)

1. **Place** — `POST /v1/orders` ([services/api/orders_service.py](../services/api/orders_service.py)):
   API-key auth, Redis token-bucket rate limit, validation, a fund **hold**, and the
   `orders` row **plus** an `outbox` row in **one** Postgres transaction.
2. **Relay** — [services/outbox_relay/relay.py](../services/outbox_relay/relay.py) claims
   unpublished outbox rows with `FOR UPDATE SKIP LOCKED` and ships them to
   `orders.commands`.
3. **Match** — [core/matching.py](../core/matching.py) (pure) inside
   [services/engine/engine_runner.py](../services/engine/engine_runner.py): matches and
   produces `orders.events` / `trades` in one Kafka transaction that also commits the
   offset (exactly-once).
4. **Settle** — [services/settlement/settlement.py](../services/settlement/settlement.py):
   double-entry postings, buyer excess released, both holds drawn down — exactly once.
5. **Project & stream** — [services/projector](../services/projector) updates order
   status; [services/marketdata](../services/marketdata) folds events into Redis and
   pushes to the [React UI](../web/src/App.tsx).
6. **Verify** — [services/reconciler](../services/reconciler) checks the ledger
   invariants every 30 seconds.

## Deep-dive answers

**Why is the matching engine single-threaded, and how does the system still scale?**
Determinism: one thread per symbol means the same command sequence always yields the
same trades and sequence numbers, which is what makes replay and recovery possible
(`core/matching.py`). It scales *horizontally* by symbol — each symbol is one Kafka
partition, so N engine instances own disjoint symbols. The limit is a single hot symbol
(see below).

**How does a retried API request avoid placing two orders?**
An `Idempotency-Key` header is recorded with a hash of the request in the **same
transaction** as the order (`orders_service.place_order`, [ADR 0007](decisions/0007-idempotent-transactional-order-intake.md)).
Same key + same body returns the stored response; same key + different body is a 422.

**What happens if the API crashes after the DB commit but before Kafka? (outbox)**
Nothing is lost. The API never writes to Kafka directly; it writes the order and an
`outbox` row in one transaction. If it dies after that commit, the event is still in the
outbox and the relay publishes it on recovery — the transactional outbox pattern
([ADR 0010](decisions/0010-outbox-relay-delivery.md)).

**Kafka delivered a trade twice. Why does settlement stay correct?**
Settlement is idempotent: a `processed_events` row keyed by event id, plus a UNIQUE
`trade_id` on the settlement journal (I7, [ADR 0012](decisions/0012-exactly-once-settlement.md)).
The chaos script `chaos/duplicate_trades.py` re-publishes every trade and the journal
count is unchanged.

**Exactly-once vs at-least-once + idempotency — what's used where, and why?**
The engine uses Kafka **exactly-once** (read-process-write transaction) because the
per-symbol sequence must never diverge ([ADR 0009](decisions/0009-exactly-once-matching-engine.md)).
Everything else is **at-least-once + idempotent**, which is simpler and just as safe:
the relay may double-publish; settlement and the projector dedupe/write absolutely.

**How is the order book recovered after a crash? Why snapshots?**
The book is a deterministic fold of the command log, so a fresh engine replays the log.
Replaying from zero is unbounded, so the engine snapshots its state every N commands and
recovery restores the latest snapshot and replays only the tail, suppressing events
before the committed offset ([ADR 0015](decisions/0015-engine-snapshots.md),
[ADR 0016](decisions/0016-restore-and-replay-recovery.md)). Measured: a 10,000-command
interval replays in **~0.34 s**.

**Why partition by symbol, and what breaks with one very hot symbol?**
Per-symbol ordering and horizontal scale. The limit: a single symbol is one partition
and one engine thread, so an 80/20 hot symbol caps at one engine's throughput (~13k/s
here); you can't parallelize a single symbol without giving up its total order.

**Why double-entry accounting instead of a balance column?**
Because a balance column can silently drift; double-entry can't. Every movement is a
journal whose postings sum to zero per asset (I1), and a balance is the sum of its
postings (I4). That's auditable and self-checking — which is exactly how the reconciler
caught a lost-update bug.

**Why integers for money?**
Floats lose pennies. Cash is integer **paise** and quantities integer **shares**
everywhere; floats are forbidden in the money path (`core/money.py`).

**How do you know replay is deterministic? What would break it?**
`tests/replay/` runs a 100,000-command session and diffs a from-zero rebuild against a
from-snapshot rebuild — zero differences (I9). It would break with a wall clock, a random
tie-break, or iterating an unordered set in matching; that's why ids derive from
`(symbol, sequence)` and there's no clock in `core/`.

**What happens to WebSocket clients that fall behind?**
Each connection has a bounded queue (1,000); on overflow the socket is closed with code
1013 and the client reconnects and re-snapshots ([ADR 0019](decisions/0019-websocket-fanout-and-backpressure.md)).
Each message carries a sequence so a client can detect a gap and refetch.

**How would you scale to 10,000 symbols or 100× traffic?**
More Kafka partitions and more engine/API/settlement instances (they're all
partition- or account-sharded). Postgres becomes the next bottleneck — shard the ledger
by account, or move hot balances to a log-structured store. The single async API worker
here would become several workers/instances.

## Known limitations (stated honestly)

- **Single region, single broker/DB** in the dev stack; production needs replication and
  multi-AZ.
- **Python matching engine** — fast enough to explain and test (~13k/s), but a Rust/PyO3
  core would be an order of magnitude faster (a listed stretch goal).
- **No opening auction or stop orders**; market orders are IOC-like.
- **Simplified risk** — fund holds only, no position limits or pre-trade risk checks.
- **End-to-end throughput on the dev container is I/O-bound** on Docker Desktop and a
  single API worker; the design scales out, but the measured local number isn't the
  design ceiling.
- **Market-buy hold price for multi-level partial fills** is recovered heuristically
  ([ADR 0014](decisions/0014-buyer-held-price-and-excess-release.md)).

## Résumé bullets (measured numbers)

- Built an **event-sourced stock exchange** (FastAPI, Kafka, PostgreSQL, Redis, React)
  with a deterministic price-time matching engine, double-entry settlement, a
  transactional outbox, and idempotent/exactly-once consumers.
- Matching core sustains **~13,000 orders/sec** single-symbol in-process (p99 apply
  latency **332 µs**); crash recovery replays a snapshot interval in **~0.34 s** with
  replay tests proving **zero lost or duplicated trades**.
- Guaranteed correctness under crashes, retries, and duplicate delivery via **10 checked
  invariants**, an independent reconciler, and chaos scripts — the reconciler **caught a
  real lost-update concurrency bug** in the ledger, fixed with atomic increments and
  re-verified under **614 concurrent trades**.
- **85 tests** (unit, property, integration, replay) with **98 % line coverage** on the
  pure core; the full stack runs from a fresh clone with `make up && make seed &&
  make demo`.
