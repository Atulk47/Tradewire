# 12. Exactly-once settlement (processed_events + UNIQUE trade_id)

Date: 2026-09-18

## Status

Accepted

## Context

Settlement moves real money and shares between accounts, so a trade must be
settled **exactly once** (invariant I7) even though the `trades` topic is
at-least-once and settlement can crash between writing the ledger and committing
its Kafka offset. Double-settling would create money or shares out of thin air.

## Decision

Two independent guards, both inside the one DB transaction that settles a trade:

1. **`processed_events`.** Keyed by `(consumer, event_id)`. Settlement checks it
   first and returns without doing anything if the trade's `event_id` is already
   there; otherwise it inserts the row as part of the settlement transaction. This
   makes a redelivered trade a no-op.
2. **`journal_entries.trade_id` UNIQUE.** The settlement journal carries the
   `trade_id`; the UNIQUE constraint is a database-level backstop that rejects a
   second journal for the same trade even if the `processed_events` check were
   somehow bypassed.

The Kafka offset is committed **only after** the DB transaction commits
(`enable.auto.commit` off, synchronous commit). So the ordering is: settle in the
DB → commit DB → commit offset. A crash before the offset commit simply redelivers
the trade, which the guards above absorb.

## Consequences

- Money and shares move once per trade, guaranteed by application logic *and* a
  database constraint — belt and suspenders for the most safety-critical service.
- The same `processed_events` mechanism deduplicates `OrderCancelled` /
  `OrderRejected` hold-releases, so a redelivered cancel never double-releases.
- `processed_events` grows one row per settled trade/cancel; pruning old rows is
  an operational task (out of scope here, noted for Phase 8).
