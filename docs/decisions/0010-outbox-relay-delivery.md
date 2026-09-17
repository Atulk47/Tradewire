# 10. Outbox relay: SKIP LOCKED batches, at-least-once, dedupe downstream

Date: 2026-09-18

## Status

Accepted

## Context

Phase 3 writes each `OrderSubmitted` / `CancelRequested` command to an `outbox`
row in the same transaction as the order (the producer side of the transactional
outbox). Something must ship those rows to Kafka (spec §6.2) without losing any,
without needing a distributed transaction between Postgres and Kafka, and ideally
with several relay instances able to share the load.

## Decision

A polling relay publishes unpublished rows in batches:

1. **Claim a batch.** `SELECT … WHERE published_at IS NULL ORDER BY id LIMIT 500
   FOR UPDATE SKIP LOCKED`. `SKIP LOCKED` lets multiple relays each grab a
   different batch with no contention and no double-publishing.
2. **Produce and wait.** Each row is produced with an **idempotent** producer
   (`enable.idempotence`, `acks=all`); `flush()` waits for the broker acks. Any
   delivery error rolls the transaction back and the rows stay unpublished.
3. **Mark published.** Only after all acks, set `published_at` and commit. A crash
   *between* produce and this commit re-publishes the batch on restart — so
   delivery is **at-least-once**, never at-most-once.

Duplicates are therefore possible, and are handled **downstream**: every command
carries an `event_id`, and the engine deduplicates by it (ADR 0009). We also
export `outbox_lag_rows` and `outbox_oldest_unpublished_seconds` gauges.

## Consequences

- No command is ever lost; at worst a command is delivered twice, which the engine
  absorbs. This is the standard, simple outbox trade-off.
- No two-phase commit between Postgres and Kafka — the only shared transaction is
  the Postgres one that claims and marks the rows.
- Ordering is best-effort by `id` per batch; strict per-symbol ordering is
  guaranteed later by the engine consuming a single partition per symbol, not by
  the relay.
- Polling adds a small idle latency (`idle_sleep` when the outbox is empty), traded
  for simplicity over `LISTEN/NOTIFY` or logical decoding.
