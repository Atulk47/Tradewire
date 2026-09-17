# 13. Poison messages to a DLQ with bounded exponential backoff

Date: 2026-09-18

## Status

Accepted

## Context

A single bad message on the `trades` topic must not wedge settlement forever.
Transient failures (a brief database hiccup) should be retried; a genuinely
un-settleable "poison" message (malformed, or referencing state that will never
exist) must be set aside so the stream keeps flowing, without ever silently
dropping it (spec §6.4).

## Decision

Each message is processed with **bounded retries and exponential backoff**: up to
five attempts with sleeps of 0.1, 0.2, 0.4, 0.8, 1.6 seconds. If all five fail,
the raw message is produced to the **dead-letter queue** for its source topic
(`trades.dlq` or `orders.events.dlq`, one partition, 30-day retention) and the
consumer offset is committed so processing moves on.

Because settlement is idempotent (ADR 0012), retrying a message that had a
*partial* effect is safe — a retry that re-runs after a successful-but-uncommitted
attempt is deduplicated by `processed_events`.

## Consequences

- One poison message can't halt settlement; it is quarantined in the DLQ for a
  human (or a Phase 8 tool) to inspect and replay, never lost.
- Transient errors recover on their own within a few seconds.
- The backoff sleeps block the single consumer loop; at this scale that is fine,
  and it naturally rate-limits a failing dependency. A busier deployment would
  move retries off the main loop.
- The DLQ is keyed by symbol like its source, so replays preserve per-symbol
  ordering.
