# 9. Exactly-once matching engine via Kafka transactions

Date: 2026-09-18

## Status

Accepted

## Context

The engine consumes commands from `orders.commands`, matches them with the pure
`core.matching.MatchingEngine`, and produces the resulting events to
`orders.events` / `trades` (spec §6.3). The relay delivers at-least-once, so a
command can arrive more than once, and the engine can crash between producing an
event and recording that it consumed the command. We must never emit an order's
events twice, and the per-symbol sequence numbers must stay exactly right, or the
whole event-sourced history becomes untrustworthy.

## Decision

The engine uses Kafka's **read-process-write** transactions (exactly-once
semantics) so the produced events and the consumed offset commit **atomically**:

1. On start, `init_transactions()` on a **transactional producer** (a stable
   `transactional.id` per instance so EOS survives restarts) and subscribe the
   consumer with `isolation.level=read_committed`.
2. For each command: `begin_transaction()`, apply it to the symbol's engine,
   `produce()` the events, then `send_offsets_to_transaction(offset+1,
   consumer_group_metadata)` and `commit_transaction()`. Any exception
   `abort_transaction()`s — nothing partial is ever visible.
3. **Command dedup.** A `command_id` already in the in-memory `_seen` set is
   counted and skipped (no events), so a relay re-publish produces nothing.

Because the offset is committed *inside* the same transaction as the events,
either both land or neither does; downstream `read_committed` consumers never see
events from an aborted attempt.

## Consequences

- No duplicate events and no offset/҂event divergence under retries and crashes —
  the acceptance test (`test_duplicate_command_produces_no_duplicate_events`)
  proves the dedup path.
- One engine instance owns a symbol at a time (single-threaded, deterministic).
  Scaling is per-partition, matching the per-symbol keying.
- **Known limitation (resolved in Phase 6):** the `_seen` set and the per-symbol
  engines live in memory. The EOS offset commit prevents re-reading committed
  commands across a restart, but a duplicate that straddles a mid-stream crash
  (processed, offset committed, then the *earlier* duplicate re-read after
  restart) is not caught until dedup state is snapshotted. Phase 6 adds snapshots
  and restore-and-replay to make this durable.
