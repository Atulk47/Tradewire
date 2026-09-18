# 15. Engine snapshots: deterministic blob, every 10k commands

Date: 2026-09-18

## Status

Accepted

## Context

Recovering the engine by replaying `orders.commands` from offset 0 is correct
(the engine is deterministic) but unbounded — after millions of commands a restart
would take minutes. We need periodic checkpoints so a new owner replays only a
little, while never compromising the exactly-once, gap-free event stream.

## Decision

Every `snapshot_every` commands per symbol (10,000 in production), the engine
serializes its state to `engine_snapshots`:

- **What:** the sequence counter, last trade price, the resting order book, and
  the command-dedup set. The book is written in **price-time order**
  (`OrderBook.ordered()`), so re-adding the orders rebuilds a byte-identical book
  including FIFO within each level.
- **How:** gzip'd JSON with a fixed `mtime`, so equal state serializes to equal
  bytes (`core.snapshot`). The row records the input **partition and offset**
  (offset = the next command to read) alongside the blob.
- **When:** written in its own database transaction *after* the command's Kafka
  transaction commits — a snapshot is a recovery hint, not part of the
  read-process-write atom, so a failed snapshot write only costs a little extra
  replay, never correctness.

## Consequences

- Recovery replays at most `snapshot_every` commands per symbol — bounded restart
  time, tunable against snapshot cost.
- The dedup set travels in the snapshot, so a duplicate command that straddles a
  restart is still recognised (closes the Phase 4 limitation noted in ADR 0009).
- Snapshots are self-contained and inspectable (gzip'd JSON), which helped debug
  recovery; a binary format would be smaller but opaque.
- A large book makes a large snapshot; at this scale JSON is fine, and the blob
  compresses well.
