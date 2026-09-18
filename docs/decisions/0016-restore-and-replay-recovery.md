# 16. Restore-and-replay recovery with a produce-suppression boundary

Date: 2026-09-18

## Status

Accepted

## Context

When the engine restarts (a crash, or a partition reassigned to another
instance), Kafka resumes the consumer at its last **committed** offset — but the
new process's order book is empty. The committed offset is ahead of the latest
snapshot, so the commands in between have to be re-applied to rebuild the book.
Their events were already published, though, so re-publishing them would create
duplicate trades and break the gap-free sequence (I10).

## Decision

On partition assignment (`on_assign`), for each partition:

1. **Restore.** Load the latest snapshot for every symbol on the partition,
   rebuilding each engine and its dedup set.
2. **Seek.** Rewind the partition to the minimum snapshot offset among those
   symbols (or 0 if none).
3. **Set a replay boundary** = the partition's committed offset.

Then process normally, with one rule: a command whose offset is **below the replay
boundary** is *replayed* — applied to rebuild state, but it produces nothing and
commits no offset. A command at or above the boundary is processed with the usual
read-process-write transaction. Commands already folded into a restored snapshot
are skipped by the dedup set, so per-symbol snapshots at different offsets on the
same partition all rebuild correctly.

## Consequences

- A killed engine resumes with **zero lost or duplicated trades**: the gap
  `[snapshot, committed)` rebuilds the book silently, and only genuinely new
  commands `[committed, …)` produce events — proven by the recovery integration
  test and the replay tests (I9/I10).
- The boundary is the committed offset, so no separate "last published sequence"
  bookkeeping is needed — Kafka's own progress marker defines what was already
  emitted.
- Recovery cost is one snapshot load plus at most `snapshot_every` silent
  re-applies per symbol.
- A stable `transactional.id` per instance keeps the exactly-once producer fenced
  across the restart.
