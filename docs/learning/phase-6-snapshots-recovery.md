# Phase 6 — Snapshots, recovery and replay

## What was built

The machinery that lets the exchange survive a crash and prove it never lost or
invented a trade. Three things:

- **Engine snapshots** — every N commands per symbol, the engine serializes its
  book, sequence and dedup set to `engine_snapshots` with the Kafka partition and
  offset.
- **Restore-and-replay recovery** — on restart, the engine restores the latest
  snapshot, seeks back, and replays up to the committed offset *without
  re-publishing* the events already emitted.
- **A replay tool and tests** — `make replay` rebuilds the whole event stream from
  offset 0 and can diff it against the live log; the replay tests prove a
  100,000-command session is byte-identical whether rebuilt from zero or from a
  snapshot (I9), with a gap-free sequence (I10).

```mermaid
flowchart LR
  subgraph "normal"
    C[(orders.commands)] --> E[Engine] -->|events| K[(orders.events / trades)]
    E -. every N cmds .-> S[(engine_snapshots)]
  end
  subgraph "recovery"
    S --> R[restore latest snapshot]
    R --> Z[seek to snapshot offset]
    Z --> P[replay to committed offset\nno re-publish] --> E2[resume producing]
  end
```

## Concepts from first principles

- **Event sourcing makes recovery replay.** Because every state change is a command
  in the log and the engine is deterministic, the book at any point *is* a function
  of the commands up to there. So a fresh engine can rebuild the exact book by
  replaying the log — no separate backup needed.

- **Snapshots bound replay.** Replaying millions of commands on every restart is
  too slow. A snapshot is a periodic checkpoint of the engine's state plus the log
  offset it corresponds to, so recovery replays only the tail since the last
  checkpoint. Classic space/time trade-off: more snapshots, faster recovery.

- **Determinism is the whole game.** Rebuilding must reproduce the *same* events
  and *same* sequence numbers, byte for byte. That's why the engine has no clock
  and no randomness, and why trade ids and event ids derive from
  `(symbol, sequence)`. Replaying from zero and from a snapshot must not differ by
  a single byte (I9).

- **Don't double-publish on recovery.** The committed Kafka offset is ahead of the
  snapshot, and those in-between commands' events were already sent. Recovery
  re-applies them to rebuild the book but *suppresses* producing them — the
  committed offset is the boundary between "already emitted" and "new".

- **Rebuilding the book identically.** The order book is price levels of FIFO
  queues. Serializing the resting orders in price-time order and re-adding them
  reproduces the same queues — so even which order trades first is preserved.

## Code walkthrough (read in this order)

1. **[core/snapshot.py](../../core/snapshot.py)** — `dump_state` / `load_state`:
   the deterministic gzip'd-JSON blob (book via `OrderBook.ordered()`, sequence,
   last trade price, dedup set).
2. **[core/matching.py](../../core/matching.py)** — the new `sequence` property and
   `restore(...)` used to rehydrate an engine.
3. **[services/engine/engine_runner.py](../../services/engine/engine_runner.py)** —
   `_on_assign` / `_restore_partition` (restore + seek + set the replay boundary),
   `_replay` (silent rebuild), `_process` (normal EOS + snapshot cadence),
   `_write_snapshot`.
4. **[scripts/replay.py](../../scripts/replay.py)** — the pure `replay` helper and
   the `make replay --verify` tool.

## Design decisions and trade-offs

- **Engine snapshots (deterministic blob, every 10k)** — [ADR 0015](../decisions/0015-engine-snapshots.md).
- **Restore-and-replay with a produce-suppression boundary** — [ADR 0016](../decisions/0016-restore-and-replay-recovery.md).
- **Snapshot written after the Kafka transaction, not inside it.** A snapshot is a
  hint; a failed write just costs a little more replay, so it stays out of the
  read-process-write atom.
- **JSON over pickle.** Snapshots are gzip'd JSON — larger than pickle but
  inspectable and versionable, which mattered while getting recovery right.

## Try it yourself

The determinism guarantees are proven purely (no infrastructure):

```bash
uv run pytest -m replay tests/replay        # 100k-command session, I9 + I10
```

The crash-recovery guarantee runs on real Kafka + Postgres:

```bash
uv run pytest tests/integration/test_recovery.py -v   # kill mid-load, recover
```

Observed on 2026-09-18:

```text
tests/replay/test_replay.py ..                                    [2 passed in 11.28s]
tests/integration/test_recovery.py::...recovers_without_lost_or_duplicate_trades PASSED
```

Against a running stack, `make up && make topics`, drive some orders through the
API, then `make replay --verify` to rebuild the engine from offset 0 and confirm
the replayed events match the live `orders.events` / `trades` byte-for-byte.

## Interview questions

1. **How is the order book recovered after a crash, and why snapshots?** *The book
   is a deterministic function of the command log, so a fresh engine replays the
   log to rebuild it. Replaying from zero is unbounded, so the engine periodically
   snapshots its state and the log offset; recovery restores the latest snapshot
   and replays only the tail — bounded restart time.*

2. **How do you know replay is deterministic? What would break it?** *Same commands
   always yield the same events and sequence numbers — no wall clock, no
   randomness, ids derived from `(symbol, sequence)`. A replay test diffs a
   from-zero rebuild against a from-snapshot rebuild over 100k commands and asserts
   zero differences. Introducing `time.now()`, a random tie-break, or iterating a
   set would break it.*

3. **On recovery, why don't the replayed commands double-publish their events?**
   *The committed Kafka offset marks what was already emitted. Commands below that
   boundary are re-applied to rebuild the book but produce nothing; only commands
   at or beyond it are published. So no trade is emitted twice and the sequence
   stays gap-free.*

4. **A partition carries several symbols with snapshots at different offsets — does
   recovery still work?** *Yes. Each symbol is restored from its own latest
   snapshot; the partition seeks to the minimum of their offsets; and any command
   already folded into a symbol's snapshot is skipped by that engine's dedup set.*

5. **Why write the snapshot outside the Kafka transaction?** *A snapshot is only a
   recovery optimization. Putting it in the read-process-write transaction would
   couple correctness to a best-effort write; keeping it separate means a failed
   snapshot just means a bit more replay next time, never a lost or duplicated
   event.*

6. **How does a snapshot rebuild the exact book, including who trades first?** *The
   resting orders are serialized in price-time order and re-added, which
   reconstructs each price level's FIFO queue — so time priority within a price is
   preserved, not just the price levels.*

7. **What bounds recovery time, and how would you tune it?** *At most
   `snapshot_every` commands of replay per symbol, plus one snapshot load. Snapshot
   more often for faster recovery at the cost of more write volume; less often to
   save writes at the cost of longer replays.*
