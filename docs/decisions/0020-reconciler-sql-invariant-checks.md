# 20. The reconciler re-checks invariants in SQL against Postgres

Date: 2026-09-20

## Status

Accepted

## Context

Several invariants are already enforced at write time — I1 by a deferred trigger,
I3 by a CHECK, I7 by a UNIQUE constraint. But enforcement can be bypassed by a bug,
a manual fix, a migration, or a partially-applied change, and some invariants (I2,
I4, I5, I8) aren't expressible as a single-row constraint at all. We need an
independent watchdog that reads the committed state and says whether the books are
consistent (spec §6.6).

## Decision

A reconciler service runs every 30 seconds (and on demand via `make reconcile`,
which the chaos scripts call). Each invariant is **one SQL query that returns the
offending rows** — an empty result means it holds:

- **I1** postings per journal sum to zero per asset; **I2** all balances per asset
  net to zero; **I3** no non-EXCHANGE balance is negative; **I4** each balance
  equals the sum of its postings; **I5** every open order's hold covers what it can
  still consume; **I6** `filled_qty <= qty`; **I7** no `trade_id` is settled twice;
  **I8** no symbol's resting book is crossed.

A violation increments `reconciliation_failures_total{check=...}`, logs the exact
rows, and sets `reconciliation_ok` to 0. `--once` exits non-zero on any failure, so
it doubles as a gate in scripts and CI.

I9 (byte-identical replay) and I10 (gap-free sequence) live in the Kafka log, not
Postgres, so they are covered by the replay tests and the chaos replay check.

## Consequences

- A single, authoritative statement of "are the books consistent?" that is
  independent of the write path — belt-and-suspenders over the DB constraints.
- Checks are plain SQL: easy to read, cheap to run, and they return the actual bad
  rows for debugging rather than just a boolean.
- The checks read a live, concurrently-updated database, so a check that spans two
  asynchronously-updated tables (e.g. I5, hold vs `filled_qty`) can flicker under
  load; it is meaningful at rest, which is when the chaos scripts assert it.
- Full-table aggregates cost more as data grows; fine at this scale, and boundable
  later by scoping to recently-changed accounts.
