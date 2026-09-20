# 22. Atomic balance increments to prevent lost updates

Date: 2026-09-20

## Status

Accepted

## Context

Posting a journal entry updates each affected `balances` row. The first
implementation did a read-modify-write in the ORM — `balance.amount += delta` —
which reads the current value into the process and writes back a computed value.
When two transactions touch the *same* balance concurrently (e.g. the API placing a
hold on a trader while settlement posts a trade that credits the same trader), both
read the old value and the second write clobbers the first: a **lost update**. The
postings are all recorded, but the balance under-counts, so I4 (balance = sum of
postings) and I2 (supply conserved) break.

This did not show under the low-concurrency unit and integration tests. Phase 8's
reconciler, run under chaos load, flagged it immediately — off by a fixed 75,075
paise.

## Decision

Update balances with an **atomic in-place statement** instead of a read-modify-write:

```sql
UPDATE balances SET amount = amount + :delta WHERE ledger_account_id = :id
```

Both `post_journal` and `post_journal_async` now issue this (`shared/ledger_repo.py`).
The database performs the read and write as one row-locked operation, so concurrent
posters serialise on the row and no update is lost. The non-negative CHECK (I3) still
fires on the result, so "insufficient funds" detection is unchanged.

## Consequences

- Concurrent holds and settlements on the same account are correct; verified live
  with **614 concurrent trades plus an engine kill**, after which all eight invariants
  hold.
- Writes to a hot account now serialise on its balance row — the right trade-off
  (correctness over raw throughput on a contended account), and a reason a single hot
  symbol/account is a throughput limit.
- A cautionary tale for the ORM's convenience: `x += y` on a mapped column is a
  read-modify-write, not an atomic increment. The reconciler existing is what turned a
  silent money bug into an immediate, localised alert.
