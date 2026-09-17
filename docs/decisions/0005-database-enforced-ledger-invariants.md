# 5. Enforce ledger invariants in the database

Date: 2026-09-17

## Status

Accepted

## Context

The ledger is the source of truth for money and shares, so its invariants must
hold no matter what the application does. Spec §7 assigns two of them to the
database: **I1** (postings in a journal entry sum to zero per asset) to a
"deferred trigger", and **I3** (no AVAILABLE/HELD balance is ever negative) to a
"DB CHECK". Enforcing them in Postgres — not only in Python — means a bug in any
service can never silently create or destroy value; the transaction simply
aborts.

## Decision

- **I1** is a PL/pgSQL function `assert_journal_balanced()` fired by a
  `CONSTRAINT TRIGGER ... DEFERRABLE INITIALLY DEFERRED` on `postings`. Because
  it is deferred, it runs once at COMMIT — after all of an entry's postings are
  inserted — and groups postings by asset (joined through `ledger_accounts`),
  raising if any asset's sum is non-zero.
- **I3** is a CHECK on `balances`: `kind = 'EXCHANGE' OR amount >= 0`. To let a
  table-level CHECK see the account kind, `balances` carries a denormalized
  `kind` column (copied from `ledger_accounts` when the balance row is created).
  The **EXCHANGE** funding account is exempt: it is the counterparty for
  deposits and is expected to be negative (its balance is minus the total ever
  deposited), which is what keeps the system-wide total per asset at zero.
- `holds.amount_remaining` has its own `CHECK >= 0`.

## Consequences

- "Insufficient funds" is enforced for free: reserving more cash than AVAILABLE
  drives the balance update below zero and the CHECK aborts the transaction. The
  API's up-front check (Phase 3) is an optimization, not the safety net.
- Integration tests point a real Postgres (Testcontainers) at the actual
  migration and prove the database *rejects* an unbalanced journal and a
  negative balance — correctness does not depend on application code.
- The denormalized `kind` on `balances` must stay consistent with
  `ledger_accounts.kind`; it is written once at row creation and never changed,
  so the risk is minimal.
