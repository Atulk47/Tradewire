# 7. Idempotent, transactional order intake

Date: 2026-09-17

## Status

Accepted

## Context

Placing an order must be safe to retry (networks drop responses) and must never
let a database commit and its Kafka event diverge (spec §6.1, §4). Three things
have to happen together for one submit: reserve funds, record the order, and
enqueue the `OrderSubmitted` command.

## Decision

`place_order` does all of it in **one database transaction**:

1. **Idempotency.** A required `Idempotency-Key` header maps to a row in
   `idempotency_keys` keyed by `(account_id, key)`. On arrival we look the row up
   (`FOR UPDATE`). Same key + same request hash returns the **stored response**
   (a replay, 202 with `Idempotent-Replayed: true`); same key + a different body
   is a **422**. A new key inserts the row, and the response is written back into
   it before commit.
2. **Fund reservation.** A ledger `reserve` journal moves AVAILABLE → HELD, and a
   `holds` row records it. The `balances` CHECK (I3) rejects an over-reservation,
   which surfaces as **422 Insufficient funds** — nothing is published.
3. **Order + outbox.** The `orders` row (PENDING) and an `outbox` row carrying the
   `OrderSubmitted` command are written in the same transaction (the relay ships
   the outbox to Kafka in Phase 4).

All errors are RFC 7807 problem-details (`application/problem+json`).

## Consequences

- A retried POST never places a second order; a crash after commit still has the
  event durably in the outbox.
- The order row must be inserted before the hold (the `holds.order_id` FK), so the
  code creates the order, then reserves.
- **Known limitation:** the idempotency insert and `get_or_create_ledger_account`
  are not yet race-safe against *concurrent first requests with the same key* (two
  inserts can collide). Sequential retries — the real idempotency case — are safe.
  Hardening with `INSERT … ON CONFLICT` is a follow-up.
