# 11. Order-status projector: offset-after-commit, idempotent absolute writes

Date: 2026-09-18

## Status

Accepted

## Context

The API's read endpoints show an order's `status` and `filled_qty`, but the
authoritative record of what happened to an order lives in the `orders.events`
stream produced by the engine. A projector must fold that stream back into the
`orders` table (spec §6.3) so reads reflect matching — and it must stay correct
even though its consumer can be redelivered messages after a crash.

## Decision

A consumer of `orders.events` updates the `orders` projection, ordered by the fact
that all events for one symbol share a partition and so arrive in sequence:

1. **Map event → status** (`OrderAccepted→OPEN`, `OrderPartiallyFilled→
   PARTIALLY_FILLED`, `OrderFilled→FILLED`, `OrderCancelled→CANCELLED`,
   `OrderRejected→REJECTED`) and set `filled_qty` from the payload.
2. **Absolute, not incremental.** Every write sets `filled_qty` to the event's
   value rather than adding to it, so replaying the same event is a no-op.
3. **Commit the offset only after the database commit** (`enable.auto.commit`
   off, synchronous `commit(message=…)`). If the projector crashes after writing
   but before committing the offset, the event is redelivered and re-applied
   harmlessly.

This is at-least-once delivery made safe by idempotent, absolute writes — no
separate processed-events table is needed for the projection.

## Consequences

- The read model can never get "ahead" of a durably-committed offset, and
  redelivery can never double-count a fill.
- An event for an unknown `order_id` (e.g. a maker the projector doesn't track) is
  ignored rather than erroring.
- Settlement (Phase 5) has a stricter need — money must move exactly once — so it
  will add an explicit `processed_events` table (I7) rather than rely on absolute
  writes; the projection's weaker guarantee is enough here.
