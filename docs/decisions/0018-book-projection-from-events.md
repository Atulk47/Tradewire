# 18. Book depth projected from orders.events with a DB price lookup

Date: 2026-09-18

## Status

Accepted

## Context

Market data must publish top-of-book depth, but `OrderAccepted` carries only
`(order_id, resting_qty)` — not the order's price or side. So the depth can't be
built from `orders.events` alone, and re-running the matching engine just to get a
book would duplicate the engine.

## Decision

Market data keeps a lightweight **book projection per symbol** — the same
`core.OrderBook` structure, but only tracking resting orders, never matching:

- **`OrderAccepted`** with `resting_qty > 0`: look the order's `(side, price)` up
  once in the `orders` table (written by the API at placement, so always present),
  cache it, and add the resting order.
- **`OrderPartiallyFilled`**: set the order's remaining quantity.
- **`OrderFilled` / `OrderCancelled`**: remove the order.

Top-N depth is then read straight off the projection and written to
`book:{symbol}`. Only limit orders rest, and they always carry a price, so the
lookup is well-defined; market orders never rest and are ignored.

## Consequences

- Exactly one small database read per newly-resting order (cached), and no
  re-implementation of the matching logic.
- The projection reuses the tested `OrderBook`, so depth, price-time ordering and
  removal are already correct.
- Market data depends on Postgres for that lookup; acceptable since the order row
  is committed before the command is even published.
- An alternative — enriching `OrderAccepted` with price/side — was rejected to keep
  the engine's event payloads minimal and the core untouched.
