# 2. A SELF_TRADE cancel reason

Date: 2026-09-17

## Status

Accepted

## Context

Spec §6.3 requires self-trade prevention: if an aggressor would match its own
resting order, the resting order is cancelled (cancel-oldest) and matching
continues. The `OrderCancelled` event carries a `reason`, and the spec lists
three: `USER`, `IOC_REMAINDER`, `MARKET_NO_LIQUIDITY`. None of these describes a
cancel caused by self-trade prevention.

## Decision

Add a fourth reason, `SELF_TRADE`, used only when the engine cancels a resting
order because the incoming order from the same account would have matched it.
The spec's "choose the simplest correct alternative and record it" rule (§2)
applies: inventing an accurate reason is simpler and clearer than overloading
`USER` (which means the trader asked to cancel) or emitting no reason.

## Consequences

- Downstream consumers (settlement, market data) can distinguish a self-trade
  cancel from a user cancel — e.g. settlement releases the resting order's hold
  either way, but analytics can tell them apart.
- This is a minimal, additive extension to the event schema; the three
  spec-listed reasons keep their exact meanings.
