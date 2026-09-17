# 3. Event emission order for a submit

Date: 2026-09-17

## Status

Accepted

## Context

`MatchingEngine.apply(SubmitCommand)` can emit several events: an acceptance
ack, one trade per fill, a status update for each resting (maker) order it
touches, and a terminal status for the incoming (aggressor) order. The spec
(§4 lifecycle diagram, §5 event types) names the events but does not fix their
exact order or say whether makers emit their own status events. A consistent,
documented order matters because replay must be byte-identical and consumers
rely on it.

## Decision

For a submit that is not rejected, emit in this order:

1. `OrderAccepted(order_id, resting_qty)` — first; `resting_qty` is how much of
   the aggressor will rest on the book (0 if it fully trades, is IOC, or is a
   market order).
2. For each fill, in match order: `TradeExecuted`, immediately followed by the
   **maker's** status — `OrderFilled` if the maker is now fully consumed, else
   `OrderPartiallyFilled`. Self-trade cancels (`OrderCancelled`, reason
   `SELF_TRADE`) are interleaved at the point they occur.
3. The **aggressor's** terminal status, exactly one of:
   - `OrderFilled` if nothing remains;
   - `OrderPartiallyFilled` if some filled and the remainder rests (GTC limit);
   - `OrderCancelled` (`IOC_REMAINDER` or `MARKET_NO_LIQUIDITY`) if a remainder
     does not rest;
   - nothing beyond the initial `OrderAccepted` if a GTC limit rested without
     trading at all (the acceptance ack already conveys "open and resting").

Every event is stamped with the next per-symbol `sequence`, so emission order
equals sequence order.

## Consequences

- Both sides of every trade get an explicit status event, so a status projector
  can be built purely from the event stream without re-deriving fills.
- The rule is deterministic and total, which keeps replay byte-identical (I9)
  and sequences gap-free (I10).
- A resting order that never trades produces a single `OrderAccepted`; its later
  fills arrive when a future aggressor crosses it.
