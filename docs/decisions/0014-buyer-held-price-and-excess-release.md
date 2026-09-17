# 14. Recovering the buyer's held price and releasing excess

Date: 2026-09-18

## Status

Accepted

## Context

A buy order holds cash at its *limit* price, but a trade prints at the *maker's*
price, which can be lower. Settlement must draw the right amount from the buyer's
HELD cash, pay the seller the trade value, and return the difference (the "excess"
hold) to the buyer — to the paisa. To do that it needs the buyer's per-share held
price. A limit order stores it (`orders.price`); a market order does not (its
`price` is NULL — it held the collar price, which isn't persisted).

## Decision

Settlement computes the buyer's per-share held price as:

- **Limit buy:** `order.price` directly — exact.
- **Market buy:** derive it from the hold, `amount_remaining // remaining_qty`.
  Because the hold is drawn down proportionally, this per-share rate is invariant
  as fills accrue, so it recovers the original collar price.

For each fill it then draws `held_price * qty` from the buyer's HELD cash, pays the
seller `trade_price * qty`, and returns the `(held_price - trade_price) * qty`
excess to the buyer's AVAILABLE — the postings the pure `core.ledger.settle_trade`
builds and validates as balanced (I1).

## Consequences

- Limit trades (the acceptance case and the common path) settle exactly, with the
  buyer's over-bid returned the moment the trade settles.
- No schema change: the buyer's held price is recovered from data already written
  by Phase 3, rather than adding a column and touching the API.
- **Known limitation:** the market-buy derivation reads `orders.filled_qty`, which
  the projector (Phase 4) maintains, so a settlement that races ahead of the
  projector on a *multi-level* market fill could compute a slightly off per-share
  rate. Money is still conserved (every entry is balanced and the final hold
  release returns the remainder), and market orders are IOC-like (they resolve in
  one matching pass), so the window is narrow. Persisting the held price on the
  hold would remove it entirely — a candidate follow-up.
