# Phase 5 — Settlement

## What was built

The service that turns matched trades into money and shares actually changing
hands. It consumes the `trades` topic and, for each `TradeExecuted`, posts a
double-entry journal to the ledger, releases the buyer's excess hold, and draws
both holds down — all in one database transaction, exactly once. It also releases
an order's remaining hold when the order is cancelled or rejected, and quarantines
poison messages in a dead-letter queue.

```mermaid
flowchart LR
  K[(trades)] --> S[Settlement]
  E[(orders.events:\ncancel / reject)] --> S
  S -->|one DB txn| PG[(Postgres: journal, balances, holds, processed_events)]
  S -->|TradeSettled via outbox| K2[(settlement.events)]
  S -->|after 5 failed retries| DLQ[(trades.dlq)]
```

## Concepts from first principles

- **Why settlement is separate from matching.** The engine decides *what* trades
  happen (fast, in memory, deterministic); settlement decides *where the money
  goes* (durable, in the ledger). Splitting them keeps the hot matching path free
  of database work and lets settlement be restarted and scaled on its own.

- **Held cash vs. trade cash.** A buyer holds cash at their *limit* price, but the
  trade may print lower (at the resting seller's price). Settlement pays the seller
  the trade value, and returns the difference — the *excess hold* — to the buyer.
  If Bob holds ₹1050/share but buys at ₹1000, he gets ₹50/share back the instant
  it settles.

- **Exactly-once, because it's money.** The `trades` topic is at-least-once, so a
  trade can be delivered twice. Settling twice would mint money. Two guards stop
  that: a `processed_events` row per `event_id`, and a UNIQUE `trade_id` on the
  journal. Combined with committing the Kafka offset only *after* the database
  commit, a trade settles exactly once no matter how many times it is delivered.

- **Double-entry keeps the books honest.** Every settlement journal's postings sum
  to zero per asset (I1), enforced by a database trigger. Cash leaves the buyer's
  HELD and lands in the seller's AVAILABLE (plus the buyer's excess); shares leave
  the seller's HELD and land in the buyer's AVAILABLE. Nothing is created or lost.

- **Dead-letter queues.** A single un-processable message must not block the
  stream forever, nor be silently dropped. After a few backed-off retries it is
  moved to a DLQ — a holding pen to inspect and replay later.

## Code walkthrough (read in this order)

1. **[core/ledger.py](../../core/ledger.py)** — `settle_trade` (from Phase 2): the
   pure postings for one fill, including the excess-release leg.
2. **[services/settlement/settlement.py](../../services/settlement/settlement.py)**
   — `settle_trade_event` (idempotency → journal → hold draw-down → outbox),
   `release_hold_event`, `_buyer_held_price`, and the `SettlementRunner` loop with
   retries, DLQ, and offset-after-commit.
3. **[services/settlement/__main__.py](../../services/settlement/__main__.py)** —
   wiring: consumer over `trades` + `orders.events`, a producer for the DLQ.
4. **[shared/wire.py](../../shared/wire.py)** — the `trade_settled` envelope written
   to the outbox for `settlement.events`.

## Design decisions and trade-offs

- **Exactly-once settlement (processed_events + UNIQUE trade_id)** — [ADR 0012](../decisions/0012-exactly-once-settlement.md).
- **Poison messages to a DLQ with exponential backoff** — [ADR 0013](../decisions/0013-settlement-dlq-backoff.md).
- **Recovering the buyer's held price and releasing excess** — [ADR 0014](../decisions/0014-buyer-held-price-and-excess-release.md).
- **TradeSettled via the outbox, not direct to Kafka.** Settlement writes the
  event in the same transaction as the ledger postings, so the balance-push event
  and the money move can't diverge — the same producer-side outbox pattern the API
  uses.

## Try it yourself

The acceptance is exercised end-to-end (API → relay → engine → settlement) on real
Kafka/Postgres/Redis (Docker must be running):

```bash
uv run pytest tests/integration/test_settlement.py -v
```

Observed on 2026-09-18 (real infra):

```text
tests/integration/test_settlement.py::test_two_traders_cross_and_settle_to_the_paisa PASSED
tests/integration/test_settlement.py::test_duplicate_trade_message_settles_nothing_twice PASSED
2 passed in 70.00s
```

The first test rests a sell at ₹100.00 and crosses it with a buy at ₹105.00; after
settlement the seller's cash is up exactly ₹1,000.00, the buyer's ₹50.00 excess is
back in AVAILABLE, and both holds are zero. The second re-publishes the identical
trade and asserts nothing changes — one journal row, one `processed_events` row.

To run the service by hand against the stack: `make up`, `make topics`, then in
separate terminals `uv run python -m services.outbox_relay`,
`… services.engine`, `… services.projector`, `… services.settlement`; place two
crossing orders via the API and watch balances update.

## Interview questions

1. **How do you guarantee a trade is settled exactly once?** *Two guards inside
   the settlement transaction — a `processed_events` row per `event_id` and a
   UNIQUE `trade_id` on the journal — plus committing the Kafka offset only after
   the DB commit. A redelivered trade is recognised and skipped; the constraint is
   a database-level backstop.*

2. **A buyer bid above the trade price. Where does the difference go?** *Back to the
   buyer. Settlement draws the buyer's full held cash (limit price × qty) out of
   HELD, pays the seller the trade value, and returns the excess to the buyer's
   AVAILABLE — all in one balanced journal entry.*

3. **Why commit the Kafka offset after the database, not before?** *So a crash can
   only ever cause a redelivery, never a lost settlement. If the offset committed
   first and the process died, the trade would be skipped forever. After-commit
   plus idempotency gives at-least-once delivery with exactly-once effect.*

4. **What stops one bad message from wedging settlement?** *Bounded retries with
   exponential backoff (five attempts), then the message goes to a dead-letter
   queue and the offset advances. It's quarantined for inspection, never silently
   dropped and never blocking.*

5. **How is "no money created or lost" actually enforced?** *Every journal entry's
   postings sum to zero per asset, checked by a deferred database trigger (I1), and
   no AVAILABLE/HELD balance may go negative (I3, a CHECK). Settlement can't write
   an entry that violates either.*

6. **Where does the buyer's held price come from for a market order?** *Its
   `orders.price` is NULL, so settlement recovers the per-share rate from the hold:
   `amount_remaining ÷ remaining_qty`, which is invariant as the hold is drawn
   down. Limit orders use their stored price directly.*

7. **Why release holds on cancel and reject too?** *A hold reserves funds for a
   working order. If the order is cancelled or rejected, the reserved cash or
   shares must go back to AVAILABLE, or the trader's money is stuck. Settlement
   consumes those events from `orders.events` and releases whatever remains.*
