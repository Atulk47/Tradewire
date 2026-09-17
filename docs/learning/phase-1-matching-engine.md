# Phase 1 — Matching engine core

## What was built

The pure heart of the exchange: a deterministic, single-symbol matching engine
with no I/O. Five modules under `core/` — `money`, `orders`, `events`,
`orderbook`, `matching` — implement price-time priority, partial fills, IOC and
market orders (with a buy-side price collar), cancels, and self-trade
prevention. `MatchingEngine.apply(command)` takes one command and returns a list
of events with gap-free per-symbol `sequence` numbers. It is covered by 48 unit
tests, Hypothesis property tests for invariants I6 and I8 plus determinism, and
an in-process throughput benchmark.

```mermaid
flowchart LR
  CMD[SubmitCommand / CancelCommand] --> ENG[MatchingEngine.apply]
  ENG --> BOOK[OrderBook<br/>bids high->low, asks low->high]
  ENG --> EVENTS[list of Event<br/>Accepted, Trade, Filled, Cancelled...]
  BOOK -. resting orders .- ENG
```

## Concepts from first principles

- **A limit order book.** Buyers post *bids* (I'll pay up to X); sellers post
  *asks* (I want at least Y). The book keeps bids sorted highest-first and asks
  lowest-first. A new order "crosses the spread" when a buyer's price ≥ some
  ask (or a seller's price ≤ some bid); then a trade happens.

- **Price-time priority.** Among orders that could trade, the best price wins;
  ties at the same price are broken by *time* — whoever rested first trades
  first. So each price level is a FIFO queue. The engine matches the incoming
  (*aggressor*) order against the best opposite order repeatedly while the prices
  cross. **The trade price is the resting order's price**, because the resting
  order was there first and set the terms; the aggressor crossed to meet it.

- **Determinism.** Given the same starting state and the same command, the engine
  must always produce the same events — including the same ids and sequence
  numbers. That is what lets us *replay* the whole exchange from its event log
  (Phase 6) and get an identical result. Determinism forbids two things in the
  matching path: wall-clock time and randomness. So timestamps on output events
  are **inherited from the command** (the moment the trader submitted), and ids
  are derived from `(symbol, sequence)`, never generated randomly.

- **Self-trade prevention.** If your buy order would match your own resting sell,
  you would trade with yourself — pointless, and in real markets often
  prohibited (wash trading). The engine cancels the older resting order and keeps
  going (cancel-oldest).

- **The market-buy collar.** A *market* order says "fill me at whatever price."
  Left unchecked, a market buy into a thin book could pay absurd prices. The
  collar caps it at `reference + 5%` (the last trade price, floored to a tick).
  Because the buyer's cash hold equals `qty × collar`, respecting the collar and
  the quantity automatically respects the hold — the engine never needs the cash
  figure itself.

## Code walkthrough (read in this order)

1. **[core/money.py](../../core/money.py)** — the units. Everything is integer
   paise and integer shares; `is_aligned_to_tick`, `notional` and `collar_price`
   are the only arithmetic helpers. Start here to internalize "no floats."
2. **[core/orders.py](../../core/orders.py)** — the enums (`Side`, `OrderType`,
   `TimeInForce`, `OrderStatus`) and the two commands the engine consumes,
   `SubmitCommand` and `CancelCommand`, each with a small header (`command_id`,
   `trace_id`, `ts_ns`) that output events inherit.
3. **[core/events.py](../../core/events.py)** — the `Event` envelope and its
   payloads, plus `derive_event_id` / `derive_trade_id` (deterministic ids).
4. **[core/orderbook.py](../../core/orderbook.py)** — the book. `SortedDict`
   maps price → level; each level is a doubly-linked FIFO of `RestingOrder`
   nodes, and an `order_id → node` dict makes cancel O(1). Read `best_bid`,
   `best_ask`, `add`, `remove`, `reduce_front`.
5. **[core/matching.py](../../core/matching.py)** — `MatchingEngine._apply_submit`
   is the whole algorithm: the crossing loop, self-trade prevention, then the
   event assembly (accept → trades + maker statuses → aggressor terminal).

## Design decisions and trade-offs

- **Book as linked lists, not `deque.remove`.** A dict `order_id → node` plus
  intrusive prev/next pointers gives O(1) cancel of any order; a `deque` would
  make an arbitrary cancel O(n) within a level. See §6.3 of the spec.
- **Event emission order is fixed and documented** — [ADR 0003](../decisions/0003-event-emission-order.md).
  Both sides of a trade emit a status event so a projector can be built purely
  from the stream.
- **A `SELF_TRADE` cancel reason** was added because the spec's three reasons do
  not cover self-trade prevention — [ADR 0002](../decisions/0002-self-trade-prevention-reason.md).
- **Cheap deterministic ids and mutable event objects** — [ADR 0004](../decisions/0004-deterministic-cheap-event-ids.md).
  Profiling showed `uuid5` (SHA-1) and `frozen=True` construction dominated the
  hot path; replacing them roughly doubled throughput while keeping replay
  byte-identical.

## Try it yourself

```bash
make test                                  # 50 tests (unit + property) pass
uv run pytest tests/property -q            # Hypothesis: I6, I8, determinism
uv run python -m bench.engine_throughput --n 200000   # quick throughput run
```

A tiny scripted match in a REPL:

```python
from core.matching import MatchingEngine
from core.orders import SubmitCommand, Side, OrderType, TimeInForce

e = MatchingEngine("INFY", tick_size=5)
h = dict(trace_id="t", ts_ns=1)
e.apply(SubmitCommand(command_id="c1", order_id="M", account_id="mia", side=Side.SELL,
                      order_type=OrderType.LIMIT, tif=TimeInForce.GTC, qty=10, price=10000, **h))
for ev in e.apply(SubmitCommand(command_id="c2", order_id="T", account_id="bob", side=Side.BUY,
                  order_type=OrderType.LIMIT, tif=TimeInForce.GTC, qty=10, price=10000, **h)):
    print(ev.sequence, ev.type.value, ev.payload)
```

**Deliberate failure to observe:** submit a *market buy* before any trade has set
a reference price and watch it be rejected:

```python
f = MatchingEngine("INFY", tick_size=5)
out = f.apply(SubmitCommand(command_id="c", order_id="X", account_id="a", side=Side.BUY,
              order_type=OrderType.MARKET, tif=TimeInForce.IOC, qty=5, price=None, **h))
print(out[0].type.value, out[0].payload.reason.value)   # OrderRejected NO_REFERENCE_PRICE
```

**Benchmark observed on the dev machine** (single symbol, 1,000,000 aggressive
two-sided orders; see `bench/results/engine_core_throughput.csv`):

```
throughput       : ~13,000 orders/sec
apply latency p50: ~25 us
apply latency p99: ~330 us
final book size  : 13 resting orders
```

## Interview questions

1. **Why is the matching engine single-threaded per symbol?** *Determinism.
   Matching one symbol on one thread means events for that symbol have one, total
   order — no locks, no interleaving to reason about — so the same commands
   always yield the same trades. We scale not by threading a symbol but by
   partitioning symbols across engine instances (Phase 4).*

2. **What makes the engine deterministic, and what would break it?** *It reads
   only its own state and the command, with no wall-clock and no randomness.
   Timestamps and ids on outputs come from the command and from `(symbol,
   sequence)`. Introducing `datetime.now()`, a random UUID, dict iteration order,
   or floating-point rounding would break byte-identical replay.*

3. **Why is the trade price the resting order's price?** *The resting order was
   there first and advertised its price; the aggressor chose to cross the spread
   to meet it. Using the resting price gives price-time priority its meaning and
   means the aggressor never pays worse than it asked (a buyer's limit ≥ the ask
   it hits).*

4. **How does cancel stay O(1)?** *Each price level is a doubly-linked list and a
   dict maps `order_id → node`. Cancelling unlinks the node from its neighbours
   and deletes the dict entry — no scan. `SortedDict` still gives O(log n) access
   to the best price.*

5. **What does the market-buy collar protect against, and how does it relate to
   the cash hold?** *It caps how high a market buy will pay (`reference + 5%`),
   preventing a runaway fill in a thin book. Because the buyer's hold is exactly
   `qty × collar`, enforcing quantity and collar automatically keeps spending
   within the hold, so the engine needs only prices and quantities, not cash.*

6. **How is self-trade prevention handled and why?** *If the best opposite order
   belongs to the aggressor's own account, the engine cancels that resting order
   (cancel-oldest) and continues matching. It prevents wash trades — trading with
   yourself — which are economically pointless and often disallowed.*

7. **IOC vs GTC vs market — what happens to an unfilled remainder?** *A GTC limit
   remainder rests on the book. An IOC remainder is cancelled immediately
   (`IOC_REMAINDER`). A market order never rests; any unfilled remainder is
   cancelled (`MARKET_NO_LIQUIDITY`).*

8. **How do you know the engine is correct?** *Every rule has a unit test, and
   Hypothesis throws thousands of random command scripts at it while asserting
   invariants after every step: an order never fills more than its quantity (I6),
   the book is never crossed (I8), sequences are gap-free (I10), and replaying
   the same script into a fresh engine yields an identical event stream
   (determinism).*
