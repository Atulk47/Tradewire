# Phase 7 — Market data and web UI

## What was built

The parts a person actually sees: a live market-data feed and a browser trading
UI. A market-data service turns the event streams into cache views and pushes
them to browsers; a React page lets you place orders and watch the book, tape,
candles and balances move in real time.

- **Market-data consumer** — folds `orders.events` into a per-symbol book
  projection and `trades` into a tape, 1-minute OHLCV candles and last price, all
  in Redis, publishing every change to pub/sub.
- **WebSocket + REST app** — REST snapshots for the initial load, and `/ws` for
  live updates (public per-symbol channels + a private balance channel), with a
  bounded queue that drops slow clients.
- **React UI** — symbol picker, account selector, order-book ladder, trade tape,
  candle chart, order-entry form, open orders with cancel, and balances.

```mermaid
flowchart LR
  K[(orders.events / trades)] --> MD[Market-data consumer]
  MD -->|book/trades/candles| R[(Redis)]
  MD -->|publish| PS[(Redis pub/sub)]
  R -->|REST snapshot| UI[React UI]
  PS --> WS[/ws server/] -->|live| UI
  UI -->|place / cancel| API[Order API]
```

## Concepts from first principles

- **CQRS: reads are their own model.** The write side (orders, ledger) is
  normalized and transactional; the read side (book depth, tape, candles) is
  shaped for fast display and kept in Redis. They're connected only by the event
  log, so the read model can be rebuilt or reshaped without touching the write
  side.

- **A projection is a fold over events.** The book view is `events → book`, the
  candle view is `trades → OHLCV buckets`. Because it's a pure fold of the log, the
  cache is disposable: flush it and re-fold from the start.

- **Snapshot + stream.** A client can't get "everything since forever" over a
  socket. So it loads a REST snapshot (the current state) and then a live stream of
  deltas — the standard pattern for real-time UIs. If it misses a delta (each
  carries a sequence), it refetches the snapshot.

- **Pub/sub decouples producers from clients.** The consumer publishes once to
  Redis; any number of WebSocket servers subscribe and fan out to their own
  clients. No server needs to know about the others.

- **Backpressure.** A slow browser can't be allowed to buffer without limit, so
  each connection has a bounded queue; overflow closes the socket (1013) instead of
  growing memory. The client reconnects and resnapshots.

## Code walkthrough (read in this order)

1. **[services/marketdata/views.py](../../services/marketdata/views.py)** — the
   Redis key schema, the pure candle fold, and the async snapshot reads.
2. **[services/marketdata/consumer.py](../../services/marketdata/consumer.py)** —
   the book projection from `orders.events`, the tape/candle/last writes from
   `trades`, and the rebuild-from-zero startup.
3. **[services/marketdata/app.py](../../services/marketdata/app.py)** — REST
   snapshots and the `/ws` relay (subscribe, private auth, bounded queue, 1013).
4. **[web/src/App.tsx](../../web/src/App.tsx)** — snapshot load, the WebSocket
   wiring and gap detection.
5. **[web/src/components.tsx](../../web/src/components.tsx)** — the ladder, tape,
   SVG candles, order form and balances.

## Design decisions and trade-offs

- **Derived, rebuildable views** — [ADR 0017](../decisions/0017-derived-rebuildable-market-data.md).
- **Book depth projected from events + a DB price lookup** — [ADR 0018](../decisions/0018-book-projection-from-events.md).
- **WebSocket fan-out over pub/sub with bounded backpressure** — [ADR 0019](../decisions/0019-websocket-fanout-and-backpressure.md).
- **Prices shown in ₹, entered in paise.** The UI displays rupees but the order
  form takes integer paise (tick 5) to match the API exactly and avoid float bugs.

## Try it yourself

The market-data projection and the live socket are covered on real infra:

```bash
uv run pytest tests/integration/test_marketdata.py tests/integration/test_ws.py -v
```

Observed on 2026-09-18: the consumer builds `book`/`trades`/`candles`/`last` from a
crossing scenario, rebuilds them identically after `FLUSHDB`, and a message
published to `md:INFY` arrives over a subscribed `/ws` client.

To run the UI against the stack: start Postgres/Redis/Kafka, seed, create topics,
then run the API, engine, relay, projector, settlement and market-data services,
and `cd web && npm install && npm run dev`. Open two tabs as different demo traders
(alice/bob) and trade against each other — the book, tape and balances update live.

## Interview questions

1. **Why keep market-data views in Redis instead of querying Postgres?** *Reads for
   a live UI need to be fast and shaped for display. Redis holds the projection —
   top-of-book, the tape, candles — updated per event, so the UI reads O(1)
   structures instead of aggregating the orders table on every poll.*

2. **Redis gets flushed. What happens?** *Nothing permanent. The views are a fold
   of the Kafka log, so the consumer clears its keys and replays from offset 0 to
   rebuild them, then continues live. It's tested: flush, restart, views return.*

3. **How does a browser stay in sync without missing updates?** *It loads a REST
   snapshot for the current state, then subscribes over WebSocket for deltas. Each
   message carries the event sequence; on a gap the client refetches the snapshot,
   so a dropped pub/sub message self-heals.*

4. **How does this scale to many clients and many servers?** *The consumer
   publishes once to Redis pub/sub; every WebSocket server subscribes and fans out
   to its own clients. Servers are stateless relays, so you add instances to add
   capacity.*

5. **How do you build book depth if `OrderAccepted` has no price?** *Market data
   keeps a resting-order projection (the `OrderBook` structure). On `OrderAccepted`
   it looks the order's price and side up once in the orders table and adds it;
   fills and cancels update or remove it. Depth is read off that projection.*

6. **What stops one slow client from hurting the server?** *A bounded per-connection
   queue. If it overflows, the connection is closed with code 1013 rather than
   buffering without limit; the client reconnects and resnapshots.*

7. **Where does the market-buy reference price come from now?** *Market data writes
   `md:last:{symbol}` on every trade, and the API reads it to compute a market
   buy's collar — closing the loop opened in Phase 3, and it survives a Redis flush
   because it's rebuilt with the other views.*
