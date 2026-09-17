# Phase 3 — Order API

## What was built

The front door: a FastAPI service where clients place and cancel orders and read
their orders and balances. A placement is authenticated (API key), rate-limited
(Redis token bucket), validated, made idempotent, and — in a single transaction —
reserves funds, writes the `orders` row and writes an `outbox` row carrying the
`OrderSubmitted` command. Errors are RFC 7807 problem-details. The service is
containerized and runs in the stack; five integration tests cover the acceptance
cases.

```mermaid
sequenceDiagram
  participant C as Client
  participant A as Order API
  participant R as Redis
  participant D as Postgres
  C->>A: POST /v1/orders (Bearer key, Idempotency-Key)
  A->>R: token bucket check (Lua)
  A->>D: txn: idempotency row, hold (AVAILABLE->HELD), order, outbox
  A-->>C: 202 Accepted (order_id, PENDING)
```

## Concepts from first principles

- **Idempotency keys.** A network can drop the response to a POST, so the client
  retries — but the order must not be placed twice. The client sends an
  `Idempotency-Key`; the server records it with a hash of the request. The same
  key with the same body returns the *stored* response; with a *different* body it
  is an error (the key was reused for something else). This makes "place order"
  safe to retry.

- **The transactional outbox (producer side).** We must never end up with a
  committed order but no Kafka event, or vice-versa. So the API does not publish
  to Kafka directly. It writes the order **and** an `outbox` row in one database
  transaction. A separate relay (Phase 4) reads the outbox and publishes to Kafka.
  Because the two writes share a transaction, they commit together or not at all.

- **A token bucket.** Each account has a bucket that fills at 50 tokens/second up
  to 100. A request spends one token; if the bucket is empty, it is refused (429).
  The burst of 100 absorbs short spikes; the 50/s refill bounds the sustained
  rate. Doing the check in a Redis Lua script makes it atomic, so two requests
  can't both spend the last token.

- **Holds and "insufficient funds" for free.** Reserving funds moves cash from
  AVAILABLE to HELD via a ledger journal. If the account can't afford it, the
  `balances` CHECK (from Phase 2) rejects the update and the whole transaction
  rolls back — so the database, not application logic, is the guarantee that you
  can't place an order you can't fund.

- **RFC 7807 problem-details.** Instead of ad-hoc error JSON, every error is a
  `application/problem+json` document with `type`, `title`, `status`, `detail`.
  Clients get one predictable error shape.

## Code walkthrough (read in this order)

1. **[services/api/app.py](../../services/api/app.py)** — the FastAPI app: routes,
   the trace-id + metrics middleware, exception handlers, and `/healthz`/`/metrics`.
2. **[services/api/orders_service.py](../../services/api/orders_service.py)** — the
   heart: `place_order` (idempotency → validation → hold → order → outbox, one
   transaction) and `cancel_order`.
3. **[services/api/rate_limit.py](../../services/api/rate_limit.py)** — the Redis
   token bucket and its Lua script.
4. **[services/api/deps.py](../../services/api/deps.py)** — session, Redis and the
   Bearer-key auth dependency.
5. **[shared/wire.py](../../shared/wire.py)** — the JSON envelope for the
   `OrderSubmitted`/`CancelRequested` commands the outbox carries.

## Design decisions and trade-offs

- **Idempotent, transactional intake** — [ADR 0007](../decisions/0007-idempotent-transactional-order-intake.md).
- **Redis token-bucket rate limit in Lua** — [ADR 0008](../decisions/0008-redis-token-bucket-rate-limit.md).
- **Deferred endpoints.** `/v1/trades` and `/v1/marketdata/*` need data that
  settlement (Phase 5) and market data (Phase 7) produce, so they are added in
  those phases rather than stubbed now.
- **Known limitation:** concurrent *first* requests sharing one idempotency key can
  race on the insert; sequential retries (the real case) are safe. Noted in ADR 0007.

## Try it yourself

```bash
make up            # starts Postgres, Redis, Kafka, Prometheus, Grafana, and the API
make migrate       # apply the schema
make seed          # demo traders (keys: demo-alice / demo-bob / demo-carol)

# place an order
curl -s -X POST http://localhost:8000/v1/orders \
  -H "Authorization: Bearer demo-alice" -H "Idempotency-Key: my-key-1" \
  -H "Content-Type: application/json" \
  -d '{"symbol":"INFY","side":"BUY","type":"LIMIT","tif":"GTC","qty":10,"price":15000}'
# -> {"order_id":"...","status":"PENDING"}

# see the hold (150000 paise held for 10 x 15000)
curl -s http://localhost:8000/v1/accounts/me/balances -H "Authorization: Bearer demo-alice"

# OpenAPI docs
open http://localhost:8000/docs
```

**Deliberate failure to observe:** replay the same request and confirm it does
*not* place a second order.

```bash
curl -s -D - -X POST http://localhost:8000/v1/orders \
  -H "Authorization: Bearer demo-alice" -H "Idempotency-Key: my-key-1" \
  -H "Content-Type: application/json" \
  -d '{"symbol":"INFY","side":"BUY","type":"LIMIT","tif":"GTC","qty":10,"price":15000}' | grep -i "order_id\|Idempotent-Replayed"
# same order_id, and header: Idempotent-Replayed: true
```

## Interview questions

1. **How does a retried API request avoid placing two orders?** *The client sends
   an `Idempotency-Key`. In the same transaction as the order, the API records the
   key with a hash of the request. A retry with the same key and body returns the
   stored response instead of creating a new order; a same-key-different-body
   request is rejected 422.*

2. **What happens if the API crashes after the database commit but before Kafka?**
   *Nothing is lost. The API doesn't publish to Kafka; it writes the order and an
   outbox row in one transaction. If it crashes after that commit, the event is
   still sitting in the outbox and the relay publishes it on recovery. This is the
   transactional outbox pattern.*

3. **Why a Lua script for the rate limiter?** *The check must read the bucket,
   refill it, and consume a token atomically. Doing that in separate round-trips
   would race — two requests could both see the last token. Redis runs a Lua
   script atomically, so the whole read-modify-write is one indivisible step, and
   it works across many API instances that share the Redis.*

4. **How is "insufficient funds" enforced, and why there?** *Reserving funds moves
   AVAILABLE → HELD; if the account can't afford it, the `balances` CHECK rejects
   the update and the transaction rolls back (422). Enforcing it in the database
   means no application bug can let an unfunded order through.*

5. **Why 202 Accepted, not 201 Created?** *Placing an order only records intent and
   enqueues a command; matching happens asynchronously in the engine. 202 says
   "accepted for processing," which is exactly what happened — the order is
   PENDING, not yet matched.*

6. **How does a trace id help operations?** *Each request is tagged with a
   `trace_id`, bound to every structured log line and carried on the command into
   the engine and settlement. One order can be followed across all services by its
   trace id — essential when debugging a distributed flow.*

7. **Where does the market-buy reference price come from, and what if it's
   missing?** *A market buy holds `qty × collar` where the collar is the last trade
   price + 5%. The API reads the last trade from Redis (populated by market data in
   Phase 7). With no reference price yet, a market buy is rejected 422 — which is
   the spec's rule.*
