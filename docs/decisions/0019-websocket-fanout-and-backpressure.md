# 19. WebSocket fan-out over Redis pub/sub with bounded backpressure

Date: 2026-09-18

## Status

Accepted

## Context

Browsers need live book/trade/candle updates and per-account balance nudges. Many
clients may connect, potentially to several server instances, and some clients are
slow. We need push updates that scale horizontally and cannot let one slow client
harm the server.

## Decision

The market-data consumer publishes each change to a Redis pub/sub channel —
`md:{symbol}` for public views, `md:acct:{id}` for a private balance nudge. The
WebSocket server is stateless relay:

- Each connection owns a Redis `pubsub`; the client subscribes per symbol, and
  after sending an API key, to its own `md:acct:{id}`.
- A background task pumps pub/sub messages into a **bounded per-connection queue**
  (1,000). A sender task drains the queue to the socket.
- If the queue overflows (a slow consumer), the connection is closed with WebSocket
  code **1013 (Try Again Later)** rather than letting the buffer grow unbounded.

Because the fan-out is Redis pub/sub, any number of WebSocket instances can each
subscribe and serve their own clients.

## Consequences

- Horizontal scale for free: add WebSocket instances; they all see every update.
- A slow or stuck client is dropped, not tolerated — the server's memory is
  bounded by `queue_size × connections`.
- Pub/sub is at-most-once and best-effort, which is why each message carries the
  event `seq`: a client that detects a gap refetches the REST snapshot, so a
  dropped message self-heals.
- The pump only reads pub/sub once a subscription exists (reading earlier errors),
  a subtlety worth the guard.
