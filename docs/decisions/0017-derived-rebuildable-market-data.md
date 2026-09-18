# 17. Market-data views are derived and rebuilt from the log

Date: 2026-09-18

## Status

Accepted

## Context

The UI reads a book ladder, a trade tape and candles from Redis. Redis is a cache,
not a source of truth — it can be flushed, evicted, or start cold. The spec
requires that "flush Redis, then rebuild" just works, and that a fresh
market-data instance serves correct views quickly.

## Decision

Every market-data view in Redis is a **projection of the Kafka log**, owned by the
market-data consumer. On startup the consumer:

1. **Clears** its keys for every known symbol (`book:*`, `trades:*`,
   `candles:*:1m`, `md:last:*`), so a rebuild never double-counts.
2. **Seeks each partition to the beginning** and replays `orders.events` and
   `trades`, rebuilding the in-memory book projections and re-writing the Redis
   views, then continues live.

Because the views are derived, the consumer never needs Kafka's committed offsets
for correctness — reprocessing from zero is always safe after the clear.

## Consequences

- "Flush Redis, restart, and it comes back" is automatic and tested; no separate
  backup or snapshot of the cache is needed.
- Rebuild cost grows with the log; fine at demo scale, and boundable later by
  compacting the trade/candle history or checkpointing the projection.
- The last-trade price (`md:last:{symbol}`), which the API reads to price market
  buys, is part of the same rebuild — so market orders keep working after a flush.
- Two market-data instances can each rebuild independently and serve the same
  views, since nothing about them is instance-specific.
