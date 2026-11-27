# =============================================================================
# services/marketdata/views.py  ·  SERVICE 6 of 7: Market Data (shared schema)
# WHAT: The single definition of the Redis key layout (book:{symbol},
#       trades:{symbol}, candles:{symbol}:1m, md:last:{symbol}) + the pure
#       candle-folding logic + async readers for the REST snapshots. Both the
#       writer (consumer.py) and the reader (app.py) import from here so the key
#       names can't drift between them.
# BULLET: #2 (market-data projections in Redis).
# =============================================================================
"""Redis market-data key schema, the pure candle fold, and async snapshot reads.

Per symbol the market-data service keeps three views in Redis, all derived from
``orders.events`` / ``trades`` so they can be rebuilt at any time:

* ``book:{symbol}`` — a hash with ``bids`` / ``asks`` JSON (top-N depth);
* ``trades:{symbol}`` — a capped list of the most recent trades;
* ``candles:{symbol}:1m`` — a sorted set of 1-minute OHLCV buckets (score = bucket
  start, epoch seconds).

``md:last:{symbol}`` holds the last trade price (the API reads it to price market
buys). Every change is published to ``md:{symbol}`` (public) or ``md:acct:{id}``
(private) so WebSocket servers can fan it out. The sync writer that fills these
lives in :mod:`services.marketdata.consumer`; the async readers below back the
REST snapshot endpoints.
"""

from __future__ import annotations

import json
from typing import Any, cast

from redis.asyncio import Redis

from shared.config import settings

BUCKET_NS = 60_000_000_000  # one minute in nanoseconds


def book_key(symbol: str) -> str:
    return f"book:{symbol}"


def trades_key(symbol: str) -> str:
    return f"trades:{symbol}"


def candles_key(symbol: str) -> str:
    return f"candles:{symbol}:1m"


def last_key(symbol: str) -> str:
    return f"md:last:{symbol}"


def channel(symbol: str) -> str:
    return f"md:{symbol}"


def acct_channel(account_id: str) -> str:
    return f"md:acct:{account_id}"


def bucket_of(ts_ns: int) -> int:
    """The epoch-second start of the 1-minute candle bucket for ``ts_ns``."""
    return (ts_ns // BUCKET_NS) * 60


def fold_candle(
    existing: dict[str, Any] | None, bucket: int, price: int, qty: int,
) -> dict[str, Any]:
    """Fold one trade into its OHLCV bucket (pure)."""
    if existing is None:
        return {"t": bucket, "o": price, "h": price, "l": price, "c": price, "v": qty}
    return {
        "t": bucket, "o": existing["o"],
        "h": max(existing["h"], price), "l": min(existing["l"], price),
        "c": price, "v": existing["v"] + qty,
    }


# --- async reads used by the REST snapshot endpoints ---------------------

async def read_book(redis: Redis, symbol: str) -> dict[str, list[list[int]]]:
    raw = await redis.hgetall(book_key(symbol))
    return {
        "bids": json.loads(raw["bids"]) if raw.get("bids") else [],
        "asks": json.loads(raw["asks"]) if raw.get("asks") else [],
    }


async def read_trades(redis: Redis, symbol: str) -> list[dict[str, Any]]:
    raw = cast(list[str], await redis.lrange(trades_key(symbol), 0, settings.trades_cap - 1))
    return [json.loads(t) for t in raw]


async def read_candles(redis: Redis, symbol: str) -> list[dict[str, Any]]:
    raw = cast(list[str], await redis.zrange(candles_key(symbol), 0, -1))
    return [json.loads(c) for c in raw]


async def read_last(redis: Redis, symbol: str) -> int | None:
    value = await redis.get(last_key(symbol))
    return int(value) if value is not None else None
