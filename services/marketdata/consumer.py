# =============================================================================
# services/marketdata/consumer.py  ·  SERVICE 6 of 7: Market Data (writer half)
# WHAT: Reads orders.events + trades + settlement.events and maintains live views
#       in Redis: the order book, the trade tape, 1-minute candles, last price,
#       and per-account balance nudges. Publishes each change on a Redis pub/sub
#       channel so WebSocket servers can push it to browsers.
# FULLY DERIVED: every Redis view is rebuildable from the Kafka log, so on
#       startup it clears Redis and replays from offset 0 — "flush Redis,
#       restart, it comes back" just works.
# BULLET: #2 (real-time order-book/trade updates via Redis → WebSockets).
# =============================================================================
"""Market-data consumer: builds the Redis views from Kafka (spec §6.5).

Consumes ``orders.events`` (to project the order book), ``trades`` (the tape,
candles and last price) and ``settlement.events`` (to nudge each account's
balances). All Redis views are **derived**, so the consumer seeks to the start of
each partition on assignment and rebuilds from scratch — which is exactly what
makes "flush Redis, restart, and it comes back" work. Stale views are cleared
first so a rebuild never double-counts a trade.

Runs single-threaded with a synchronous Redis client; the async WebSocket/REST app
in :mod:`services.marketdata.app` only reads these views and the pub/sub channels.
"""

from __future__ import annotations

import json
import time
import uuid
from typing import Any, cast

import redis as redis_sync
from confluent_kafka import Consumer, TopicPartition
from prometheus_client import Counter
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from core.orderbook import OrderBook, RestingOrder
from core.orders import Side
from services.marketdata import views
from shared.codec import json_loads
from shared.config import settings
from shared.logging import get_logger
from shared.models import Instrument, Order
from shared.wire import TOPIC_EVENTS, TOPIC_SETTLEMENT, TOPIC_TRADES

log = get_logger("marketdata")

md_events_total = Counter("md_events_total", "Market-data events processed", ["kind"])


class MarketDataConsumer:
    def __init__(
        self,
        consumer: Consumer,
        redis: redis_sync.Redis,
        factory: sessionmaker[Session],
        *,
        poll_timeout: float = 1.0,
    ) -> None:
        self._consumer = consumer
        self._redis = redis
        self._factory = factory
        self._poll_timeout = poll_timeout
        self._books: dict[str, OrderBook] = {}
        self._meta: dict[str, tuple[Side, int]] = {}

    def setup(self) -> None:
        self._clear_views()
        self._consumer.subscribe(
            [TOPIC_EVENTS, TOPIC_TRADES, TOPIC_SETTLEMENT], on_assign=self._seek_beginning)

    def _seek_beginning(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        for tp in partitions:
            tp.offset = -2  # OFFSET_BEGINNING — rebuild derived views from the log
        consumer.assign(partitions)

    def _clear_views(self) -> None:
        with self._factory() as session:
            symbols = list(session.execute(select(Instrument.symbol)).scalars().all())
        keys = [k for s in symbols for k in
                (views.book_key(s), views.trades_key(s), views.candles_key(s), views.last_key(s))]
        if keys:
            self._redis.delete(*keys)

    # --- event handling --------------------------------------------------
    def process_one(self) -> int:
        msg = self._consumer.poll(self._poll_timeout)
        if msg is None:
            return 0
        if msg.error() is not None:
            log.warning("marketdata.consume_error", error=str(msg.error()))
            return 0
        value = msg.value()
        if value is None:
            return 0
        env = json_loads(value)
        topic = msg.topic()
        if topic == TOPIC_TRADES and env["event_type"] == "TradeExecuted":
            self._on_trade(env)
        elif topic == TOPIC_EVENTS:
            self._on_order_event(env)
        elif topic == TOPIC_SETTLEMENT and env["event_type"] == "TradeSettled":
            self._on_settled(env, msg.key())
        return 1

    def _on_order_event(self, env: dict[str, Any]) -> None:
        etype = env["event_type"]
        symbol = env["symbol"]
        payload = env["payload"]
        order_id = payload["order_id"]
        book = self._books.setdefault(symbol, OrderBook())
        if etype == "OrderAccepted":
            resting = payload["resting_qty"]
            if resting > 0 and order_id not in book:
                side, price = self._order_meta(order_id)
                book.add(RestingOrder(order_id=order_id, account_id="", side=side,
                                      price=price, qty=resting, remaining=resting))
        elif etype == "OrderPartiallyFilled":
            node = book.get(order_id)
            if node is not None:
                node.remaining = payload["remaining_qty"]
        elif etype in ("OrderFilled", "OrderCancelled"):
            book.remove(order_id)
        else:  # OrderRejected — never rested
            return
        md_events_total.labels("order").inc()
        self._write_depth(symbol, book, env.get("sequence"))

    def _on_trade(self, env: dict[str, Any]) -> None:
        symbol = env["symbol"]
        p = env["payload"]
        seq = env.get("sequence")
        trade = {"trade_id": p["trade_id"], "price": p["price"], "qty": p["qty"],
                 "side": p["aggressor_side"], "ts": env["ts_ns"], "seq": seq}
        self._redis.lpush(views.trades_key(symbol), _dumps(trade))
        self._redis.ltrim(views.trades_key(symbol), 0, settings.trades_cap - 1)
        self._redis.set(views.last_key(symbol), p["price"])
        self._publish(symbol, "trade", seq, trade)
        self._write_candle(symbol, env["ts_ns"], p["price"], p["qty"], seq)
        md_events_total.labels("trade").inc()

    def _on_settled(self, env: dict[str, Any], key: bytes | str | None) -> None:
        if key is None:
            return
        account_id = key.decode() if isinstance(key, bytes) else key
        msg = _dumps({"type": "balance", "symbol": env.get("symbol"),
                      "data": env["payload"]})
        self._redis.publish(views.acct_channel(account_id), msg)
        md_events_total.labels("settled").inc()

    # --- redis writers ---------------------------------------------------
    def _write_depth(self, symbol: str, book: OrderBook, seq: int | None) -> None:
        bids = [[price, qty] for price, qty in book.depth(Side.BUY, settings.depth_levels)]
        asks = [[price, qty] for price, qty in book.depth(Side.SELL, settings.depth_levels)]
        self._redis.hset(views.book_key(symbol),
                         mapping={"bids": _dumps(bids), "asks": _dumps(asks)})
        self._publish(symbol, "book", seq, {"bids": bids, "asks": asks})

    def _write_candle(self, symbol: str, ts_ns: int, price: int, qty: int, seq: int | None) -> None:
        bucket = views.bucket_of(ts_ns)
        key = views.candles_key(symbol)
        existing = cast(list[str], self._redis.zrangebyscore(key, bucket, bucket))
        prev = json.loads(existing[0]) if existing else None
        candle = views.fold_candle(prev, bucket, price, qty)
        if existing:
            self._redis.zremrangebyscore(key, bucket, bucket)
        self._redis.zadd(key, {_dumps(candle): bucket})
        self._redis.zremrangebyrank(key, 0, -(settings.candle_history + 1))
        self._publish(symbol, "candle", seq, candle)

    def _publish(self, symbol: str, kind: str, seq: int | None, data: Any) -> None:
        self._redis.publish(views.channel(symbol),
                            _dumps({"type": kind, "symbol": symbol, "seq": seq, "data": data}))

    def _order_meta(self, order_id: str) -> tuple[Side, int]:
        cached = self._meta.get(order_id)
        if cached is not None:
            return cached
        with self._factory() as session:
            order = session.get(Order, uuid.UUID(order_id))
        assert order is not None and order.price is not None  # resting orders are priced limits
        meta = (Side(order.side), order.price)
        self._meta[order_id] = meta
        return meta

    def run(self) -> None:
        self.setup()
        log.info("marketdata.started")
        while True:
            if self.process_one() == 0:
                time.sleep(0.01)

    def close(self) -> None:
        self._consumer.close()


def _dumps(obj: Any) -> str:
    return json.dumps(obj, separators=(",", ":"))
