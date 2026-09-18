"""Phase 7: the market-data consumer builds Redis views and rebuilds after a flush.

On real infra (Testcontainers Postgres + Redis + Kafka): place resting and crossing
orders through the pipeline, run the market-data consumer, and check the book depth,
trade tape, last price and candle in Redis. Then flush Redis and run a fresh
consumer — it rebuilds the same views from the Kafka log.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Iterator
from types import SimpleNamespace

import pytest
import redis as redis_sync
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer
from testcontainers.redis import RedisContainer

from core.orders import OrderType, Side, TimeInForce
from scripts import seed
from scripts.create_topics import create_topics
from services.api.orders_service import place_order
from services.api.schemas import PlaceOrderRequest
from services.engine.engine_runner import EngineRunner
from services.marketdata import views
from services.marketdata.consumer import MarketDataConsumer
from services.outbox_relay.relay import publish_batch
from shared.kafka import make_admin, make_consumer, make_producer
from shared.redis import make_redis

pytestmark = pytest.mark.integration

ALICE = "00000000-0000-0000-0000-000000000a11"
BOB = "00000000-0000-0000-0000-000000000b0b"
SYMBOL = "INFY"


@pytest.fixture(scope="module")
def infra() -> Iterator[SimpleNamespace]:
    kafka = KafkaContainer()
    kafka.with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
    kafka.with_env("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
    with PostgresContainer("postgres:16", driver="psycopg") as pg, \
            RedisContainer("redis:7") as rd, kafka:
        sync_url = pg.get_connection_url()
        cfg = Config("alembic.ini")
        cfg.set_main_option("sqlalchemy.url", sync_url)
        command.upgrade(cfg, "head")
        engine = create_engine(sync_url)
        with sessionmaker(engine)() as s:
            seed.seed(s)
        engine.dispose()
        bootstrap = kafka.get_bootstrap_server()
        create_topics(make_admin(bootstrap))
        yield SimpleNamespace(
            sync_url=sync_url,
            async_url=sync_url.replace("+psycopg", "+asyncpg"),
            redis_url=f"redis://{rd.get_container_host_ip()}:{rd.get_exposed_port(6379)}/0",
            bootstrap=bootstrap)


async def _place(cx: SimpleNamespace, account: str, side: Side, qty: int, price: int) -> str:
    engine = create_async_engine(cx.async_url)
    redis = make_redis(cx.redis_url)
    try:
        async with async_sessionmaker(engine, expire_on_commit=False)() as s:
            req = PlaceOrderRequest(symbol=SYMBOL, side=side, type=OrderType.LIMIT,
                                    tif=TimeInForce.GTC, qty=qty, price=price)
            resp, _ = await place_order(s, redis, account, req, uuid.uuid4().hex, "trace")
        return resp.order_id
    finally:
        await redis.aclose()
        await engine.dispose()


def _run_relay_once(cx: SimpleNamespace) -> int:
    engine = create_engine(cx.sync_url)
    producer = make_producer(cx.bootstrap)
    try:
        with sessionmaker(engine)() as s:
            return publish_batch(s, producer)
    finally:
        engine.dispose()


def _drain_engine(cx: SimpleNamespace, expected: int, txn_id: str, timeout: float = 40.0) -> None:
    consumer = make_consumer("engine", cx.bootstrap, read_committed=True)
    runner = EngineRunner(consumer, make_producer(cx.bootstrap, transactional_id=txn_id))
    runner.setup()
    processed, deadline = 0, time.time() + timeout
    while time.time() < deadline and processed < expected:
        processed += runner.process_one()
    runner.close()
    assert processed >= expected


def _drain_marketdata(cx: SimpleNamespace, rd: redis_sync.Redis, quiet: float = 3.0) -> None:
    consumer = make_consumer(f"marketdata-{uuid.uuid4().hex}", cx.bootstrap, read_committed=True)
    factory = sessionmaker(create_engine(cx.sync_url))
    md = MarketDataConsumer(consumer, rd, factory)
    md.setup()
    last_msg = time.time()
    while time.time() - last_msg < quiet:
        if md.process_one() == 1:
            last_msg = time.time()
    md.close()


def test_marketdata_builds_and_rebuilds_views(infra: SimpleNamespace) -> None:
    asyncio.run(_place(infra, ALICE, Side.SELL, 10, 10100))  # resting ask
    asyncio.run(_place(infra, BOB, Side.BUY, 5, 9900))        # resting bid
    asyncio.run(_place(infra, BOB, Side.BUY, 3, 10100))       # crosses the ask -> trade

    assert _run_relay_once(infra) == 3
    _drain_engine(infra, expected=3, txn_id="md-e2e")

    rd = redis_sync.Redis.from_url(infra.redis_url, decode_responses=True)
    _drain_marketdata(infra, rd)

    _assert_views(rd)

    # Flush Redis and rebuild from the log with a fresh consumer.
    rd.flushdb()
    assert rd.hgetall(views.book_key(SYMBOL)) == {}
    _drain_marketdata(infra, rd)
    _assert_views(rd)


def _assert_views(rd: redis_sync.Redis) -> None:
    import json
    book = rd.hgetall(views.book_key(SYMBOL))
    assert json.loads(book["asks"]) == [[10100, 7]]   # alice's 10 less the 3 filled
    assert json.loads(book["bids"]) == [[9900, 5]]    # bob's resting bid
    assert rd.get(views.last_key(SYMBOL)) == "10100"
    trades = rd.lrange(views.trades_key(SYMBOL), 0, -1)
    assert len(trades) == 1 and json.loads(trades[0])["qty"] == 3
    candles = rd.zrange(views.candles_key(SYMBOL), 0, -1)
    assert len(candles) == 1
    candle = json.loads(candles[0])
    assert candle["o"] == candle["c"] == 10100 and candle["v"] == 3
