"""Phase 4 acceptance: an order placed via the API flows through Kafka to events.

Full pipeline on real infrastructure (Testcontainers Postgres + Redis + Kafka):
place orders through the API's placement code, publish the outbox with the relay,
process commands with the transactional engine, and read the resulting
``orders.events`` and ``trades``. Also proves a duplicate command produces no
duplicate events.
"""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest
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
from services.outbox_relay.relay import publish_batch
from shared.codec import json_loads
from shared.kafka import make_admin, make_consumer, make_producer
from shared.redis import make_redis
from shared.wire import TOPIC_COMMANDS, TOPIC_EVENTS, TOPIC_TRADES, order_submitted

pytestmark = pytest.mark.integration

ALICE = "00000000-0000-0000-0000-000000000a11"
BOB = "00000000-0000-0000-0000-000000000b0b"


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
            bootstrap=bootstrap,
        )


async def _place(cx: SimpleNamespace, account: str, side: Side, qty: int, price: int) -> str:
    engine = create_async_engine(cx.async_url)
    redis = make_redis(cx.redis_url)
    try:
        async with async_sessionmaker(engine, expire_on_commit=False)() as s:
            req = PlaceOrderRequest(symbol="INFY", side=side, type=OrderType.LIMIT,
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
    producer = make_producer(cx.bootstrap, transactional_id=txn_id)
    runner = EngineRunner(consumer, producer)
    runner.setup()
    processed = 0
    deadline = time.time() + timeout
    while time.time() < deadline and processed < expected:
        processed += runner.process_one()
    runner.close()
    assert processed >= expected, f"engine processed {processed}/{expected} commands"


def _read_topic(cx: SimpleNamespace, topic: str, timeout: float = 8.0) -> list[dict[str, Any]]:
    consumer = make_consumer(f"reader-{uuid.uuid4().hex}", cx.bootstrap, read_committed=True)
    consumer.subscribe([topic])
    out: list[dict[str, Any]] = []
    deadline = time.time() + timeout
    while time.time() < deadline:
        msg = consumer.poll(0.5)
        if msg is None or msg.error() is not None or msg.value() is None:
            continue
        out.append(json_loads(msg.value()))
    consumer.close()
    return out


def test_order_flows_through_kafka_to_events_and_trades(infra: SimpleNamespace) -> None:
    # Alice rests a sell; Bob crosses it with a buy.
    sell_id = asyncio.run(_place(infra, ALICE, Side.SELL, 10, 10000))
    buy_id = asyncio.run(_place(infra, BOB, Side.BUY, 10, 10000))

    assert _run_relay_once(infra) == 2  # both commands published
    _drain_engine(infra, expected=2, txn_id="engine-e2e")

    events = _read_topic(infra, TOPIC_EVENTS)
    trades = _read_topic(infra, TOPIC_TRADES)

    accepted = {e["payload"]["order_id"] for e in events if e["event_type"] == "OrderAccepted"}
    filled = {e["payload"]["order_id"] for e in events if e["event_type"] == "OrderFilled"}
    assert {sell_id, buy_id} <= accepted
    assert {sell_id, buy_id} <= filled

    matched = [t for t in trades if t["event_type"] == "TradeExecuted"]
    assert len(matched) == 1
    trade = matched[0]["payload"]
    assert trade["price"] == 10000 and trade["qty"] == 10
    assert trade["buy_order_id"] == buy_id and trade["sell_order_id"] == sell_id


def test_duplicate_command_produces_no_duplicate_events(infra: SimpleNamespace) -> None:
    # Craft one command and publish it to orders.commands TWICE (as a relay
    # re-publish would), then confirm the engine emits its events only once.
    order_id = str(uuid.uuid4())
    envelope = order_submitted(
        order_id=order_id, account_id=ALICE, symbol="INFY", side="SELL",
        order_type="LIMIT", tif="GTC", qty=3, price=12345 // 5 * 5,
        idempotency_key="dup", trace_id="dup", ts_ns=1)
    raw = json.dumps(envelope).encode()

    producer = make_producer(infra.bootstrap)
    producer.produce(TOPIC_COMMANDS, key="INFY", value=raw)
    producer.produce(TOPIC_COMMANDS, key="INFY", value=raw)  # duplicate
    producer.flush()

    _drain_engine(infra, expected=2, txn_id="engine-dup")

    events = _read_topic(infra, TOPIC_EVENTS)
    accepts = [e for e in events
               if e["event_type"] == "OrderAccepted" and e["payload"]["order_id"] == order_id]
    assert len(accepts) == 1  # deduped by command event_id
