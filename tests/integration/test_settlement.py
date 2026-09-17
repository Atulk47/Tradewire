"""Phase 5 acceptance: two traders cross and settle to exact balances.

On real infrastructure (Testcontainers Postgres + Redis + Kafka): place a resting
sell and a crossing buy through the API, publish with the relay, match with the
engine, then run settlement over the resulting ``trades`` and check that every
balance is right to the paisa — including the buyer's excess-hold release. Also
proves a duplicate trade message settles nothing twice (invariant I7).
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session, sessionmaker
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer
from testcontainers.redis import RedisContainer

from core.ledger import INR
from core.orders import OrderType, Side, TimeInForce
from scripts import seed
from scripts.create_topics import create_topics
from services.api.orders_service import place_order
from services.api.schemas import PlaceOrderRequest
from services.engine.engine_runner import EngineRunner
from services.outbox_relay.relay import publish_batch
from services.settlement.settlement import SettlementRunner
from shared.codec import json_dumps, json_loads
from shared.kafka import make_admin, make_consumer, make_producer
from shared.models import Balance, Hold, JournalEntry, LedgerAccount, ProcessedEvent
from shared.redis import make_redis
from shared.wire import TOPIC_TRADES

pytestmark = pytest.mark.integration

ALICE = "00000000-0000-0000-0000-000000000a11"  # seller
BOB = "00000000-0000-0000-0000-000000000b0b"    # buyer
OPENING_CASH = 100_000_000
OPENING_SHARES = 1_000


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
    assert processed >= expected, f"engine processed {processed}/{expected}"


def _read_trade(cx: SimpleNamespace, timeout: float = 8.0) -> dict[str, Any]:
    consumer = make_consumer(f"reader-{uuid.uuid4().hex}", cx.bootstrap, read_committed=True)
    consumer.subscribe([TOPIC_TRADES])
    deadline = time.time() + timeout
    trade: dict[str, Any] | None = None
    while time.time() < deadline:
        msg = consumer.poll(0.5)
        if msg is None or msg.error() is not None or msg.value() is None:
            continue
        env = json_loads(msg.value())
        if env["event_type"] == "TradeExecuted":
            trade = env
            break
    consumer.close()
    assert trade is not None, "no TradeExecuted appeared on the trades topic"
    return trade


def _settle_until_trade(cx: SimpleNamespace, trade_id: str, timeout: float = 25.0) -> None:
    consumer = make_consumer("settlement", cx.bootstrap, read_committed=True)
    producer = make_producer(cx.bootstrap)
    engine = create_engine(cx.sync_url)
    factory = sessionmaker(engine, expire_on_commit=False)
    runner = SettlementRunner(consumer, producer, factory)
    runner.setup()
    deadline = time.time() + timeout
    try:
        while time.time() < deadline and not _journal_exists(factory, trade_id):
            runner.process_one()
    finally:
        runner.close()
        engine.dispose()
    assert _journal_exists(factory, trade_id), f"trade {trade_id} was not settled in time"


def _journal_exists(factory: sessionmaker[Session], trade_id: str) -> bool:
    with factory() as s:
        return s.execute(
            select(JournalEntry.id).where(JournalEntry.trade_id == trade_id)
        ).scalar_one_or_none() is not None


def _balance(s: Session, owner: str, asset: str, kind: str) -> int:
    la = s.execute(
        select(LedgerAccount.id).where(
            LedgerAccount.owner_account_id == uuid.UUID(owner),
            LedgerAccount.asset == asset, LedgerAccount.kind == kind)
    ).scalar_one_or_none()
    if la is None:
        return 0
    bal = s.get(Balance, la)
    return bal.amount if bal is not None else 0


def test_two_traders_cross_and_settle_to_the_paisa(infra: SimpleNamespace) -> None:
    # Alice rests a sell at 10000; Bob crosses with a buy at 10500 (excess = 500/share).
    sell_id = asyncio.run(_place(infra, ALICE, Side.SELL, 10, 10000))
    buy_id = asyncio.run(_place(infra, BOB, Side.BUY, 10, 10500))

    assert _run_relay_once(infra) == 2
    _drain_engine(infra, expected=2, txn_id="settle-e2e")

    trade = _read_trade(infra)
    assert trade["payload"]["price"] == 10000 and trade["payload"]["qty"] == 10
    assert trade["payload"]["buyer"] == BOB and trade["payload"]["seller"] == ALICE

    _settle_until_trade(infra, trade["payload"]["trade_id"])

    engine = create_engine(infra.sync_url)
    try:
        with sessionmaker(engine)() as s:
            # Seller Alice: paid 100000 cash, delivered 10 shares.
            assert _balance(s, ALICE, INR, "AVAILABLE") == OPENING_CASH + 100_000
            assert _balance(s, ALICE, INR, "HELD") == 0
            assert _balance(s, ALICE, "INFY", "AVAILABLE") == OPENING_SHARES - 10
            assert _balance(s, ALICE, "INFY", "HELD") == 0
            # Buyer Bob: paid 100000, got 5000 excess back, received 10 shares.
            assert _balance(s, BOB, INR, "AVAILABLE") == OPENING_CASH - 100_000
            assert _balance(s, BOB, INR, "HELD") == 0
            assert _balance(s, BOB, "INFY", "AVAILABLE") == OPENING_SHARES + 10
            assert _balance(s, BOB, "INFY", "HELD") == 0
            # Holds fully drawn down.
            assert s.get(Hold, uuid.UUID(buy_id)).amount_remaining == 0
            assert s.get(Hold, uuid.UUID(sell_id)).amount_remaining == 0
            # Conservation across the two traders (I2).
            assert (_balance(s, ALICE, INR, "AVAILABLE")
                    + _balance(s, BOB, INR, "AVAILABLE")) == 2 * OPENING_CASH
    finally:
        engine.dispose()


def test_duplicate_trade_message_settles_nothing_twice(infra: SimpleNamespace) -> None:
    # Depends on the trade from the previous test already being settled.
    trade = _read_trade(infra)
    trade_id = trade["payload"]["trade_id"]

    engine = create_engine(infra.sync_url)
    factory = sessionmaker(engine, expire_on_commit=False)
    with factory() as s:
        before = _balance(s, BOB, INR, "AVAILABLE")

    # Re-publish the exact same trade envelope, as an at-least-once redelivery.
    producer = make_producer(infra.bootstrap)
    producer.produce(TOPIC_TRADES, key="INFY", value=json_dumps(trade))
    producer.flush()

    _settle_until_trade(infra, trade_id)  # returns immediately; journal already exists
    # Give settlement a moment to consume and skip the duplicate.
    consumer = make_consumer("settlement", infra.bootstrap, read_committed=True)
    runner = SettlementRunner(consumer, make_producer(infra.bootstrap), factory)
    runner.setup()
    for _ in range(20):
        runner.process_one()
    runner.close()

    with factory() as s:
        after = _balance(s, BOB, INR, "AVAILABLE")
        journals = s.execute(
            select(func.count()).select_from(JournalEntry)
            .where(JournalEntry.trade_id == trade_id)).scalar_one()
        processed = s.execute(
            select(func.count()).select_from(ProcessedEvent)
            .where(ProcessedEvent.consumer == "settlement",
                   ProcessedEvent.event_id == trade["event_id"])).scalar_one()
    engine.dispose()

    assert after == before          # no double settlement
    assert journals == 1            # trade_id UNIQUE held (I7)
    assert processed == 1           # processed_events deduped it
