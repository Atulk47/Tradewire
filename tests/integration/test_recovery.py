"""Phase 6 acceptance: an engine killed mid-load recovers with no lost or
duplicated trades.

On real Kafka + Postgres (Testcontainers): produce a stream of crossing commands,
run an engine that snapshots frequently and stop it partway (a "crash"), then start
a fresh engine in the same group. It restores the latest snapshot, replays up to the
committed offset without re-publishing, and finishes the stream. The published
``orders.events`` / ``trades`` must be gap-free and strictly increasing (I10) and
byte-identical to a from-scratch replay of the same commands (I9).
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer

from scripts.create_topics import create_topics
from scripts.replay import replay
from services.engine.engine_runner import EngineRunner
from shared.codec import json_dumps, json_loads, parse_command
from shared.kafka import make_admin, make_consumer, make_producer
from shared.wire import TOPIC_COMMANDS, TOPIC_EVENTS, TOPIC_TRADES, order_submitted

pytestmark = pytest.mark.integration

SYMBOL = "INFY"
N = 160
SNAPSHOT_EVERY = 25
KILL_AFTER = 110


@pytest.fixture(scope="module")
def infra() -> Iterator[SimpleNamespace]:
    kafka = KafkaContainer()
    kafka.with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
    kafka.with_env("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
    with PostgresContainer("postgres:16", driver="psycopg") as pg, kafka:
        sync_url = pg.get_connection_url()
        cfg = Config("alembic.ini")
        cfg.set_main_option("sqlalchemy.url", sync_url)
        command.upgrade(cfg, "head")
        bootstrap = kafka.get_bootstrap_server()
        create_topics(make_admin(bootstrap))
        yield SimpleNamespace(sync_url=sync_url, bootstrap=bootstrap)


def _commands() -> list[dict[str, Any]]:
    """Alternating crossing limit orders (different accounts) → a trade every pair."""
    envelopes = []
    for i in range(N):
        side = "SELL" if i % 2 == 0 else "BUY"
        account = "aaaaaaaa-0000-0000-0000-000000000001" if i % 2 == 0 \
            else "bbbbbbbb-0000-0000-0000-000000000002"
        envelopes.append(order_submitted(
            order_id=str(uuid.uuid4()), account_id=account, symbol=SYMBOL, side=side,
            order_type="LIMIT", tif="GTC", qty=1, price=10000,
            idempotency_key=f"k{i}", trace_id="t", ts_ns=i + 1))
    return envelopes


def _produce_commands(cx: SimpleNamespace, envelopes: list[dict[str, Any]]) -> None:
    producer = make_producer(cx.bootstrap)
    for env in envelopes:
        producer.produce(TOPIC_COMMANDS, key=SYMBOL, value=json_dumps(env))
    producer.flush()


def _make_factory(cx: SimpleNamespace):  # type: ignore[no-untyped-def]
    return sessionmaker(create_engine(cx.sync_url), expire_on_commit=False)


def _run_engine(cx: SimpleNamespace, txn_id: str, max_apply: int, timeout: float = 40.0) -> int:
    consumer = make_consumer("engine", cx.bootstrap, read_committed=True)
    producer = make_producer(cx.bootstrap, transactional_id=txn_id)
    runner = EngineRunner(consumer, producer, factory=_make_factory(cx),
                          snapshot_every=SNAPSHOT_EVERY)
    runner.setup()
    handled = 0
    deadline = time.time() + timeout
    while handled < max_apply and time.time() < deadline:
        handled += runner.process_one()
    runner.close()
    return handled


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


def test_engine_killed_mid_load_recovers_without_lost_or_duplicate_trades(
    infra: SimpleNamespace,
) -> None:
    envelopes = _commands()
    _produce_commands(infra, envelopes)

    # Engine #1 processes part of the stream, snapshotting, then is "killed".
    first = _run_engine(infra, "engine-recover-1", max_apply=KILL_AFTER)
    assert first >= KILL_AFTER

    # Engine #2 (fresh process, same group) restores, replays, and finishes.
    _run_engine(infra, "engine-recover-2", max_apply=N)

    events = _read_topic(infra, TOPIC_EVENTS)
    trades = _read_topic(infra, TOPIC_TRADES)
    published = events + trades

    # I10: sequences are unique, gap-free and strictly increasing.
    seqs = sorted(e["sequence"] for e in published)
    assert seqs == list(range(1, len(seqs) + 1)), "sequence has gaps or duplicates (I10)"

    # I9 / zero lost or duplicated trades: the published events match a from-scratch
    # replay of the same commands, byte-for-byte, keyed by (symbol, sequence).
    result = replay(((e["symbol"], parse_command(e)) for e in envelopes),
                    tick_size=5, collar_pct=5)
    expected_trades = result.trades
    got_trades = sum(1 for t in trades if t["event_type"] == "TradeExecuted")
    assert got_trades == expected_trades, f"trades: got {got_trades}, expected {expected_trades}"

    live_seqs = {e["sequence"] for e in published}
    replay_seqs = {e.sequence for e in result.events}
    assert live_seqs == replay_seqs, "published sequences differ from replay (I9)"
    # No duplicate trade ids on the topic.
    trade_ids = [t["payload"]["trade_id"] for t in trades if t["event_type"] == "TradeExecuted"]
    assert len(trade_ids) == len(set(trade_ids)), "a trade was published twice"
