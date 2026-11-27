# =============================================================================
# services/engine/engine_runner.py  ·  SERVICE 3 of 7: the Engine (I/O wrapper)
# WHAT: The service that wraps the pure core/matching.py engine with Kafka I/O.
#       Consumes commands from orders.commands, runs ONE engine per symbol
#       (single-threaded = deterministic), and produces the resulting events.
# EXACTLY-ONCE (the hard part): consuming a command, producing its events, AND
#       committing the read offset all happen in ONE Kafka transaction
#       (read-process-write). So each command is processed exactly once even
#       across crashes. Duplicate commands are also deduped by command_id.
# RECOVERY: periodically snapshots engine state to Postgres; on restart it
#       restores the latest snapshot, seeks back, and replays only since then,
#       WITHOUT re-emitting already-published events (~0.34s for 10k commands).
# BULLET: #1 (the matching engine) and #4 (snapshot + replay recovery).
# =============================================================================
"""The matching-engine service wrapper (spec §6.3).

Consumes commands from ``orders.commands``, runs one pure
:class:`~core.matching.MatchingEngine` per symbol (single-threaded, deterministic),
and produces the resulting events to ``orders.events`` / ``trades`` in **one Kafka
transaction together with the consumed offset** (read-process-write). Duplicate
commands (a relay may re-publish) are deduplicated by ``command_id`` so they
produce no duplicate events.

**Snapshots and recovery (Phase 6).** Every ``snapshot_every`` commands per symbol,
the engine serializes its state (book + sequence + dedup set) to ``engine_snapshots``
with the input partition/offset. On partition assignment, the runner restores each
symbol's latest snapshot, seeks the partition back to the snapshot offset, and
replays up to the committed offset **without re-producing** the events already
published — so a killed engine recovers with zero lost or duplicated trades, in
bounded time (at most ``snapshot_every`` commands of replay).
"""

from __future__ import annotations

import time
from typing import Any

from confluent_kafka import Consumer, Producer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from core.events import EventType
from core.matching import MatchingEngine
from core.snapshot import dump_state, load_state
from shared.codec import json_loads, parse_command, serialize_event
from shared.config import settings
from shared.logging import bind_trace_id, clear_context, get_logger
from shared.models import EngineSnapshot
from shared.wire import TOPIC_COMMANDS

log = get_logger("engine")

engine_apply_seconds = Histogram("engine_apply_seconds", "Time to apply one command")
engine_book_depth = Gauge("engine_book_depth", "Resting orders in the book", ["symbol"])
engine_commands_total = Counter("engine_commands_total", "Commands processed", ["result"])
engine_events_total = Counter("engine_events_total", "Events produced")
engine_trades_total = Counter("engine_trades_total", "Trades produced", ["symbol"])
engine_snapshots_total = Counter("engine_snapshots_total", "Snapshots written", ["symbol"])
engine_recovery_replayed = Counter("engine_recovery_replayed", "Commands replayed on recovery")


class EngineRunner:
    def __init__(
        self,
        consumer: Consumer,
        producer: Producer,
        *,
        factory: sessionmaker[Session] | None = None,
        snapshot_every: int = 10_000,
        poll_timeout: float = 1.0,
        txn_timeout: float = 30.0,
    ) -> None:
        self._consumer = consumer
        self._producer = producer
        self._factory = factory
        self._snapshot_every = snapshot_every
        self._poll_timeout = poll_timeout
        self._txn_timeout = txn_timeout
        self._engines: dict[str, MatchingEngine] = {}
        self._seen: dict[str, set[str]] = {}
        self._since_snapshot: dict[str, int] = {}
        # partition -> committed offset; commands below it are replayed, not produced.
        self._replay_boundary: dict[int, int] = {}

    def setup(self) -> None:
        self._producer.init_transactions(self._txn_timeout)
        self._consumer.subscribe([TOPIC_COMMANDS], on_assign=self._on_assign)

    # --- recovery --------------------------------------------------------
    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        """Restore snapshots and rewind each partition so state can be rebuilt."""
        if self._factory is None:
            consumer.assign(partitions)
            return
        committed = {tp.partition: tp for tp in consumer.committed(partitions, timeout=10)}
        for tp in partitions:
            commit_offset = committed[tp.partition].offset
            if commit_offset < 0:  # nothing committed yet (fresh group)
                commit_offset = 0
            self._replay_boundary[tp.partition] = commit_offset
            seek = self._restore_partition(tp.partition)
            tp.offset = min(seek, commit_offset)
            if tp.offset < commit_offset:
                log.info("engine.recovery", partition=tp.partition,
                         seek=tp.offset, until=commit_offset)
        consumer.assign(partitions)

    def _restore_partition(self, partition: int) -> int:
        """Restore every symbol snapshotted on ``partition``; return the min offset."""
        assert self._factory is not None
        seek = 0
        with self._factory() as session:
            rows = session.execute(
                select(EngineSnapshot)
                .where(EngineSnapshot.kafka_partition == partition)
                .order_by(EngineSnapshot.symbol, EngineSnapshot.sequence.desc())
            ).scalars().all()
        latest: dict[str, EngineSnapshot] = {}
        for row in rows:  # rows are sequence-desc per symbol; keep the first seen
            latest.setdefault(row.symbol, row)
        first = True
        for symbol, row in latest.items():
            engine, seen = load_state(row.blob, tick_size=settings.tick_size_paise,
                                      collar_pct=settings.market_collar_pct)
            self._engines[symbol] = engine
            self._seen[symbol] = seen
            self._since_snapshot[symbol] = 0
            seek = row.kafka_offset if first else min(seek, row.kafka_offset)
            first = False
        return seek

    # --- processing ------------------------------------------------------
    def _engine_for(self, symbol: str) -> MatchingEngine:
        engine = self._engines.get(symbol)
        if engine is None:
            engine = MatchingEngine(symbol, tick_size=settings.tick_size_paise,
                                    collar_pct=settings.market_collar_pct)
            self._engines[symbol] = engine
            self._seen[symbol] = set()
            self._since_snapshot[symbol] = 0
        return engine

    def process_one(self) -> int:
        """Poll and process one command. Returns 1 if a message was handled, else 0."""
        msg = self._consumer.poll(self._poll_timeout)
        if msg is None:
            return 0
        if msg.error() is not None:
            log.warning("engine.consume_error", error=str(msg.error()))
            return 0
        value = msg.value()
        if value is None:
            return 0

        envelope = json_loads(value)
        symbol = envelope["symbol"]
        command = parse_command(envelope)
        partition, offset = msg.partition(), msg.offset()
        assert partition is not None and offset is not None

        if offset < self._replay_boundary.get(partition, 0):
            self._replay(symbol, command)  # rebuild state; events already published
            return 1

        self._process(symbol, command, envelope, msg, partition, offset)
        return 1

    def _replay(self, symbol: str, command: Any) -> None:
        """Re-apply a command during recovery: update state, produce nothing.

        Commands already folded into a restored snapshot are skipped by the dedup
        set; the rest rebuild the book up to the committed offset.
        """
        engine = self._engine_for(symbol)
        if command.command_id in self._seen[symbol]:
            return
        engine.apply(command)
        self._seen[symbol].add(command.command_id)
        engine_recovery_replayed.inc()

    def _process(self, symbol: str, command: Any, envelope: dict[str, Any], msg: Any,
                 partition: int, offset: int) -> None:
        bind_trace_id(envelope.get("trace_id", ""), service="engine", symbol=symbol)
        self._producer.begin_transaction()
        try:
            produced = 0
            if command.command_id in self._seen.get(symbol, set()):
                engine_commands_total.labels("duplicate").inc()
            else:
                engine = self._engine_for(symbol)
                with engine_apply_seconds.time():
                    events = engine.apply(command)
                for ev in events:
                    topic, key, value = serialize_event(ev)
                    self._producer.produce(topic, key=key, value=value)
                    produced += 1
                    if ev.type is EventType.TRADE_EXECUTED:
                        engine_trades_total.labels(symbol).inc()
                self._seen[symbol].add(command.command_id)
                self._since_snapshot[symbol] += 1
                engine_commands_total.labels("applied").inc()
                engine_events_total.inc(produced)
                engine_book_depth.labels(symbol).set(len(engine.book))

            tp = TopicPartition(msg.topic(), partition, offset + 1)
            self._producer.send_offsets_to_transaction(
                [tp], self._consumer.consumer_group_metadata())
            self._producer.commit_transaction(self._txn_timeout)
        except Exception:
            self._producer.abort_transaction(self._txn_timeout)
            raise
        finally:
            clear_context()

        due = self._since_snapshot.get(symbol, 0) >= self._snapshot_every
        if self._factory is not None and due:
            self._write_snapshot(symbol, partition, offset + 1)

    def _write_snapshot(self, symbol: str, partition: int, next_offset: int) -> None:
        """Persist the symbol's state so recovery replays at most snapshot_every commands."""
        assert self._factory is not None
        engine = self._engines[symbol]
        blob = dump_state(engine, self._seen[symbol])
        with self._factory() as session:
            session.add(EngineSnapshot(
                symbol=symbol, sequence=engine.sequence, kafka_partition=partition,
                kafka_offset=next_offset, blob=blob))
            session.commit()
        self._since_snapshot[symbol] = 0
        engine_snapshots_total.labels(symbol).inc()
        log.info("engine.snapshot", symbol=symbol, sequence=engine.sequence, offset=next_offset)

    def run(self) -> None:
        self.setup()
        log.info("engine.started")
        while True:
            if self.process_one() == 0:
                time.sleep(0.01)

    def close(self) -> None:
        self._consumer.close()
