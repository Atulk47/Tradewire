"""The matching-engine service wrapper (spec §6.3).

Consumes commands from ``orders.commands``, runs one pure
:class:`~core.matching.MatchingEngine` per symbol (single-threaded, deterministic),
and produces the resulting events to ``orders.events`` / ``trades`` in **one Kafka
transaction together with the consumed offset** (read-process-write). Duplicate
commands (a relay may re-publish) are deduplicated by ``event_id`` so they produce
no duplicate events.

Snapshotting and crash recovery from snapshots are Phase 6; this wrapper keeps its
dedup set and engines in memory.
"""

from __future__ import annotations

import time

from confluent_kafka import Consumer, Producer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram

from core.matching import MatchingEngine
from shared.codec import json_loads, parse_command, serialize_event
from shared.config import settings
from shared.logging import bind_trace_id, clear_context, get_logger
from shared.wire import TOPIC_COMMANDS

log = get_logger("engine")

engine_apply_seconds = Histogram("engine_apply_seconds", "Time to apply one command")
engine_book_depth = Gauge("engine_book_depth", "Resting orders in the book", ["symbol"])
engine_commands_total = Counter("engine_commands_total", "Commands processed", ["result"])
engine_events_total = Counter("engine_events_total", "Events produced")


class EngineRunner:
    def __init__(
        self,
        consumer: Consumer,
        producer: Producer,
        *,
        poll_timeout: float = 1.0,
        txn_timeout: float = 30.0,
    ) -> None:
        self._consumer = consumer
        self._producer = producer
        self._poll_timeout = poll_timeout
        self._txn_timeout = txn_timeout
        self._engines: dict[str, MatchingEngine] = {}
        self._seen: set[str] = set()

    def setup(self) -> None:
        self._producer.init_transactions(self._txn_timeout)
        self._consumer.subscribe([TOPIC_COMMANDS])

    def _engine_for(self, symbol: str) -> MatchingEngine:
        engine = self._engines.get(symbol)
        if engine is None:
            engine = MatchingEngine(symbol, tick_size=settings.tick_size_paise,
                                    collar_pct=settings.market_collar_pct)
            self._engines[symbol] = engine
        return engine

    def process_one(self) -> int:
        """Poll and process one command in a Kafka transaction. Returns 1 or 0."""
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
        bind_trace_id(envelope.get("trace_id", ""), service="engine", symbol=symbol)

        self._producer.begin_transaction()
        try:
            produced = 0
            if command.command_id in self._seen:
                engine_commands_total.labels("duplicate").inc()
            else:
                engine = self._engine_for(symbol)
                with engine_apply_seconds.time():
                    events = engine.apply(command)
                for ev in events:
                    topic, key, value = serialize_event(ev)
                    self._producer.produce(topic, key=key, value=value)
                    produced += 1
                self._seen.add(command.command_id)
                engine_commands_total.labels("applied").inc()
                engine_events_total.inc(produced)
                engine_book_depth.labels(symbol).set(len(engine.book))

            m_topic, m_partition, m_offset = msg.topic(), msg.partition(), msg.offset()
            assert m_topic is not None and m_partition is not None and m_offset is not None
            tp = TopicPartition(m_topic, m_partition, m_offset + 1)
            self._producer.send_offsets_to_transaction(
                [tp], self._consumer.consumer_group_metadata())
            self._producer.commit_transaction(self._txn_timeout)
        except Exception:
            self._producer.abort_transaction(self._txn_timeout)
            raise
        finally:
            clear_context()
        return 1

    def run(self) -> None:
        self.setup()
        log.info("engine.started")
        while True:
            if self.process_one() == 0:
                time.sleep(0.01)

    def close(self) -> None:
        self._consumer.close()
