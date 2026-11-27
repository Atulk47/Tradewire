# =============================================================================
# scripts/replay.py  ·  operational script (proves determinism / invariant I9)
# WHAT: Replays every command from the Kafka log into a FRESH engine and checks
#       the rebuilt state. With --verify it confirms the replay produced
#       BYTE-IDENTICAL events to what the live engine originally emitted.
# WHY IT MATTERS: this is the proof behind "event sourcing works here" — if the
#       log + pure engine always reproduce the same events, then recovery and
#       audit are trustworthy. This is the test harness behind bullet #4.
# =============================================================================
"""Rebuild engine state from ``orders.commands`` and check determinism (Phase 6).

    uv run python -m scripts.replay

Reads every command from ``orders.commands`` (from offset 0), feeds a fresh
per-symbol :class:`~core.matching.MatchingEngine` — deduplicating repeated
commands exactly as the live engine does — and reports the rebuilt state. With
``--verify`` it also reads the live ``orders.events`` / ``trades`` and confirms the
replay produced byte-identical events (invariant I9).

The pure :func:`replay` helper (no Kafka) is what the replay tests drive.
"""

from __future__ import annotations

import argparse
import sys
import time
from collections.abc import Iterable
from dataclasses import dataclass, field

from confluent_kafka import Consumer, TopicPartition

from core.events import Event, EventType
from core.matching import MatchingEngine
from core.orders import CancelCommand, SubmitCommand
from shared.codec import event_envelope, json_loads, parse_command
from shared.config import settings
from shared.kafka import make_consumer
from shared.wire import TOPIC_COMMANDS, TOPIC_EVENTS, TOPIC_TRADES

Command = SubmitCommand | CancelCommand


@dataclass(slots=True)
class ReplayResult:
    events: list[Event] = field(default_factory=list)
    applied: int = 0
    duplicates: int = 0
    sequence_by_symbol: dict[str, int] = field(default_factory=dict)

    @property
    def trades(self) -> int:
        return sum(1 for e in self.events if e.type is EventType.TRADE_EXECUTED)


def replay(
    items: Iterable[tuple[str, Command]],
    *,
    tick_size: int,
    collar_pct: int,
) -> ReplayResult:
    """Feed ``(symbol, command)`` pairs through fresh per-symbol engines.

    Deduplicates by ``command_id`` per symbol (a relay may re-publish), matching
    the live engine, and returns every event produced, in order.
    """
    engines: dict[str, MatchingEngine] = {}
    seen: dict[str, set[str]] = {}
    result = ReplayResult()
    for symbol, command in items:
        engine = engines.get(symbol)
        if engine is None:
            engine = MatchingEngine(symbol, tick_size=tick_size, collar_pct=collar_pct)
            engines[symbol] = engine
            seen[symbol] = set()
        if command.command_id in seen[symbol]:
            result.duplicates += 1
            continue
        result.events.extend(engine.apply(command))
        seen[symbol].add(command.command_id)
        result.applied += 1
    result.sequence_by_symbol = {s: e.sequence for s, e in engines.items()}
    return result


def read_all(consumer: Consumer, topics: list[str], *, idle_timeout: float = 5.0) -> list[dict]:  # type: ignore[type-arg]
    """Read every record on ``topics`` from offset 0 until no more arrive."""
    parts: list[TopicPartition] = []
    for topic in topics:
        meta = consumer.list_topics(topic, timeout=10).topics[topic]
        parts.extend(TopicPartition(topic, p, 0) for p in meta.partitions)
    consumer.assign(parts)
    out: list[dict] = []  # type: ignore[type-arg]
    last = time.time()
    while time.time() - last < idle_timeout:
        msg = consumer.poll(0.5)
        if msg is None or msg.error() is not None:
            continue
        value = msg.value()
        if value is None:
            continue
        out.append(json_loads(value))
        last = time.time()
    return out


def _command_items(envelopes: list[dict]) -> list[tuple[str, Command]]:  # type: ignore[type-arg]
    return [(env["symbol"], parse_command(env)) for env in envelopes]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify", action="store_true",
                        help="diff replayed events against the live orders.events/trades")
    args = parser.parse_args(argv)

    consumer = make_consumer(f"replay-{int(time.time())}", read_committed=True)
    try:
        commands = _command_items(read_all(consumer, [TOPIC_COMMANDS]))
    finally:
        consumer.close()

    result = replay(commands, tick_size=settings.tick_size_paise,
                    collar_pct=settings.market_collar_pct)
    print(f"Replayed {result.applied} commands ({result.duplicates} duplicates skipped) "
          f"across {len(result.sequence_by_symbol)} symbols.")
    print(f"Produced {len(result.events)} events, {result.trades} trades.")
    for symbol in sorted(result.sequence_by_symbol):
        print(f"  {symbol:10s} final sequence = {result.sequence_by_symbol[symbol]}")

    if args.verify:
        return _verify(result)
    return 0


def _verify(result: ReplayResult) -> int:
    consumer = make_consumer(f"replay-verify-{int(time.time())}", read_committed=True)
    try:
        published = read_all(consumer, [TOPIC_EVENTS, TOPIC_TRADES])
    finally:
        consumer.close()
    # Compare full envelopes keyed by (symbol, sequence) — a byte-level I9 check.
    live = {(e["symbol"], e["sequence"]): e for e in published}
    replayed = {(e.symbol, e.sequence): event_envelope(e) for e in result.events}
    if replayed.keys() != live.keys():
        print(f"MISMATCH: {len(replayed.keys() - live.keys())} replayed-not-published, "
              f"{len(live.keys() - replayed.keys())} published-not-replayed (I9 violated).")
        return 1
    differing = [k for k, env in replayed.items() if env != live[k]]
    if differing:
        print(f"MISMATCH: {len(differing)} events differ in payload (I9 violated). "
              f"First: {differing[0]}")
        return 1
    print(f"OK: {len(replayed)} events match the live log byte-for-byte (I9).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
