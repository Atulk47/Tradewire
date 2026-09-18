"""Phase 6 acceptance (I9, I10): deterministic replay over a long session.

Pure-core, no infrastructure: build a 100,000-command session, then rebuild the
event stream two ways — from offset 0 and from a mid-session snapshot — and prove
they are byte-identical (I9), and that each symbol's sequence is gap-free and
strictly increasing (I10).
"""

from __future__ import annotations

import random
from collections.abc import Iterator

import pytest

from core.matching import MatchingEngine
from core.orders import CancelCommand, OrderType, Side, SubmitCommand, TimeInForce
from core.snapshot import dump_state, load_state
from scripts.replay import replay

pytestmark = pytest.mark.replay

SYMBOL = "INFY"
TICK = 5
ACCOUNTS = ["a", "b", "c", "d", "e"]
N = 100_000
SNAP_AT = 50_000


def _session(seed: int) -> list[SubmitCommand | CancelCommand]:
    """A deterministic mix of limit/market submits and cancels of recent orders."""
    rng = random.Random(seed)
    cmds: list[SubmitCommand | CancelCommand] = []
    recent: list[str] = []
    for i in range(1, N + 1):
        header = {"command_id": f"c{i}", "trace_id": "t", "ts_ns": i}
        if recent and rng.random() < 0.08:
            oid = rng.choice(recent)
            cmds.append(CancelCommand(order_id=oid, account_id=rng.choice(ACCOUNTS), **header))
            continue
        side = rng.choice([Side.BUY, Side.SELL])
        is_market = rng.random() < 0.05
        order_type = OrderType.MARKET if is_market else OrderType.LIMIT
        price = None if is_market else rng.randrange(9800, 10200, TICK)
        cmds.append(SubmitCommand(
            order_id=f"o{i}", account_id=rng.choice(ACCOUNTS), side=side,
            order_type=order_type, tif=TimeInForce.GTC, qty=rng.randint(1, 25),
            price=price, **header))
        recent.append(f"o{i}")
        if len(recent) > 500:
            recent.pop(0)
    return cmds


def _items(
    cmds: list[SubmitCommand | CancelCommand],
) -> Iterator[tuple[str, SubmitCommand | CancelCommand]]:
    return ((SYMBOL, c) for c in cmds)


def test_replay_from_zero_matches_replay_from_snapshot() -> None:
    cmds = _session(seed=20260918)

    # Rebuild A — from offset 0, snapshotting at the halfway mark.
    engine = MatchingEngine(SYMBOL, tick_size=TICK)
    events_a = []
    snap: bytes | None = None
    tail_start = 0
    for i, cmd in enumerate(cmds):
        if i == SNAP_AT:
            snap = dump_state(engine, set())
            tail_start = len(events_a)
        events_a.extend(engine.apply(cmd))
    assert snap is not None

    # Rebuild B — restore the snapshot and replay only the second half.
    restored, _ = load_state(snap, tick_size=TICK, collar_pct=5)
    events_b = []
    for cmd in cmds[SNAP_AT:]:
        events_b.extend(restored.apply(cmd))

    # I9: the second-half events are byte-identical either way.
    assert events_a[tail_start:] == events_b
    assert len(events_b) > 0

    # I10: the full stream's sequence is 1, 2, 3, … with no gaps.
    seqs = [e.sequence for e in events_a]
    assert seqs == list(range(1, len(seqs) + 1))


def test_replay_helper_dedups_and_is_deterministic() -> None:
    cmds = _session(seed=7)[:5_000]
    first = replay(_items(cmds), tick_size=TICK, collar_pct=5)
    second = replay(_items(cmds), tick_size=TICK, collar_pct=5)
    assert first.events == second.events            # deterministic
    assert first.sequence_by_symbol == {SYMBOL: len(first.events)}

    # Re-publishing every command (an at-least-once relay) changes nothing.
    dup_items = [(SYMBOL, c) for c in cmds for _ in range(2)]
    doubled = replay(dup_items, tick_size=TICK, collar_pct=5)
    assert doubled.duplicates == len(cmds)
    assert doubled.events == first.events
