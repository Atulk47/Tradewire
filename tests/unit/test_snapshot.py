"""Unit tests for engine snapshot serialize/restore (Phase 6)."""

from __future__ import annotations

import random

from core.matching import MatchingEngine
from core.orders import OrderType, Side, SubmitCommand, TimeInForce
from core.snapshot import dump_state, load_state


def _submit(i: int, side: Side, price: int, qty: int, account: str) -> SubmitCommand:
    return SubmitCommand(
        command_id=f"c{i}", trace_id="t", ts_ns=i, order_id=f"o{i}",
        account_id=account, side=side, order_type=OrderType.LIMIT,
        tif=TimeInForce.GTC, qty=qty, price=price)


def _events_repr(events: list) -> list:  # type: ignore[type-arg]
    return [(e.type.value, e.sequence, e.event_id, e.symbol) for e in events]


def test_snapshot_round_trip_preserves_book_and_sequence() -> None:
    engine = MatchingEngine("INFY", tick_size=5)
    # Rest a spread of orders on both sides.
    engine.apply(_submit(1, Side.BUY, 9900, 10, "a"))
    engine.apply(_submit(2, Side.BUY, 9900, 5, "b"))   # same level, later in FIFO
    engine.apply(_submit(3, Side.BUY, 9800, 7, "c"))
    engine.apply(_submit(4, Side.SELL, 10100, 8, "d"))

    blob = dump_state(engine, {"c1", "c2", "c3", "c4"})
    restored, seen = load_state(blob, tick_size=5, collar_pct=5)

    assert restored.sequence == engine.sequence
    assert restored.last_trade_price == engine.last_trade_price
    assert seen == {"c1", "c2", "c3", "c4"}
    # Books match order-for-order (price-time), including FIFO within the 9900 level.
    assert [(o.order_id, o.price, o.remaining) for o in restored.book.ordered()] == \
           [(o.order_id, o.price, o.remaining) for o in engine.book.ordered()]


def test_restore_then_replay_is_byte_identical() -> None:
    # I9: replaying commands after a snapshot yields byte-identical events to a
    # run that never snapshotted.
    rng = random.Random(20260918)
    accounts = ["a", "b", "c", "d"]
    cmds = []
    for i in range(1, 401):
        side = rng.choice([Side.BUY, Side.SELL])
        price = rng.randrange(9800, 10200, 5)
        cmds.append(_submit(i, side, price, rng.randint(1, 20), rng.choice(accounts)))

    # Full run from scratch, snapshotting at the halfway point.
    full = MatchingEngine("INFY", tick_size=5)
    seen: set[str] = set()
    events_after_snapshot = []
    snap_blob = None
    for i, cmd in enumerate(cmds):
        if i == 200:
            snap_blob = dump_state(full, seen)
        evs = full.apply(cmd)
        seen.add(cmd.command_id)
        if i >= 200:
            events_after_snapshot.extend(evs)

    # Restore from the halfway snapshot and replay the second half.
    assert snap_blob is not None
    restored, _ = load_state(snap_blob, tick_size=5, collar_pct=5)
    replayed = []
    for cmd in cmds[200:]:
        replayed.extend(restored.apply(cmd))

    assert _events_repr(replayed) == _events_repr(events_after_snapshot)
    # And full payload equality (byte-identical events, not just envelopes).
    assert [e.payload for e in replayed] == [e.payload for e in events_after_snapshot]


def test_sequence_is_gap_free_and_strictly_increasing() -> None:
    # I10: the per-symbol event sequence has no gaps and always increases.
    engine = MatchingEngine("INFY", tick_size=5)
    rng = random.Random(7)
    seqs: list[int] = []
    for i in range(1, 300):
        side = rng.choice([Side.BUY, Side.SELL])
        for e in engine.apply(_submit(i, side, rng.randrange(9800, 10200, 5),
                                      rng.randint(1, 10), rng.choice(["a", "b"]))):
            seqs.append(e.sequence)
    assert seqs == list(range(1, len(seqs) + 1))  # 1,2,3,... no gaps, strictly up
