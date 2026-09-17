"""Property-based tests for the engine (spec §7 invariants I6, I8, and determinism).

Hypothesis generates random command scripts and asserts, after *every* step:

* **I6** — an order's ``filled_qty`` never exceeds its ``qty``.
* **I8** — the book never rests crossed (``best_bid < best_ask``).
* **Determinism** — replaying the same script into a fresh engine yields an
  identical event stream, and per-symbol sequences are gap-free and increasing.

(I2 "supply is conserved" and I3 "no negative balances" involve the ledger and
are exercised from Phase 2 onward.)
"""

from __future__ import annotations

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from core.events import EventType
from core.matching import MatchingEngine
from core.orders import CancelCommand, OrderType, Side, SubmitCommand, TimeInForce

ACCOUNTS = ["A", "B", "C"]
PRICES = [9950, 9975, 10000, 10025, 10050]  # all multiples of the 5-paise tick


@st.composite
def command_script(draw: st.DrawFn) -> list[SubmitCommand | CancelCommand]:
    n = draw(st.integers(min_value=1, max_value=40))
    cmds: list[SubmitCommand | CancelCommand] = []
    live_ids: list[str] = []
    for i in range(n):
        header = {"command_id": f"c{i}", "trace_id": f"t{i}", "ts_ns": i + 1}
        if live_ids and draw(st.integers(0, 4)) == 0:
            oid = draw(st.sampled_from(live_ids))
            cmds.append(CancelCommand(
                order_id=oid, account_id=draw(st.sampled_from(ACCOUNTS)), **header))
            continue
        side = draw(st.sampled_from([Side.BUY, Side.SELL]))
        otype = draw(st.sampled_from([OrderType.LIMIT, OrderType.LIMIT, OrderType.MARKET]))
        qty = draw(st.integers(min_value=1, max_value=20))
        acct = draw(st.sampled_from(ACCOUNTS))
        oid = f"o{i}"
        if otype is OrderType.MARKET:
            cmds.append(SubmitCommand(
                order_id=oid, account_id=acct, side=side, order_type=OrderType.MARKET,
                tif=TimeInForce.IOC, qty=qty, price=None, **header))
        else:
            tif = draw(st.sampled_from([TimeInForce.GTC, TimeInForce.IOC]))
            price = draw(st.sampled_from(PRICES))
            cmds.append(SubmitCommand(
                order_id=oid, account_id=acct, side=side, order_type=OrderType.LIMIT,
                tif=tif, qty=qty, price=price, **header))
            if tif is TimeInForce.GTC:
                live_ids.append(oid)
    return cmds


@settings(max_examples=400, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(script=command_script())
def test_invariants_hold_after_every_command(
    script: list[SubmitCommand | CancelCommand],
) -> None:
    engine = MatchingEngine("INFY", tick_size=5, collar_pct=5)
    qty_of: dict[str, int] = {}
    last_seq = 0

    for cmd in script:
        if isinstance(cmd, SubmitCommand):
            qty_of[cmd.order_id] = cmd.qty
        events = engine.apply(cmd)

        # Sequences are gap-free and strictly increasing across the whole run (I10).
        for ev in events:
            assert ev.sequence == last_seq + 1
            last_seq = ev.sequence

        # I6 on reported fills.
        for ev in events:
            if ev.type in (EventType.ORDER_FILLED, EventType.ORDER_PARTIALLY_FILLED):
                p = ev.payload
                assert p.filled_qty <= qty_of[p.order_id]
                assert p.filled_qty + p.remaining_qty <= qty_of[p.order_id]

        # I6 on resting state.
        for node in engine.book.resting():
            assert node.remaining >= 0
            assert node.filled >= 0
            assert node.filled + node.remaining == node.qty == qty_of[node.order_id]

        # I8: the book is never crossed.
        bid = engine.book.best_bid_price()
        ask = engine.book.best_ask_price()
        if bid is not None and ask is not None:
            assert bid < ask


@settings(max_examples=200, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(script=command_script())
def test_engine_is_deterministic(script: list[SubmitCommand | CancelCommand]) -> None:
    a = MatchingEngine("INFY", tick_size=5, collar_pct=5)
    b = MatchingEngine("INFY", tick_size=5, collar_pct=5)
    events_a = [ev for cmd in script for ev in a.apply(cmd)]
    events_b = [ev for cmd in script for ev in b.apply(cmd)]
    assert events_a == events_b
