"""Unit tests for the Kafka envelope codec."""

from __future__ import annotations

from core.events import EventType
from core.matching import MatchingEngine
from core.orders import OrderType, Side, SubmitCommand, TimeInForce
from shared.codec import event_envelope, json_dumps, json_loads, parse_command, serialize_event
from shared.wire import TOPIC_EVENTS, TOPIC_TRADES, order_submitted


def test_order_submitted_round_trips_to_command() -> None:
    env = order_submitted(
        order_id="o1", account_id="a1", symbol="INFY", side="BUY", order_type="LIMIT",
        tif="GTC", qty=10, price=10000, idempotency_key="k1", trace_id="t1", ts_ns=123)
    cmd = parse_command(json_loads(json_dumps(env)))
    assert isinstance(cmd, SubmitCommand)
    assert cmd.order_id == "o1" and cmd.account_id == "a1"
    assert cmd.side is Side.BUY and cmd.order_type is OrderType.LIMIT and cmd.tif is TimeInForce.GTC
    assert cmd.qty == 10 and cmd.price == 10000
    assert cmd.command_id == env["event_id"] and cmd.trace_id == "t1" and cmd.ts_ns == 123


def test_serialize_event_routes_trades_and_events() -> None:
    e = MatchingEngine("INFY", tick_size=5)
    e.apply(SubmitCommand(command_id="c1", trace_id="t", ts_ns=1, order_id="M",
                          account_id="mia", side=Side.SELL, order_type=OrderType.LIMIT,
                          tif=TimeInForce.GTC, qty=10, price=10000))
    out = e.apply(SubmitCommand(command_id="c2", trace_id="t", ts_ns=2, order_id="T",
                                account_id="bob", side=Side.BUY, order_type=OrderType.LIMIT,
                                tif=TimeInForce.GTC, qty=10, price=10000))
    topics = {ev.type: serialize_event(ev)[0] for ev in out}
    assert topics[EventType.TRADE_EXECUTED] == TOPIC_TRADES
    assert topics[EventType.ORDER_ACCEPTED] == TOPIC_EVENTS
    # Envelope carries the sequence and a serialized payload dict.
    trade = next(ev for ev in out if ev.type is EventType.TRADE_EXECUTED)
    env = event_envelope(trade)
    assert env["sequence"] == trade.sequence
    assert env["payload"]["price"] == 10000 and env["payload"]["aggressor_side"] == "BUY"
