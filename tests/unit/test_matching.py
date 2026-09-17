"""Unit tests for every matching rule (spec §6.3)."""

from __future__ import annotations

from core.events import (
    CancelReason,
    Event,
    EventType,
    OrderAccepted,
    OrderCancelled,
    OrderFilled,
    OrderPartiallyFilled,
    RejectReason,
    TradeExecuted,
)
from core.matching import MatchingEngine
from core.orders import OrderType, Side, TimeInForce
from tests.helpers import cancel, submit

BUY, SELL = Side.BUY, Side.SELL


def types(events: list[Event]) -> list[EventType]:
    return [e.type for e in events]


def only(events: list[Event], etype: EventType) -> list[Event]:
    return [e for e in events if e.type is etype]


def eng() -> MatchingEngine:
    return MatchingEngine("INFY", tick_size=5, collar_pct=5)


# --- resting, no cross ---------------------------------------------------
def test_limit_with_empty_book_rests() -> None:
    e = eng()
    out = e.apply(submit(BUY, qty=10, price=10000, order_id="B"))
    assert types(out) == [EventType.ORDER_ACCEPTED]
    assert out[0].payload == OrderAccepted("B", 10)
    assert e.book.best_bid_price() == 10000
    assert e.book.best_bid().remaining == 10


# --- full match ----------------------------------------------------------
def test_full_match_emits_trade_and_both_filled() -> None:
    e = eng()
    resting = submit(SELL, qty=10, price=10000, account="maker", order_id="M")
    e.apply(resting)
    out = e.apply(submit(BUY, qty=10, price=10000, account="taker", order_id="T"))
    assert types(out) == [
        EventType.ORDER_ACCEPTED,
        EventType.TRADE_EXECUTED,
        EventType.ORDER_FILLED,   # maker
        EventType.ORDER_FILLED,   # aggressor
    ]
    trade = only(out, EventType.TRADE_EXECUTED)[0].payload
    assert isinstance(trade, TradeExecuted)
    assert trade.price == 10000 and trade.qty == 10
    assert trade.buy_order_id == "T" and trade.sell_order_id == "M"
    assert trade.buyer == "taker" and trade.seller == "maker"
    assert trade.aggressor_side is BUY
    assert e.book.is_empty()
    assert e.last_trade_price == 10000


def test_trade_price_is_the_resting_orders_price() -> None:
    e = eng()
    e.apply(submit(SELL, qty=10, price=10000, account="m"))
    out = e.apply(submit(BUY, qty=10, price=10500, account="t"))  # willing to pay more
    trade = only(out, EventType.TRADE_EXECUTED)[0].payload
    assert isinstance(trade, TradeExecuted)
    assert trade.price == 10000  # resting price, not the aggressor's


# --- partial fills -------------------------------------------------------
def test_aggressor_partial_remainder_rests_gtc() -> None:
    e = eng()
    e.apply(submit(SELL, qty=5, price=10000, account="m"))
    out = e.apply(submit(BUY, qty=8, price=10000, account="t", order_id="T"))
    pf = only(out, EventType.ORDER_PARTIALLY_FILLED)
    assert len(pf) == 1
    assert isinstance(pf[0].payload, OrderPartiallyFilled)
    assert pf[0].payload.order_id == "T"
    assert pf[0].payload.filled_qty == 5 and pf[0].payload.remaining_qty == 3
    assert e.book.best_bid_price() == 10000 and e.book.best_bid().remaining == 3


def test_maker_partial_remainder_stays_resting() -> None:
    e = eng()
    e.apply(submit(SELL, qty=8, price=10000, account="m", order_id="M"))
    out = e.apply(submit(BUY, qty=5, price=10000, account="t"))
    maker_pf = [p for p in only(out, EventType.ORDER_PARTIALLY_FILLED)
                if p.payload.order_id == "M"]
    assert len(maker_pf) == 1
    assert maker_pf[0].payload.remaining_qty == 3
    assert e.book.best_ask().remaining == 3  # maker still resting


# --- price-time priority -------------------------------------------------
def test_time_priority_within_price() -> None:
    e = eng()
    e.apply(submit(SELL, qty=5, price=10000, account="m", order_id="first"))
    e.apply(submit(SELL, qty=5, price=10000, account="m2", order_id="second"))
    out = e.apply(submit(BUY, qty=6, price=10000, account="t"))
    trades = [ev.payload for ev in only(out, EventType.TRADE_EXECUTED)]
    assert [t.sell_order_id for t in trades] == ["first", "second"]  # oldest first
    assert [t.qty for t in trades] == [5, 1]


def test_price_priority_across_levels() -> None:
    e = eng()
    e.apply(submit(SELL, qty=5, price=10100, account="m", order_id="hi"))
    e.apply(submit(SELL, qty=5, price=10000, account="m", order_id="lo"))
    out = e.apply(submit(BUY, qty=8, price=10100, account="t"))
    trades = [ev.payload for ev in only(out, EventType.TRADE_EXECUTED)]
    assert [t.sell_order_id for t in trades] == ["lo", "hi"]  # cheapest first
    assert [t.price for t in trades] == [10000, 10100]


# --- IOC -----------------------------------------------------------------
def test_ioc_remainder_is_cancelled() -> None:
    e = eng()
    e.apply(submit(SELL, qty=4, price=10000, account="m"))
    out = e.apply(submit(BUY, qty=10, price=10000, tif=TimeInForce.IOC, account="t", order_id="T"))
    c = only(out, EventType.ORDER_CANCELLED)
    assert len(c) == 1
    assert isinstance(c[0].payload, OrderCancelled)
    assert c[0].payload.order_id == "T"
    assert c[0].payload.cancelled_qty == 6
    assert c[0].payload.reason is CancelReason.IOC_REMAINDER
    assert e.book.is_empty()  # nothing rests


def test_ioc_with_no_liquidity_cancels_all() -> None:
    e = eng()
    out = e.apply(submit(BUY, qty=10, price=10000, tif=TimeInForce.IOC, order_id="T"))
    assert types(out) == [EventType.ORDER_ACCEPTED, EventType.ORDER_CANCELLED]
    assert out[1].payload.cancelled_qty == 10
    assert out[1].payload.reason is CancelReason.IOC_REMAINDER


# --- market orders -------------------------------------------------------
def test_market_buy_rejected_without_reference_price() -> None:
    e = eng()
    out = e.apply(submit(BUY, qty=10, order_type=OrderType.MARKET, tif=TimeInForce.IOC,
                         order_id="T"))
    assert types(out) == [EventType.ORDER_REJECTED]
    assert out[0].payload.order_id == "T"
    assert out[0].payload.reason is RejectReason.NO_REFERENCE_PRICE


def test_market_buy_respects_collar() -> None:
    e = eng()
    # Establish a reference price of 10000 via a trade.
    e.apply(submit(SELL, qty=1, price=10000, account="m"))
    e.apply(submit(BUY, qty=1, price=10000, account="t"))
    assert e.last_trade_price == 10000  # collar = 10500
    # Asks at 10400 (fillable) and 10600 (above collar).
    e.apply(submit(SELL, qty=5, price=10400, account="m", order_id="cheap"))
    e.apply(submit(SELL, qty=5, price=10600, account="m", order_id="dear"))
    out = e.apply(submit(BUY, qty=8, order_type=OrderType.MARKET, tif=TimeInForce.IOC,
                         account="t", order_id="MKT"))
    trades = [ev.payload for ev in only(out, EventType.TRADE_EXECUTED)]
    assert [t.sell_order_id for t in trades] == ["cheap"]  # only the sub-collar ask
    assert [t.qty for t in trades] == [5]
    c = only(out, EventType.ORDER_CANCELLED)[0].payload
    assert c.cancelled_qty == 3
    assert c.reason is CancelReason.MARKET_NO_LIQUIDITY
    assert "dear" in e.book  # untouched


def test_market_sell_sweeps_bids_without_collar() -> None:
    e = eng()
    e.apply(submit(BUY, qty=3, price=10000, account="m", order_id="hi"))
    e.apply(submit(BUY, qty=3, price=9900, account="m", order_id="lo"))
    out = e.apply(submit(SELL, qty=5, order_type=OrderType.MARKET, tif=TimeInForce.IOC,
                         account="t"))
    trades = [ev.payload for ev in only(out, EventType.TRADE_EXECUTED)]
    assert [t.price for t in trades] == [10000, 9900]  # best bid first, no collar
    assert [t.qty for t in trades] == [3, 2]


# --- self-trade prevention ----------------------------------------------
def test_self_trade_cancels_resting_and_continues() -> None:
    e = eng()
    e.apply(submit(SELL, qty=5, price=10000, account="same", order_id="RESTING"))
    out = e.apply(submit(BUY, qty=3, price=10000, account="same", order_id="AGG"))
    # No trade; the resting order is cancelled by STP, aggressor rests.
    assert only(out, EventType.TRADE_EXECUTED) == []
    c = only(out, EventType.ORDER_CANCELLED)[0].payload
    assert isinstance(c, OrderCancelled)
    assert c.order_id == "RESTING" and c.cancelled_qty == 5
    assert c.reason is CancelReason.SELF_TRADE
    assert "RESTING" not in e.book
    assert e.book.best_bid().order_id == "AGG"  # aggressor now rests


# --- cancel --------------------------------------------------------------
def test_cancel_resting_order() -> None:
    e = eng()
    e.apply(submit(BUY, qty=10, price=10000, account="a", order_id="C"))
    out = e.apply(cancel("C", account="a"))
    assert types(out) == [EventType.ORDER_CANCELLED]
    assert out[0].payload.reason is CancelReason.USER
    assert out[0].payload.cancelled_qty == 10
    assert e.book.is_empty()


def test_cancel_unknown_order_is_noop() -> None:
    e = eng()
    assert e.apply(cancel("nope", account="a")) == []


def test_cancel_wrong_account_is_noop() -> None:
    e = eng()
    e.apply(submit(BUY, qty=10, price=10000, account="owner", order_id="C"))
    assert e.apply(cancel("C", account="intruder")) == []
    assert "C" in e.book  # untouched


# --- average price & sequencing -----------------------------------------
def test_avg_price_across_multiple_prices() -> None:
    e = eng()
    e.apply(submit(SELL, qty=1, price=10000, account="m", order_id="a"))
    e.apply(submit(SELL, qty=1, price=10200, account="m", order_id="b"))
    out = e.apply(submit(BUY, qty=2, price=10200, account="t", order_id="T"))
    filled = next(ev.payload for ev in only(out, EventType.ORDER_FILLED)
                  if ev.payload.order_id == "T")
    assert isinstance(filled, OrderFilled)
    assert filled.avg_price == 10100  # (10000 + 10200) / 2


def test_sequence_is_gap_free_and_increasing() -> None:
    e = eng()
    got = e.apply(submit(SELL, qty=5, price=10000, account="m")) + e.apply(
        submit(BUY, qty=7, price=10000, account="t"))
    seqs = [ev.sequence for ev in got]
    assert seqs == list(range(1, len(seqs) + 1))  # starts at 1, no gaps


def test_trade_id_is_symbol_dash_sequence() -> None:
    e = eng()
    e.apply(submit(SELL, qty=5, price=10000, account="m"))
    out = e.apply(submit(BUY, qty=5, price=10000, account="t"))
    trade_ev = only(out, EventType.TRADE_EXECUTED)[0]
    assert trade_ev.payload.trade_id == f"INFY-{trade_ev.sequence}"
