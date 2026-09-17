"""Unit tests for the pure settlement logic (no database)."""

from __future__ import annotations

from types import SimpleNamespace

from core.ledger import INR, LedgerKind, settle_trade
from services.settlement.settlement import _buyer_held_price


def test_buyer_held_price_limit_uses_order_price() -> None:
    order = SimpleNamespace(price=15000, qty=10, filled_qty=0)
    hold = SimpleNamespace(amount_remaining=150000)
    assert _buyer_held_price(order, hold) == 15000


def test_buyer_held_price_market_derives_rate_from_hold() -> None:
    # A market buy has no stored price; it held collar (15750) x 10 = 157500.
    order = SimpleNamespace(price=None, qty=10, filled_qty=0)
    hold = SimpleNamespace(amount_remaining=157500)
    assert _buyer_held_price(order, hold) == 15750


def test_buyer_held_price_market_after_partial_fill() -> None:
    # 4 of 10 already settled; the hold's per-share rate is unchanged.
    order = SimpleNamespace(price=None, qty=10, filled_qty=4)
    hold = SimpleNamespace(amount_remaining=94500)  # 15750 x 6
    assert _buyer_held_price(order, hold) == 15750


def test_settle_trade_releases_excess_and_balances() -> None:
    # Buyer bid 10500 but the trade printed at 10000 -> 5000/paise-share excess.
    entry = settle_trade(
        trade_id="INFY-1", symbol="INFY", qty=10, trade_price=10000,
        buyer="b", seller="s", buyer_cash_held=105000)
    by = {(p.ref.owner, p.ref.asset, p.ref.kind): p.amount for p in entry.postings}
    assert by[("b", INR, LedgerKind.HELD)] == -105000        # all held cash leaves
    assert by[("s", INR, LedgerKind.AVAILABLE)] == 100000     # seller paid trade cash
    assert by[("b", INR, LedgerKind.AVAILABLE)] == 5000       # excess back to buyer
    assert by[("s", "INFY", LedgerKind.HELD)] == -10          # seller delivers shares
    assert by[("b", "INFY", LedgerKind.AVAILABLE)] == 10      # buyer receives shares
    # Cash nets to zero and shares net to zero (I1).
    assert sum(p.amount for p in entry.postings if p.ref.asset == INR) == 0
    assert sum(p.amount for p in entry.postings if p.ref.asset == "INFY") == 0
