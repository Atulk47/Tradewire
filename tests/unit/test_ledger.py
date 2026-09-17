"""Unit tests for the pure double-entry ledger (spec §5, §6.4)."""

from __future__ import annotations

import pytest

from core.ledger import (
    INR,
    JournalEntry,
    JournalKind,
    LedgerError,
    LedgerKind,
    LedgerRef,
    Posting,
    deposit,
    release,
    reserve,
    settle_trade,
    validate_balanced,
)


def totals_by_asset(entry: JournalEntry) -> dict[str, int]:
    out: dict[str, int] = {}
    for p in entry.postings:
        out[p.ref.asset] = out.get(p.ref.asset, 0) + p.amount
    return out


def test_every_builder_is_balanced_per_asset() -> None:
    entries = [
        deposit("a", INR, 100_000),
        reserve("a", INR, 40_000),
        release("a", INR, 40_000),
        settle_trade(trade_id="INFY-9", symbol="INFY", qty=5, trade_price=10_000,
                     buyer="b", seller="s", buyer_cash_held=52_500),
    ]
    for entry in entries:
        assert all(total == 0 for total in totals_by_asset(entry).values())


def test_deposit_credits_available_debits_exchange() -> None:
    entry = deposit("alice", INR, 100_000)
    assert entry.kind is JournalKind.DEPOSIT
    postings = {(p.ref.owner, p.ref.kind): p.amount for p in entry.postings}
    assert postings[("alice", LedgerKind.AVAILABLE)] == 100_000
    assert postings[(None, LedgerKind.EXCHANGE)] == -100_000


def test_reserve_moves_available_to_held() -> None:
    entry = reserve("alice", INR, 30_000)
    postings = {p.ref.kind: p.amount for p in entry.postings}
    assert postings[LedgerKind.AVAILABLE] == -30_000
    assert postings[LedgerKind.HELD] == 30_000


def test_settle_trade_cash_and_share_legs() -> None:
    # Buyer held 52,500 paise (limit 10,500 x 5); trade at 10,000 -> excess 2,500.
    entry = settle_trade(trade_id="INFY-9", symbol="INFY", qty=5, trade_price=10_000,
                         buyer="bob", seller="sue", buyer_cash_held=52_500)
    assert entry.trade_id == "INFY-9"
    by = {(p.ref.owner, p.ref.asset, p.ref.kind): p.amount for p in entry.postings}
    # Cash leg
    assert by[("bob", INR, LedgerKind.HELD)] == -52_500
    assert by[("sue", INR, LedgerKind.AVAILABLE)] == 50_000  # 10,000 x 5
    assert by[("bob", INR, LedgerKind.AVAILABLE)] == 2_500   # excess returned
    # Share leg
    assert by[("sue", "INFY", LedgerKind.HELD)] == -5
    assert by[("bob", "INFY", LedgerKind.AVAILABLE)] == 5


def test_settle_trade_rejects_underfunded_hold() -> None:
    with pytest.raises(LedgerError):
        settle_trade(trade_id="X-1", symbol="INFY", qty=5, trade_price=10_000,
                     buyer="b", seller="s", buyer_cash_held=40_000)  # < 50,000


def test_validate_balanced_rejects_unbalanced() -> None:
    entry = JournalEntry(JournalKind.DEPOSIT, (
        Posting(LedgerRef("a", INR, LedgerKind.AVAILABLE), 100),
        Posting(LedgerRef(None, INR, LedgerKind.EXCHANGE), -99),
    ))
    with pytest.raises(LedgerError):
        validate_balanced(entry)
