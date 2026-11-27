# =============================================================================
# core/ledger.py  ·  LAYER: pure domain (core/, no I/O)
# WHAT: The accounting brain. Builds "journal entries" (lists of signed postings)
#       for every money event: deposit, hold, release, settle a trade. It knows
#       WHICH accounts to debit/credit — nothing about the database.
# DOUBLE-ENTRY RULE: every journal entry's postings SUM TO ZERO per asset. Money
#       is only ever moved between accounts, never created or destroyed. That one
#       rule (invariant I1) is why the exchange can't "lose" money.
# ACCOUNTS: each (owner, asset, kind) is an account; kind is AVAILABLE / HELD /
#       EXCHANGE. A buy puts cash in HELD until the trade settles.
# PIPELINE: used by the settlement service (services/settlement/), which persists
#       these entries into Postgres where DB constraints re-check the zero-sum.
# BULLET: #3 (double-entry ledger).
# =============================================================================
"""Pure double-entry ledger rules.

The ledger is the source of truth for money and shares; balances are a derived
projection (spec §4). This module knows *which accounts to debit and credit* for
each business operation and nothing about the database — it builds
:class:`JournalEntry` objects whose postings always **sum to zero per asset**
(invariant I1). The settlement service (Phase 5) persists them.

Sign convention: a posting's ``amount`` is the signed change to that ledger
account's balance. Positive credits (increases) the account; negative debits it.
Cash is integer paise; a stock asset is integer shares. The special ``EXCHANGE``
funding account is allowed to go negative — it is the counterparty for deposits,
so the system-wide total per asset is always zero.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from core.money import Paise, PricePaise, Shares

#: The cash asset. Stock assets are the instrument symbols themselves.
INR = "INR"


class LedgerKind(StrEnum):
    AVAILABLE = "AVAILABLE"
    HELD = "HELD"
    EXCHANGE = "EXCHANGE"


class JournalKind(StrEnum):
    DEPOSIT = "DEPOSIT"
    HOLD = "HOLD"
    RELEASE = "RELEASE"
    TRADE_SETTLEMENT = "TRADE_SETTLEMENT"


class LedgerError(ValueError):
    """Raised when a journal entry does not balance."""


@dataclass(frozen=True, slots=True)
class LedgerRef:
    """Identifies a ledger account: (owner, asset, kind).

    ``owner`` is ``None`` for the shared EXCHANGE funding accounts.
    """

    owner: str | None
    asset: str
    kind: LedgerKind


@dataclass(frozen=True, slots=True)
class Posting:
    ref: LedgerRef
    amount: int  # signed paise (INR) or signed shares (a symbol)


@dataclass(frozen=True, slots=True)
class JournalEntry:
    kind: JournalKind
    postings: tuple[Posting, ...]
    trade_id: str | None = None


def validate_balanced(entry: JournalEntry) -> None:
    """Raise :class:`LedgerError` unless postings sum to zero per asset (I1)."""
    totals: dict[str, int] = {}
    for p in entry.postings:
        totals[p.ref.asset] = totals.get(p.ref.asset, 0) + p.amount
    bad = {asset: total for asset, total in totals.items() if total != 0}
    if bad:
        raise LedgerError(f"journal not balanced per asset: {bad}")


def _entry(kind: JournalKind, postings: list[Posting], trade_id: str | None = None) -> JournalEntry:
    entry = JournalEntry(kind, tuple(postings), trade_id)
    validate_balanced(entry)
    return entry


def deposit(account: str, asset: str, amount: Paise | Shares) -> JournalEntry:
    """Fund an account: credit its AVAILABLE, debit the EXCHANGE funding account."""
    return _entry(JournalKind.DEPOSIT, [
        Posting(LedgerRef(account, asset, LedgerKind.AVAILABLE), amount),
        Posting(LedgerRef(None, asset, LedgerKind.EXCHANGE), -amount),
    ])


def reserve(account: str, asset: str, amount: Paise | Shares) -> JournalEntry:
    """Place a hold: move AVAILABLE -> HELD for the account (I3 guards AVAILABLE)."""
    return _entry(JournalKind.HOLD, [
        Posting(LedgerRef(account, asset, LedgerKind.AVAILABLE), -amount),
        Posting(LedgerRef(account, asset, LedgerKind.HELD), amount),
    ])


def release(account: str, asset: str, amount: Paise | Shares) -> JournalEntry:
    """Release a hold: move HELD -> AVAILABLE for the account."""
    return _entry(JournalKind.RELEASE, [
        Posting(LedgerRef(account, asset, LedgerKind.HELD), -amount),
        Posting(LedgerRef(account, asset, LedgerKind.AVAILABLE), amount),
    ])


def settle_trade(
    *,
    trade_id: str,
    symbol: str,
    qty: Shares,
    trade_price: PricePaise,
    buyer: str,
    seller: str,
    buyer_cash_held: Paise,
) -> JournalEntry:
    """Postings for one trade fill (spec §6.4).

    Cash (INR): the buyer's held cash for this fill (``buyer_cash_held``, which is
    the buyer's limit/collar price times ``qty``) leaves HELD; the seller receives
    ``trade_price * qty`` into AVAILABLE; any excess (the buyer's limit above the
    trade price) returns to the buyer's AVAILABLE.

    Shares (``symbol``): the seller's held shares move to the buyer's AVAILABLE.
    """
    trade_cash: Paise = trade_price * qty
    excess: Paise = buyer_cash_held - trade_cash
    if excess < 0:
        raise LedgerError(
            f"buyer_cash_held {buyer_cash_held} < trade cash {trade_cash} for {trade_id}")
    return _entry(JournalKind.TRADE_SETTLEMENT, [
        # cash leg
        Posting(LedgerRef(buyer, INR, LedgerKind.HELD), -buyer_cash_held),
        Posting(LedgerRef(seller, INR, LedgerKind.AVAILABLE), trade_cash),
        Posting(LedgerRef(buyer, INR, LedgerKind.AVAILABLE), excess),
        # share leg
        Posting(LedgerRef(seller, symbol, LedgerKind.HELD), -qty),
        Posting(LedgerRef(buyer, symbol, LedgerKind.AVAILABLE), qty),
    ], trade_id=trade_id)
