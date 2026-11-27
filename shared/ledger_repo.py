# =============================================================================
# shared/ledger_repo.py  ·  LAYER: shared infrastructure (the ledger's DB bridge)
# WHAT: Takes a pure JournalEntry from core/ledger.py and WRITES it to Postgres:
#       resolves each account, inserts the entry + its postings, and updates the
#       derived `balances` projection — all in ONE transaction.
# TWO DB GUARDS FIRE HERE: the deferred zero-sum trigger (I1) rejects a non-
#       balancing entry; the balances CHECK (I3) rejects anything that would push
#       a balance negative — that CHECK *is* how "insufficient funds" is enforced.
# CONCURRENCY NOTE: balances update with an atomic `SET amount = amount + delta`
#       (not read-modify-write) so concurrent holds + settlements can't lose
#       updates — a real bug the reconciler once caught (ADR 0022).
# BULLET: #3 (double-entry ledger enforced at the DB layer).
# =============================================================================
"""Persisting pure ledger journal entries to Postgres (synchronous).

Bridges :mod:`core.ledger` (pure postings) to the database: it resolves each
:class:`~core.ledger.LedgerRef` to a ``ledger_accounts`` row (creating it and its
zero ``balances`` row on first use), writes the journal entry and its postings,
and updates the derived ``balances`` projection in the same transaction.

Two database guards fire here:

* the deferred ``postings_balanced`` trigger rejects a non-zero-sum entry (I1);
* the ``balances`` CHECK rejects any update that would drive an AVAILABLE/HELD
  balance negative (I3) — this is exactly how "insufficient funds" is enforced.

The seed script and (from Phase 5) settlement both use ``post_journal``.
"""

from __future__ import annotations

import uuid

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from core.ledger import JournalEntry, LedgerRef
from shared.models import Balance, LedgerAccount, Posting
from shared.models import JournalEntry as JournalEntryRow


def _ledger_account_query(ref: LedgerRef):  # type: ignore[no-untyped-def]
    owner = uuid.UUID(ref.owner) if ref.owner is not None else None
    return owner, select(LedgerAccount.id).where(
        LedgerAccount.owner_account_id.is_(owner) if owner is None
        else LedgerAccount.owner_account_id == owner,
        LedgerAccount.asset == ref.asset,
        LedgerAccount.kind == str(ref.kind),
    )


def get_or_create_ledger_account(session: Session, ref: LedgerRef) -> int:
    """Return the ledger_accounts.id for ``ref``, creating the row if needed."""
    owner, stmt = _ledger_account_query(ref)
    existing = session.execute(stmt).scalar_one_or_none()
    if existing is not None:
        return int(existing)
    account = LedgerAccount(owner_account_id=owner, asset=ref.asset, kind=str(ref.kind))
    session.add(account)
    session.flush()  # assign account.id
    session.add(Balance(ledger_account_id=account.id, kind=str(ref.kind), amount=0))
    session.flush()
    return account.id


def post_journal(session: Session, entry: JournalEntry) -> int:
    """Persist a journal entry, its postings, and the resulting balance updates.

    Returns the new journal id. Does not commit — the caller controls the
    transaction so the deferred I1 trigger runs at commit time.
    """
    row = JournalEntryRow(kind=str(entry.kind), trade_id=entry.trade_id)
    session.add(row)
    session.flush()  # assign row.id
    for posting in entry.postings:
        account_id = get_or_create_ledger_account(session, posting.ref)
        session.add(Posting(
            journal_id=row.id, ledger_account_id=account_id, amount=posting.amount))
        # Atomic in-place increment (SET amount = amount + delta), not a
        # read-modify-write, so concurrent posters (API holds + settlement) can't
        # lose an update on the same balance — the CHECK still fires on the result.
        session.execute(
            update(Balance).where(Balance.ledger_account_id == account_id)
            .values(amount=Balance.amount + posting.amount))
    session.flush()
    return row.id


async def get_or_create_ledger_account_async(session: AsyncSession, ref: LedgerRef) -> int:
    """Async twin of :func:`get_or_create_ledger_account` (used by the API/settlement)."""
    owner, stmt = _ledger_account_query(ref)
    existing = (await session.execute(stmt)).scalar_one_or_none()
    if existing is not None:
        return int(existing)
    account = LedgerAccount(owner_account_id=owner, asset=ref.asset, kind=str(ref.kind))
    session.add(account)
    await session.flush()
    session.add(Balance(ledger_account_id=account.id, kind=str(ref.kind), amount=0))
    await session.flush()
    return account.id


async def post_journal_async(session: AsyncSession, entry: JournalEntry) -> int:
    """Async twin of :func:`post_journal`. Does not commit."""
    row = JournalEntryRow(kind=str(entry.kind), trade_id=entry.trade_id)
    session.add(row)
    await session.flush()
    for posting in entry.postings:
        account_id = await get_or_create_ledger_account_async(session, posting.ref)
        session.add(Posting(
            journal_id=row.id, ledger_account_id=account_id, amount=posting.amount))
        # Atomic in-place increment — see the note in post_journal.
        await session.execute(
            update(Balance).where(Balance.ledger_account_id == account_id)
            .values(amount=Balance.amount + posting.amount))
    await session.flush()
    return row.id
