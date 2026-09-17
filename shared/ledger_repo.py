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

from sqlalchemy import select
from sqlalchemy.orm import Session

from core.ledger import JournalEntry, LedgerRef
from shared.models import Balance, LedgerAccount, Posting
from shared.models import JournalEntry as JournalEntryRow


def get_or_create_ledger_account(session: Session, ref: LedgerRef) -> int:
    """Return the ledger_accounts.id for ``ref``, creating the row if needed."""
    owner = uuid.UUID(ref.owner) if ref.owner is not None else None
    stmt = select(LedgerAccount.id).where(
        LedgerAccount.owner_account_id.is_(owner) if owner is None
        else LedgerAccount.owner_account_id == owner,
        LedgerAccount.asset == ref.asset,
        LedgerAccount.kind == str(ref.kind),
    )
    existing = session.execute(stmt).scalar_one_or_none()
    if existing is not None:
        return existing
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
        balance = session.get(Balance, account_id)
        assert balance is not None  # created alongside the ledger account
        balance.amount += posting.amount
    session.flush()
    return row.id
