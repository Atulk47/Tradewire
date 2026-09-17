"""Integration tests: the database enforces I1 and I3 (spec §7, Phase 2 acceptance).

A real Postgres 16 (via Testcontainers) is migrated with the actual Alembic
migration, so the deferred zero-sum trigger and the balances CHECK are exactly
those the app ships. These tests prove the database *rejects* bad postings —
correctness does not rely on the application getting it right.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.orm import Session, sessionmaker
from testcontainers.postgres import PostgresContainer

from core.ledger import INR, LedgerKind, LedgerRef, deposit, reserve
from shared.ledger_repo import get_or_create_ledger_account, post_journal
from shared.models import Account, Balance, LedgerAccount, Posting
from shared.models import JournalEntry as JournalEntryRow

pytestmark = pytest.mark.integration


@pytest.fixture(scope="module")
def session_factory() -> Iterator[sessionmaker[Session]]:
    with PostgresContainer("postgres:16", driver="psycopg") as pg:
        url = pg.get_connection_url()
        cfg = Config("alembic.ini")
        cfg.set_main_option("sqlalchemy.url", url)
        command.upgrade(cfg, "head")
        engine = create_engine(url)
        yield sessionmaker(engine, expire_on_commit=False)
        engine.dispose()


def _make_account(session: Session) -> str:
    account_id = uuid.uuid4()
    session.add(Account(id=account_id, api_key_hash=uuid.uuid4().hex))
    session.flush()
    return str(account_id)


def test_deposit_commits_and_updates_balances(session_factory: sessionmaker[Session]) -> None:
    with session_factory() as s:
        owner = _make_account(s)
        post_journal(s, deposit(owner, INR, 250_000))
        s.commit()

        acc_id = s.query(LedgerAccount.id).filter_by(
            owner_account_id=uuid.UUID(owner), asset=INR, kind="AVAILABLE").scalar()
        assert acc_id is not None
        balance = s.get(Balance, acc_id)
        assert balance is not None
        assert balance.amount == 250_000


def test_unbalanced_journal_is_rejected_by_trigger(
    session_factory: sessionmaker[Session],
) -> None:
    # I1: two postings on the same asset that do not sum to zero must abort at commit.
    with session_factory() as s:
        owner = _make_account(s)
        avail = get_or_create_ledger_account(s, LedgerRef(owner, INR, LedgerKind.AVAILABLE))
        exch = get_or_create_ledger_account(s, LedgerRef(None, INR, LedgerKind.EXCHANGE))
        je = JournalEntryRow(kind="DEPOSIT", trade_id=None)
        s.add(je)
        s.flush()
        s.add(Posting(journal_id=je.id, ledger_account_id=avail, amount=100))
        s.add(Posting(journal_id=je.id, ledger_account_id=exch, amount=-99))  # off by 1
        with pytest.raises(DBAPIError):
            s.commit()
        s.rollback()


def test_negative_available_balance_is_rejected_by_check(
    session_factory: sessionmaker[Session],
) -> None:
    # I3: reserving more than AVAILABLE drives the balance negative -> CHECK aborts.
    with session_factory() as s:
        owner = _make_account(s)
        post_journal(s, deposit(owner, INR, 10_000))
        s.commit()
    with session_factory() as s:
        with pytest.raises(IntegrityError):
            post_journal(s, reserve(owner, INR, 15_000))  # only 10,000 available
            s.commit()
        s.rollback()
