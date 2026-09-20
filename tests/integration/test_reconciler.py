"""Phase 8: the reconciler passes on healthy data and catches injected violations.

Postgres only (Testcontainers). Seed the database (balanced deposits), confirm every
invariant holds, then corrupt a row and confirm the matching check fails.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from types import SimpleNamespace

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from scripts import seed
from services.reconciler.reconciler import run_once
from shared.models import Order

pytestmark = pytest.mark.integration

ALICE = uuid.UUID("00000000-0000-0000-0000-000000000a11")


@pytest.fixture()
def db() -> Iterator[SimpleNamespace]:
    from testcontainers.postgres import PostgresContainer
    with PostgresContainer("postgres:16", driver="psycopg") as pg:
        sync_url = pg.get_connection_url()
        cfg = Config("alembic.ini")
        cfg.set_main_option("sqlalchemy.url", sync_url)
        command.upgrade(cfg, "head")
        engine = create_engine(sync_url)
        with sessionmaker(engine)() as s:
            seed.seed(s)
        yield SimpleNamespace(factory=sessionmaker(engine))


def test_seeded_database_passes_every_invariant(db: SimpleNamespace) -> None:
    with db.factory() as session:
        report = run_once(session)
    assert report.passed, report.summary()
    assert report.violations == {}


def test_reconciler_catches_overfilled_order(db: SimpleNamespace) -> None:
    # I6: filled_qty must never exceed qty.
    with db.factory() as session:
        session.add(Order(
            id=uuid.uuid4(), account_id=ALICE, symbol="INFY", side="BUY",
            order_type="LIMIT", tif="GTC", price=10000, qty=5, filled_qty=9, status="FILLED"))
        session.commit()
    with db.factory() as session:
        report = run_once(session)
    assert not report.passed
    assert "I6" in report.violations


def test_reconciler_catches_balance_mismatch(db: SimpleNamespace) -> None:
    # Inflate a trader's AVAILABLE cash without a matching posting. Stays >= 0 (so the
    # DB CHECK allows it) but breaks I4 (balance != postings) and I2 (supply no longer
    # nets to zero). Exactly the kind of drift the reconciler exists to catch.
    with db.factory() as session:
        session.execute(text("""
            UPDATE balances SET amount = amount + 5000
            WHERE ledger_account_id = (
              SELECT id FROM ledger_accounts
              WHERE owner_account_id = :a AND asset = 'INR' AND kind = 'AVAILABLE')
        """), {"a": ALICE})
        session.commit()
    with db.factory() as session:
        report = run_once(session)
    assert not report.passed
    assert "I4" in report.violations  # balance no longer equals its postings
    assert "I2" in report.violations  # INR supply no longer nets to zero
