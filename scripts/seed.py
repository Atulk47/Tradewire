# =============================================================================
# scripts/seed.py  ·  operational script (run once to set up demo data)
# WHAT: Creates demo traders (alice/bob/carol), instruments, and opening cash +
#       share deposits so there's something to trade with. Deposits go through
#       the SAME pure ledger builder + repository that settlement uses, so the
#       ledger balances from the very first row and the I1/I3 guards are exercised.
# =============================================================================
"""Seed the database with demo traders, instruments and opening deposits.

    uv run python -m scripts.seed            # seed if empty
    uv run python -m scripts.seed --reset    # wipe data tables, then seed

Deposits credit each trader's AVAILABLE and debit the shared EXCHANGE funding
account (spec §5), so the ledger balances from day one. Every deposit goes
through the pure ledger builder and the shared repository, so the same code path
(and the same I1/I3 database guards) that settlement uses is exercised here.
"""

from __future__ import annotations

import argparse
import hashlib
import sys
import uuid

from sqlalchemy import text
from sqlalchemy.orm import Session

from core.ledger import INR, deposit
from shared.db import make_sync_session
from shared.ledger_repo import post_journal
from shared.models import Account, Instrument

SYMBOLS = ["INFY", "TCS", "HDFCBANK", "RELIANCE", "ICICIBANK", "SBIN"]
TICK_SIZE = 5

# Fixed ids and demo API keys so Phase 3 and the demo are reproducible.
TRADERS = [
    (uuid.UUID("00000000-0000-0000-0000-000000000a11"), "demo-alice"),
    (uuid.UUID("00000000-0000-0000-0000-000000000b0b"), "demo-bob"),
    (uuid.UUID("00000000-0000-0000-0000-0000000ca901"), "demo-carol"),
]
NAMES = {TRADERS[0][0]: "alice", TRADERS[1][0]: "bob", TRADERS[2][0]: "carol"}

OPENING_CASH_PAISE = 100_000_000  # ₹10,00,000
OPENING_SHARES = 1_000            # per symbol

# Tables to wipe on --reset (children before parents; CASCADE covers the rest).
_DATA_TABLES = [
    "postings", "balances", "journal_entries", "ledger_accounts",
    "holds", "orders", "idempotency_keys", "outbox", "processed_events",
    "engine_snapshots", "instruments", "accounts",
]


def api_key_hash(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def reset(session: Session) -> None:
    session.execute(text(f"TRUNCATE {', '.join(_DATA_TABLES)} RESTART IDENTITY CASCADE;"))
    session.commit()


def seed(session: Session) -> None:
    for symbol in SYMBOLS:
        session.add(Instrument(symbol=symbol, tick_size=TICK_SIZE, active=True))
    for account_id, key in TRADERS:
        session.add(Account(id=account_id, api_key_hash=api_key_hash(key)))
    session.flush()

    for account_id, _ in TRADERS:
        owner = str(account_id)
        post_journal(session, deposit(owner, INR, OPENING_CASH_PAISE))
        for symbol in SYMBOLS:
            post_journal(session, deposit(owner, symbol, OPENING_SHARES))
    session.commit()


def already_seeded(session: Session) -> bool:
    return session.query(Account).first() is not None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reset", action="store_true", help="wipe data tables first")
    args = parser.parse_args(argv)

    factory = make_sync_session()
    with factory() as session:
        if args.reset:
            reset(session)
        elif already_seeded(session):
            print("Already seeded (use --reset to re-seed). Nothing to do.")
            return 0
        seed(session)

    print(f"Seeded {len(TRADERS)} traders and {len(SYMBOLS)} instruments.")
    print(f"Each trader funded with Rs {OPENING_CASH_PAISE // 100:,} and "
          f"{OPENING_SHARES:,} shares of every symbol.")
    print("Demo API keys:")
    for account_id, key in TRADERS:
        print(f"  {NAMES[account_id]:6s}  key={key!r:15s}  account_id={account_id}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
