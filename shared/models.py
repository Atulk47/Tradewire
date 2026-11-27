# =============================================================================
# shared/models.py  ·  LAYER: shared infrastructure (the DB schema in Python)
# WHAT: Every table as a SQLAlchemy model, grouped by role:
#       - write-side safety: idempotency_keys, holds, outbox
#       - the ledger: ledger_accounts, journal_entries, postings, balances
#       - projections (rebuildable views): orders, balances
#       - operational: processed_events (dedup), engine_snapshots
# KEY: invariants are enforced in the DATABASE, not just app code — I1 (zero-sum
#       trigger) and I3 (no negative balance CHECK) are declared with the schema.
# BULLET: #3 (ledger + DB constraints) and #4 (outbox + idempotency + snapshots).
# =============================================================================
"""SQLAlchemy models for the full schema (spec §5).

Grouped by role: write-side safety (idempotency, holds, outbox), the ledger
(ledger_accounts, journal_entries, postings, balances), projections (orders,
balances), and operational tables (processed_events, engine_snapshots).

Two database rules are enforced here and in the initial migration:

* **I1** — postings in a journal entry sum to zero per asset (a deferred
  constraint trigger, added in the migration).
* **I3** — no AVAILABLE/HELD balance is ever negative (a CHECK on ``balances``);
  ``holds.amount_remaining`` is likewise non-negative.
"""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Identity,
    Index,
    Integer,
    String,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column
from sqlalchemy.types import LargeBinary, Uuid

from shared.db import Base

# Kinds of ledger account (mirrors core.ledger.LedgerKind).
_KINDS = "('AVAILABLE', 'HELD', 'EXCHANGE')"


class Account(Base):
    __tablename__ = "accounts"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    api_key_hash: Mapped[str] = mapped_column(String(64), unique=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Instrument(Base):
    __tablename__ = "instruments"

    symbol: Mapped[str] = mapped_column(String(16), primary_key=True)
    tick_size: Mapped[int] = mapped_column(Integer, default=5)
    active: Mapped[bool] = mapped_column(Boolean, default=True)


class IdempotencyKey(Base):
    __tablename__ = "idempotency_keys"

    account_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey("accounts.id"), primary_key=True)
    key: Mapped[str] = mapped_column(String(128), primary_key=True)
    request_hash: Mapped[str] = mapped_column(String(64))
    response_json: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Order(Base):
    __tablename__ = "orders"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    account_id: Mapped[uuid.UUID] = mapped_column(Uuid, ForeignKey("accounts.id"), index=True)
    symbol: Mapped[str] = mapped_column(String(16), ForeignKey("instruments.symbol"), index=True)
    side: Mapped[str] = mapped_column(String(4))
    order_type: Mapped[str] = mapped_column("order_type", String(8))
    tif: Mapped[str] = mapped_column(String(4))
    price: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    qty: Mapped[int] = mapped_column(BigInteger)
    filled_qty: Mapped[int] = mapped_column(BigInteger, default=0)
    status: Mapped[str] = mapped_column(String(20), index=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), onupdate=func.now())


class Hold(Base):
    __tablename__ = "holds"
    __table_args__ = (CheckConstraint("amount_remaining >= 0", name="ck_holds_nonneg"),)

    order_id: Mapped[uuid.UUID] = mapped_column(Uuid, ForeignKey("orders.id"), primary_key=True)
    account_id: Mapped[uuid.UUID] = mapped_column(Uuid, ForeignKey("accounts.id"), index=True)
    asset: Mapped[str] = mapped_column(String(16))
    amount_remaining: Mapped[int] = mapped_column(BigInteger)


class Outbox(Base):
    __tablename__ = "outbox"
    __table_args__ = (
        Index("ix_outbox_unpublished", "id", postgresql_where="published_at IS NULL"),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    topic: Mapped[str] = mapped_column(String(64))
    key: Mapped[str] = mapped_column(String(64))
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class LedgerAccount(Base):
    __tablename__ = "ledger_accounts"
    __table_args__ = (
        CheckConstraint(f"kind IN {_KINDS}", name="ck_ledger_kind"),
        UniqueConstraint("owner_account_id", "asset", "kind", name="uq_ledger_owner_asset_kind"),
        # Exactly one EXCHANGE funding account per asset (owner is NULL there).
        Index("uq_exchange_per_asset", "asset", unique=True,
              postgresql_where="kind = 'EXCHANGE'"),
    )

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    owner_account_id: Mapped[uuid.UUID | None] = mapped_column(
        Uuid, ForeignKey("accounts.id"), nullable=True, index=True)
    asset: Mapped[str] = mapped_column(String(16))
    kind: Mapped[str] = mapped_column(String(10))


class JournalEntry(Base):
    __tablename__ = "journal_entries"

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    trade_id: Mapped[str | None] = mapped_column(String(32), unique=True, nullable=True)
    kind: Mapped[str] = mapped_column(String(24))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class Posting(Base):
    __tablename__ = "postings"

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    journal_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("journal_entries.id"), index=True)
    ledger_account_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("ledger_accounts.id"), index=True)
    amount: Mapped[int] = mapped_column(BigInteger)


class Balance(Base):
    __tablename__ = "balances"
    __table_args__ = (
        CheckConstraint("kind = 'EXCHANGE' OR amount >= 0", name="ck_balance_nonneg"),
    )

    ledger_account_id: Mapped[int] = mapped_column(
        BigInteger, ForeignKey("ledger_accounts.id"), primary_key=True)
    kind: Mapped[str] = mapped_column(String(10))
    amount: Mapped[int] = mapped_column(BigInteger, default=0)


class ProcessedEvent(Base):
    __tablename__ = "processed_events"

    consumer: Mapped[str] = mapped_column(String(32), primary_key=True)
    event_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now())


class EngineSnapshot(Base):
    __tablename__ = "engine_snapshots"

    symbol: Mapped[str] = mapped_column(String(16), primary_key=True)
    sequence: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    kafka_partition: Mapped[int] = mapped_column(Integer)
    kafka_offset: Mapped[int] = mapped_column(BigInteger)
    blob: Mapped[bytes] = mapped_column(LargeBinary)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
