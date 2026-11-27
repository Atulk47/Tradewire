# =============================================================================
# shared/db.py  ·  LAYER: shared infrastructure
# WHAT: The database plumbing — SQLAlchemy engines and session factories. An
#       ASYNC engine (asyncpg) for the long-running services, and a SYNC engine
#       (psycopg) for one-shot tools (Alembic migrations, the seed script).
# PIPELINE: everything that talks to Postgres gets its session from here.
# BULLET: #3 (the ledger lives in Postgres) and #4 (outbox/idempotency tables).
# =============================================================================
"""SQLAlchemy base, engines and session factories.

Services use the **async** engine (asyncpg). Alembic and the seed script use the
**sync** engine (psycopg), which is simpler for one-shot, transactional tools.
Both point at the same database.
"""

from __future__ import annotations

from collections.abc import AsyncIterator

from sqlalchemy import create_engine
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from shared.config import settings


class Base(DeclarativeBase):
    """Declarative base for all ORM models."""


def make_async_engine(url: str | None = None) -> AsyncEngine:
    return create_async_engine(url or settings.database_url, pool_pre_ping=True)


_async_engine: AsyncEngine | None = None
_async_sessionmaker: async_sessionmaker[AsyncSession] | None = None


def async_session_factory() -> async_sessionmaker[AsyncSession]:
    global _async_engine, _async_sessionmaker
    if _async_sessionmaker is None:
        _async_engine = make_async_engine()
        _async_sessionmaker = async_sessionmaker(_async_engine, expire_on_commit=False)
    return _async_sessionmaker


async def get_session() -> AsyncIterator[AsyncSession]:
    """FastAPI-style dependency yielding an async session."""
    async with async_session_factory()() as session:
        yield session


def make_sync_session(url: str | None = None) -> sessionmaker:  # type: ignore[type-arg]
    """A sync session factory (for the seed script and tests)."""
    engine = create_engine(url or settings.sync_database_url, pool_pre_ping=True)
    return sessionmaker(engine, expire_on_commit=False)
