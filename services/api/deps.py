# =============================================================================
# services/api/deps.py  ·  SERVICE 1 (API)
# WHAT: FastAPI "dependencies" — the reusable per-request wiring that endpoints
#       ask for: a DB session, a Redis client, the rate limiter, and auth
#       (Bearer API key, compared by SHA-256 hash, never stored in plaintext).
# =============================================================================
"""FastAPI dependencies: database session, Redis, rate limiter, and auth."""

from __future__ import annotations

import hashlib
from collections.abc import AsyncIterator

from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from services.api.problems import Problem
from services.api.rate_limit import RateLimiter
from shared.models import Account

_bearer = HTTPBearer(auto_error=False)


async def get_session(request: Request) -> AsyncIterator[AsyncSession]:
    factory = request.app.state.sessionmaker
    async with factory() as session:
        yield session


def get_redis(request: Request) -> Redis:
    redis: Redis = request.app.state.redis
    return redis


def get_rate_limiter(request: Request) -> RateLimiter:
    limiter: RateLimiter = request.app.state.rate_limiter
    return limiter


async def get_current_account(
    credentials: HTTPAuthorizationCredentials | None = Depends(_bearer),
    session: AsyncSession = Depends(get_session),
) -> Account:
    if credentials is None or not credentials.credentials:
        raise Problem(401, "Unauthorized", "Missing bearer token",
                      headers={"WWW-Authenticate": "Bearer"})
    key_hash = hashlib.sha256(credentials.credentials.encode()).hexdigest()
    account = (
        await session.execute(select(Account).where(Account.api_key_hash == key_hash))
    ).scalar_one_or_none()
    if account is None:
        raise Problem(401, "Unauthorized", "Invalid API key",
                      headers={"WWW-Authenticate": "Bearer"})
    return account
