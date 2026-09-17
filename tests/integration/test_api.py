"""Integration tests for the Order API (Phase 3 acceptance, spec §6.1).

A real Postgres + Redis (Testcontainers) back the app; the database is migrated
and seeded exactly as production. Covers the happy path, insufficient funds,
idempotent retry, same-key-different-body, and 429 under burst.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass

import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from httpx import ASGITransport, AsyncClient
from sqlalchemy import create_engine, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.orm import sessionmaker
from testcontainers.postgres import PostgresContainer
from testcontainers.redis import RedisContainer

from services.api.app import create_app
from services.api.problems import Problem
from services.api.rate_limit import RateLimiter
from shared.models import Order, Outbox
from shared.redis import make_redis

pytestmark = pytest.mark.integration

ALICE = "demo-alice"


@dataclass
class Api:
    http: AsyncClient
    db: async_sessionmaker[AsyncSession]


def _headers(key: str, idem: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {key}", "Idempotency-Key": idem}


@pytest.fixture(scope="module")
def infra() -> Iterator[tuple[str, str]]:
    with PostgresContainer("postgres:16", driver="psycopg") as pg, RedisContainer("redis:7") as rd:
        sync_url = pg.get_connection_url()
        cfg = Config("alembic.ini")
        cfg.set_main_option("sqlalchemy.url", sync_url)
        command.upgrade(cfg, "head")

        # Seed traders, instruments and deposits (same code path as production).
        from scripts import seed

        engine = create_engine(sync_url)
        with sessionmaker(engine)() as s:
            seed.seed(s)
        engine.dispose()

        async_url = sync_url.replace("+psycopg", "+asyncpg")
        redis_url = f"redis://{rd.get_container_host_ip()}:{rd.get_exposed_port(6379)}/0"
        yield async_url, redis_url


@pytest_asyncio.fixture
async def api(infra: tuple[str, str]) -> AsyncIterator[Api]:
    async_url, redis_url = infra
    engine = create_async_engine(async_url)
    redis = make_redis(redis_url)
    await redis.flushall()  # clean rate-limit buckets between tests
    app = create_app()
    factory = async_sessionmaker(engine, expire_on_commit=False)
    app.state.sessionmaker = factory
    app.state.redis = redis
    app.state.rate_limiter = RateLimiter(redis)
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as http:
        yield Api(http=http, db=factory)
    await redis.aclose()
    await engine.dispose()


async def test_place_order_happy_path(api: Api) -> None:
    body = {"symbol": "INFY", "side": "BUY", "type": "LIMIT", "tif": "GTC",
            "qty": 10, "price": 10000}
    r = await api.http.post("/v1/orders", json=body, headers=_headers(ALICE, uuid.uuid4().hex))
    assert r.status_code == 202, r.json()
    order_id = r.json()["order_id"]
    assert r.json()["status"] == "PENDING"

    async with api.db() as s:
        order = await s.get(Order, uuid.UUID(order_id))
        assert order is not None and order.status == "PENDING"
        outbox = (await s.execute(select(Outbox).where(Outbox.key == "INFY"))).scalars().all()
        assert any(o.payload["payload"]["order_id"] == order_id for o in outbox)


async def test_insufficient_funds_returns_422(api: Api) -> None:
    # 1,000,000 shares at 1,00,000 paise each far exceeds Alice's cash.
    body = {"symbol": "INFY", "side": "BUY", "type": "LIMIT", "tif": "GTC",
            "qty": 1_000_000, "price": 100000}
    r = await api.http.post("/v1/orders", json=body, headers=_headers(ALICE, uuid.uuid4().hex))
    assert r.status_code == 422
    assert r.headers["content-type"].startswith("application/problem+json")
    assert r.json()["title"] == "Insufficient funds"


async def test_idempotent_retry_returns_same_order(api: Api) -> None:
    idem = uuid.uuid4().hex
    body = {"symbol": "TCS", "side": "BUY", "type": "LIMIT", "tif": "GTC",
            "qty": 5, "price": 20000}
    r1 = await api.http.post("/v1/orders", json=body, headers=_headers(ALICE, idem))
    r2 = await api.http.post("/v1/orders", json=body, headers=_headers(ALICE, idem))
    assert r1.status_code == 202 and r2.status_code == 202
    assert r1.json()["order_id"] == r2.json()["order_id"]
    assert r2.headers.get("Idempotent-Replayed") == "true"

    async with api.db() as s:
        orders = (await s.execute(
            select(Order).where(Order.symbol == "TCS", Order.status == "PENDING"))
        ).scalars().all()
        assert sum(1 for o in orders if str(o.id) == r1.json()["order_id"]) == 1


async def test_same_key_different_body_returns_422(api: Api) -> None:
    idem = uuid.uuid4().hex
    base = {"symbol": "SBIN", "side": "BUY", "type": "LIMIT", "tif": "GTC",
            "qty": 5, "price": 20000}
    r1 = await api.http.post("/v1/orders", json=base, headers=_headers(ALICE, idem))
    assert r1.status_code == 202
    r2 = await api.http.post("/v1/orders", json={**base, "qty": 6}, headers=_headers(ALICE, idem))
    assert r2.status_code == 422
    assert r2.json()["title"] == "Idempotency key reused"


async def test_rate_limit_burst_then_429(infra: tuple[str, str]) -> None:
    # Deterministic: drive the real Redis token bucket at a fixed instant so the
    # 100-token burst is allowed and the next requests are refused with 429.
    _, redis_url = infra
    redis = make_redis(redis_url)
    await redis.flushall()
    limiter = RateLimiter(redis)  # 50/s, burst 100
    now_ms = 1_000_000
    allowed = denied = 0
    retry_after: str | None = None
    for _ in range(150):
        try:
            await limiter.check("burst-acct", now_ms)  # same instant, no refill
            allowed += 1
        except Problem as exc:
            assert exc.status == 429
            retry_after = exc.headers.get("Retry-After")
            denied += 1
    await redis.aclose()
    assert allowed == 100  # exactly the burst
    assert denied == 50
    assert retry_after is not None and int(retry_after) >= 1
