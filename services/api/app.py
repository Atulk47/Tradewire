# =============================================================================
# services/api/app.py  ·  SERVICE 1 of 7: the Order API (front door)
# WHAT: The FastAPI app. Wires together auth, rate limiting, request validation,
#       trace-id middleware, the /v1/orders endpoints, /healthz and /metrics.
# PIPELINE: this is where an order ENTERS the system — a REST POST becomes a row
#       in Postgres + an outbox row; from there the relay pushes it to Kafka.
# BULLET: #1 (REST ingestion) and #2 (/metrics) and #4 (idempotency keys).
# =============================================================================
"""The Order API FastAPI application (spec §6.1)."""

from __future__ import annotations

import time
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, Header, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from services.api.deps import (
    get_current_account,
    get_rate_limiter,
    get_redis,
    get_session,
)
from services.api.orders_service import cancel_order, place_order
from services.api.problems import Problem, problem_handler, validation_handler
from services.api.rate_limit import RateLimiter
from services.api.schemas import (
    AssetBalance,
    BalancesResponse,
    OrderList,
    OrderView,
    PlaceOrderRequest,
    PlaceOrderResponse,
)
from shared.config import settings
from shared.db import make_async_engine
from shared.logging import bind_trace_id, clear_context, configure_logging, get_logger
from shared.metrics import CONTENT_TYPE, http_request_seconds, http_requests_total, metrics_bytes
from shared.models import Account, Balance, LedgerAccount, Order
from shared.redis import make_redis

SERVICE = "api"
log = get_logger(SERVICE)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    configure_logging(settings.log_level)
    engine = make_async_engine()
    app.state.sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
    app.state.redis = make_redis()
    app.state.rate_limiter = RateLimiter(app.state.redis)
    log.info("api.started")
    try:
        yield
    finally:
        await app.state.redis.aclose()
        await engine.dispose()


def create_app() -> FastAPI:
    app = FastAPI(title="Tradewire Order API", version="0.1.0", lifespan=lifespan)
    app.add_exception_handler(Problem, problem_handler)
    app.add_exception_handler(RequestValidationError, validation_handler)

    @app.middleware("http")
    async def trace_and_metrics(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        trace_id = request.headers.get("X-Trace-Id") or uuid.uuid4().hex
        request.state.trace_id = trace_id
        bind_trace_id(trace_id, service=SERVICE)
        start = time.perf_counter()
        try:
            response = await call_next(request)
        finally:
            clear_context()
        route = request.scope.get("route")
        template = getattr(route, "path", request.url.path)
        elapsed = time.perf_counter() - start
        http_requests_total.labels(
            SERVICE, request.method, template, str(response.status_code)).inc()
        http_request_seconds.labels(SERVICE, request.method, template).observe(elapsed)
        response.headers["X-Trace-Id"] = trace_id
        return response

    _register_routes(app)
    return app


def _register_routes(app: FastAPI) -> None:
    @app.get("/healthz")
    async def healthz(request: Request) -> dict[str, str]:
        redis: Redis = request.app.state.redis
        await redis.ping()
        async with request.app.state.sessionmaker() as session:
            await session.execute(select(1))
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(metrics_bytes(), media_type=CONTENT_TYPE)

    @app.post("/v1/orders", status_code=202, response_model=PlaceOrderResponse)
    async def post_order(
        req: PlaceOrderRequest,
        request: Request,
        response: Response,
        idempotency_key: str = Header(alias="Idempotency-Key"),
        account: Account = Depends(get_current_account),
        session: AsyncSession = Depends(get_session),
        redis: Redis = Depends(get_redis),
        limiter: RateLimiter = Depends(get_rate_limiter),
    ) -> PlaceOrderResponse:
        await limiter.check(str(account.id), int(time.time() * 1000))
        result, replayed = await place_order(
            session, redis, str(account.id), req, idempotency_key, request.state.trace_id)
        if replayed:
            response.headers["Idempotent-Replayed"] = "true"
        return result

    @app.delete("/v1/orders/{order_id}", status_code=202)
    async def delete_order(
        order_id: str,
        request: Request,
        account: Account = Depends(get_current_account),
        session: AsyncSession = Depends(get_session),
        limiter: RateLimiter = Depends(get_rate_limiter),
    ) -> dict[str, str]:
        await limiter.check(str(account.id), int(time.time() * 1000))
        await cancel_order(session, str(account.id), order_id, request.state.trace_id)
        return {"order_id": order_id, "status": "CANCEL_REQUESTED"}

    @app.get("/v1/orders/{order_id}", response_model=OrderView)
    async def get_order(
        order_id: str,
        account: Account = Depends(get_current_account),
        session: AsyncSession = Depends(get_session),
    ) -> OrderView:
        try:
            oid = uuid.UUID(order_id)
        except ValueError as exc:
            raise Problem(404, "Order not found", f"No order {order_id!r}.") from exc
        order = await session.get(Order, oid)
        if order is None or order.account_id != account.id:
            raise Problem(404, "Order not found", f"No order {order_id!r} for this account.")
        return _order_view(order)

    @app.get("/v1/orders", response_model=OrderList)
    async def list_orders(
        account: Account = Depends(get_current_account),
        session: AsyncSession = Depends(get_session),
        symbol: str | None = Query(default=None),
        status: str | None = Query(default=None),
        cursor: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=200),
    ) -> OrderList:
        stmt = select(Order).where(Order.account_id == account.id)
        if symbol:
            stmt = stmt.where(Order.symbol == symbol)
        if status:
            stmt = stmt.where(Order.status == status)
        if cursor:
            stmt = stmt.where(Order.id > uuid.UUID(cursor))
        stmt = stmt.order_by(Order.id).limit(limit + 1)
        orders = list((await session.execute(stmt)).scalars().all())
        next_cursor = str(orders[limit].id) if len(orders) > limit else None
        return OrderList(orders=[_order_view(o) for o in orders[:limit]], next_cursor=next_cursor)

    @app.get("/v1/accounts/me/balances", response_model=BalancesResponse)
    async def get_balances(
        account: Account = Depends(get_current_account),
        session: AsyncSession = Depends(get_session),
    ) -> BalancesResponse:
        rows = (await session.execute(
            select(LedgerAccount.asset, Balance.kind, Balance.amount)
            .join(Balance, Balance.ledger_account_id == LedgerAccount.id)
            .where(LedgerAccount.owner_account_id == account.id))).all()
        by_asset: dict[str, dict[str, int]] = {}
        for asset, kind, amount in rows:
            slot = by_asset.setdefault(asset, {"available": 0, "held": 0})
            if kind == "AVAILABLE":
                slot["available"] = amount
            elif kind == "HELD":
                slot["held"] = amount
        balances = [AssetBalance(asset=a, available=v["available"], held=v["held"])
                    for a, v in sorted(by_asset.items())]
        return BalancesResponse(account_id=str(account.id), balances=balances)


def _order_view(order: Order) -> OrderView:
    return OrderView(
        order_id=str(order.id), symbol=order.symbol, side=order.side, type=order.order_type,
        tif=order.tif, qty=order.qty, price=order.price, filled_qty=order.filled_qty,
        status=order.status)


app = create_app()
