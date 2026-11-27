# =============================================================================
# services/marketdata/app.py  ·  SERVICE 6 of 7: Market Data (reader/serving half)
# WHAT: The browser-facing side. REST endpoints return the current Redis view (for
#       the initial page load / gap refetch); the /ws WebSocket subscribes a
#       client to a symbol's public channel and, after API-key auth, its private
#       balance channel — then streams every update pushed via Redis pub/sub.
# BACKPRESSURE: each connection has a bounded queue; a client too slow to keep up
#       is dropped (close code 1013) so one slow browser can't stall the server.
# BULLET: #2 (WebSocket fan-out of live market data).
# =============================================================================
"""Market-data web app: REST snapshots + a WebSocket fan-out (spec §6.5).

REST endpoints return the current Redis view (used for the initial load and to
refetch after a detected sequence gap). ``/ws`` lets a client subscribe to a
symbol's ``md:{symbol}`` channel (book, trades, candles) and, after authenticating
with an API key, its private ``md:acct:{id}`` channel (balance nudges). Each server
instance keeps its own Redis pub/sub, so any number of instances can serve clients.
A per-connection queue bounds slow consumers; on overflow the socket is closed with
code 1013.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from typing import Any

from fastapi import FastAPI, Response, WebSocket, WebSocketDisconnect
from prometheus_client import Gauge
from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker

from services.marketdata import views
from shared.config import settings
from shared.db import make_async_engine
from shared.logging import configure_logging, get_logger
from shared.metrics import CONTENT_TYPE, metrics_bytes
from shared.models import Account
from shared.redis import make_redis

log = get_logger("marketdata")
WS_SLOW_CONSUMER = 1013
ws_connections = Gauge("ws_connections", "Active WebSocket connections")


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    configure_logging(settings.log_level)
    engine = make_async_engine()
    app.state.sessionmaker = async_sessionmaker(engine, expire_on_commit=False)
    app.state.redis = make_redis()
    log.info("marketdata_app.started")
    try:
        yield
    finally:
        await app.state.redis.aclose()
        await engine.dispose()


def create_app() -> FastAPI:
    app = FastAPI(title="Tradewire Market Data", version="0.1.0", lifespan=lifespan)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        await app.state.redis.ping()
        return {"status": "ok"}

    @app.get("/metrics")
    async def metrics() -> Response:
        return Response(metrics_bytes(), media_type=CONTENT_TYPE)

    @app.get("/v1/marketdata/{symbol}/book")
    async def get_book(symbol: str) -> dict[str, list[list[int]]]:
        return await views.read_book(app.state.redis, symbol)

    @app.get("/v1/marketdata/{symbol}/trades")
    async def get_trades(symbol: str) -> list[dict[str, Any]]:
        return await views.read_trades(app.state.redis, symbol)

    @app.get("/v1/marketdata/{symbol}/candles")
    async def get_candles(symbol: str) -> list[dict[str, Any]]:
        return await views.read_candles(app.state.redis, symbol)

    @app.websocket("/ws")
    async def ws(websocket: WebSocket) -> None:
        await _serve_ws(app, websocket)

    return app


async def _resolve_account(app: FastAPI, api_key: str) -> str | None:
    key_hash = hashlib.sha256(api_key.encode()).hexdigest()
    async with app.state.sessionmaker() as session:
        account = (await session.execute(
            select(Account).where(Account.api_key_hash == key_hash))).scalar_one_or_none()
    return str(account.id) if account is not None else None


async def _serve_ws(app: FastAPI, websocket: WebSocket) -> None:
    await websocket.accept()
    ws_connections.inc()
    redis: Redis = app.state.redis
    pubsub = redis.pubsub(ignore_subscribe_messages=True)
    queue: asyncio.Queue[str] = asyncio.Queue(maxsize=settings.ws_max_queue)
    subscribed: set[str] = set()
    stop = asyncio.Event()
    overflow = False

    async def pump() -> None:  # Redis pub/sub -> bounded queue
        nonlocal overflow
        while not stop.is_set():
            if not pubsub.subscribed:  # get_message errors before the first subscribe
                await asyncio.sleep(0.05)
                continue
            message = await pubsub.get_message(timeout=1.0)
            if message is not None and message.get("type") == "message":
                try:
                    queue.put_nowait(message["data"])
                except asyncio.QueueFull:
                    overflow = True
                    stop.set()
                    return

    async def send() -> None:  # queue -> client
        while not stop.is_set():
            try:
                data = await asyncio.wait_for(queue.get(), timeout=1.0)
            except TimeoutError:
                continue
            await websocket.send_text(data)

    async def recv() -> None:  # client -> subscription control
        while not stop.is_set():
            cmd = json.loads(await websocket.receive_text())
            action, symbol = cmd.get("action"), cmd.get("symbol")
            if action == "subscribe" and symbol:
                ch = views.channel(symbol)
                if ch not in subscribed:
                    await pubsub.subscribe(ch)
                    subscribed.add(ch)
            elif action == "unsubscribe" and symbol:
                ch = views.channel(symbol)
                if ch in subscribed:
                    await pubsub.unsubscribe(ch)
                    subscribed.discard(ch)
            elif action == "auth" and cmd.get("api_key"):
                account_id = await _resolve_account(app, cmd["api_key"])
                if account_id is not None:
                    await pubsub.subscribe(views.acct_channel(account_id))

    tasks = [asyncio.create_task(t()) for t in (pump, send, recv)]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    except WebSocketDisconnect:
        pass
    finally:
        stop.set()
        for task in tasks:
            task.cancel()
        await pubsub.aclose()  # type: ignore[no-untyped-call]
        ws_connections.dec()
        if overflow:
            with suppress(Exception):
                await websocket.close(code=WS_SLOW_CONSUMER)


app = create_app()
