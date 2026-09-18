"""Phase 7: the WebSocket fans a published market-data message out to a subscriber.

Runs the market-data app under a real uvicorn server (against a Testcontainers
Redis). A client connects to ``/ws``, subscribes to a symbol, and a message
published to that symbol's ``md:{symbol}`` channel arrives over the socket — the
mechanism behind two browser tabs updating live.
"""

from __future__ import annotations

import asyncio
import json
import threading
import time
from collections.abc import Iterator

import pytest
import redis as redis_sync
import uvicorn
import websockets
from testcontainers.redis import RedisContainer

from services.marketdata import views
from shared.config import settings

pytestmark = pytest.mark.integration

PORT = 8123


@pytest.fixture()
def redis_url() -> Iterator[str]:
    with RedisContainer("redis:7") as rd:
        url = f"redis://{rd.get_container_host_ip()}:{rd.get_exposed_port(6379)}/0"
        old = settings.redis_url
        settings.redis_url = url
        try:
            yield url
        finally:
            settings.redis_url = old


def test_ws_delivers_published_book_update(redis_url: str) -> None:
    from services.marketdata.app import create_app

    server = uvicorn.Server(uvicorn.Config(create_app(), host="127.0.0.1", port=PORT,
                                           log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    for _ in range(100):
        if server.started:
            break
        time.sleep(0.1)
    assert server.started, "uvicorn did not start"

    publisher = redis_sync.Redis.from_url(redis_url, decode_responses=True)
    payload = {"type": "book", "symbol": "INFY", "seq": 7,
               "data": {"bids": [[9900, 5]], "asks": [[10100, 7]]}}

    async def run() -> dict[str, object]:
        async with websockets.connect(f"ws://127.0.0.1:{PORT}/ws") as ws:
            await ws.send(json.dumps({"action": "subscribe", "symbol": "INFY"}))
            await asyncio.sleep(1.0)  # let the server-side subscription attach
            for _ in range(10):
                if publisher.publish(views.channel("INFY"), json.dumps(payload)) > 0:
                    break
                await asyncio.sleep(0.3)
            raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
            return json.loads(raw)

    try:
        received = asyncio.run(run())
    finally:
        server.should_exit = True
        thread.join(timeout=5)

    assert received["type"] == "book" and received["seq"] == 7
    assert received["data"]["asks"] == [[10100, 7]]  # type: ignore[index]
