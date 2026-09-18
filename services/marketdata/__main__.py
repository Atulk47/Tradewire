"""Entrypoint: run the market-data consumer and the WebSocket/REST app together.

    uv run python -m services.marketdata

The consumer (Kafka -> Redis views) runs in a background thread; uvicorn serves the
async app (REST snapshots + /ws) on the main thread.
"""

from __future__ import annotations

import os
import threading

import redis as redis_sync
import uvicorn
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from services.marketdata.consumer import MarketDataConsumer
from shared.config import settings
from shared.kafka import make_consumer
from shared.logging import configure_logging, get_logger

log = get_logger("marketdata")


def _run_consumer() -> None:
    try:
        consumer = make_consumer("marketdata", read_committed=True)
        redis = redis_sync.Redis.from_url(settings.redis_url, decode_responses=True)
        factory = sessionmaker(create_engine(settings.sync_database_url, pool_pre_ping=True))
        MarketDataConsumer(consumer, redis, factory).run()
    except Exception as exc:  # e.g. a transient DB/Kafka error at startup
        # The consumer is the point of this service; if it dies, exit so the
        # container restarts (deps will be ready by then) rather than serving a
        # frozen cache from a live-looking uvicorn.
        log.error("marketdata.consumer_crashed", error=str(exc))
        os._exit(1)


def main() -> int:
    configure_logging(settings.log_level)
    thread = threading.Thread(target=_run_consumer, name="md-consumer", daemon=True)
    thread.start()
    log.info("marketdata.serving", port=settings.marketdata_port)
    uvicorn.run("services.marketdata.app:app", host="0.0.0.0",
                port=settings.marketdata_port, log_level=settings.log_level.lower())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
