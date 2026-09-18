"""Entrypoint: run the matching-engine service.

    uv run python -m services.engine
"""

from __future__ import annotations

import os
import socket

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from services.engine.engine_runner import EngineRunner
from shared.config import settings
from shared.kafka import make_consumer, make_producer
from shared.logging import configure_logging
from shared.opsserver import start_ops_server


def main() -> int:
    configure_logging(settings.log_level)
    start_ops_server(settings.prometheus_port)
    # A stable transactional id per instance keeps EOS working across restarts.
    txn_id = os.environ.get("ENGINE_TXN_ID", f"engine-{socket.gethostname()}")
    consumer = make_consumer("engine", read_committed=True)
    producer = make_producer(transactional_id=txn_id)
    db = create_engine(settings.sync_database_url, pool_pre_ping=True)
    factory = sessionmaker(db, expire_on_commit=False)
    runner = EngineRunner(consumer, producer, factory=factory)
    try:
        runner.run()
    finally:
        runner.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
