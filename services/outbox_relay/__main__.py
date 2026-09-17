"""Entrypoint: run the outbox relay.

    uv run python -m services.outbox_relay
"""

from __future__ import annotations

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from services.outbox_relay.relay import run
from shared.config import settings
from shared.kafka import make_producer
from shared.logging import configure_logging, get_logger
from shared.opsserver import start_ops_server


def main() -> int:
    configure_logging(settings.log_level)
    log = get_logger("outbox_relay")
    start_ops_server(settings.prometheus_port)
    engine = create_engine(settings.sync_database_url, pool_pre_ping=True)
    factory = sessionmaker(engine, expire_on_commit=False)
    producer = make_producer()
    log.info("outbox_relay.started", bootstrap=settings.kafka_bootstrap_servers)
    run(factory, producer)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
