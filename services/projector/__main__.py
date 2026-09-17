"""Entrypoint: run the order status projector.

    uv run python -m services.projector
"""

from __future__ import annotations

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from services.projector.projector import ProjectorRunner
from shared.config import settings
from shared.kafka import make_consumer
from shared.logging import configure_logging
from shared.opsserver import start_ops_server


def main() -> int:
    configure_logging(settings.log_level)
    start_ops_server(settings.prometheus_port)
    engine = create_engine(settings.sync_database_url, pool_pre_ping=True)
    factory = sessionmaker(engine, expire_on_commit=False)
    consumer = make_consumer("projector", read_committed=True)
    runner = ProjectorRunner(consumer, factory)
    try:
        runner.run()
    finally:
        runner.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
