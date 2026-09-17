"""Entrypoint: run the settlement service.

    uv run python -m services.settlement
"""

from __future__ import annotations

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from services.settlement.settlement import SettlementRunner
from shared.config import settings
from shared.kafka import make_consumer, make_producer
from shared.logging import configure_logging
from shared.opsserver import start_ops_server


def main() -> int:
    configure_logging(settings.log_level)
    start_ops_server(settings.prometheus_port)
    engine = create_engine(settings.sync_database_url, pool_pre_ping=True)
    factory = sessionmaker(engine, expire_on_commit=False)
    consumer = make_consumer("settlement", read_committed=True)
    producer = make_producer()  # for the DLQ; TradeSettled goes via the outbox
    runner = SettlementRunner(consumer, producer, factory)
    try:
        runner.run()
    finally:
        runner.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
