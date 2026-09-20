"""Entrypoint: run the reconciler.

    uv run python -m services.reconciler          # loop every 30s (a service)
    uv run python -m services.reconciler --once    # one pass; exit 1 if any check fails
"""

from __future__ import annotations

import argparse

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from services.reconciler.reconciler import run_forever, run_once
from shared.config import settings
from shared.logging import configure_logging
from shared.opsserver import start_ops_server


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true",
                        help="run a single pass and exit non-zero if any invariant fails")
    args = parser.parse_args(argv)

    configure_logging(settings.log_level)
    engine = create_engine(settings.sync_database_url, pool_pre_ping=True)
    factory = sessionmaker(engine)

    if args.once:
        with factory() as session:
            report = run_once(session)
        print(f"reconcile: {report.summary()}")
        return 0 if report.passed else 1

    start_ops_server(settings.prometheus_port)
    run_forever(factory)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
