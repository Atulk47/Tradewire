"""Re-publish a random ~5% of ``trades`` messages (spec §8 chaos).

At-least-once delivery means a trade can arrive twice; this forces the case
deliberately. Downstream must absorb it — settlement deduplicates by
``processed_events`` and the UNIQUE ``trade_id`` (I7) — so after the duplicates are
re-published and settled, every invariant still holds. The script ends by running
the reconciler and the replay check.

    uv run python chaos/duplicate_trades.py
"""

from __future__ import annotations

import os
import pathlib
import random
import sys
import time

# Put the repo root on the path so `shared`/`scripts` import when run as a file.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))

from scripts.replay import read_all
from shared.codec import json_dumps
from shared.kafka import make_consumer, make_producer
from shared.wire import TOPIC_TRADES

# Fraction of trades to re-publish (override with CHAOS_DUP_FRACTION, e.g. 1.0).
DUP_FRACTION = float(os.environ.get("CHAOS_DUP_FRACTION", "0.05"))


def main() -> int:
    consumer = make_consumer(f"dup-trades-{int(time.time())}", read_committed=True)
    try:
        events = read_all(consumer, [TOPIC_TRADES])
        trades = [e for e in events if e["event_type"] == "TradeExecuted"]
    finally:
        consumer.close()

    rng = random.Random()
    duplicates = [t for t in trades if rng.random() < DUP_FRACTION]
    producer = make_producer()
    for env in duplicates:
        producer.produce(TOPIC_TRADES, key=env["symbol"], value=json_dumps(env))
    producer.flush()
    print(f"[chaos] re-published {len(duplicates)} of {len(trades)} trades as duplicates")

    print("[chaos] letting settlement deduplicate...")
    time.sleep(8)
    return _verify()


def _verify() -> int:
    """Run the reconciler and the replay check in-process (cross-platform)."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    from scripts import replay as replay_mod
    from services.reconciler.reconciler import run_once
    from shared.config import settings

    with sessionmaker(create_engine(settings.sync_database_url))() as session:
        report = run_once(session)
    print(f"[verify] reconciler: {report.summary()}")
    if not report.passed:
        return 1
    if replay_mod.main(["--verify"]) != 0:
        print("!! CHAOS FAILED: replay does not match the live log")
        return 1
    print("OK: all invariants hold after duplicate delivery")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
