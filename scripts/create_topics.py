# =============================================================================
# scripts/create_topics.py  ·  operational script (one-time Kafka setup)
# WHAT: Creates the four Kafka topics (orders.commands, orders.events, trades,
#       settlement.events), each partitioned by symbol. Idempotent — existing
#       topics are left alone — so it's safe to run on every startup.
# BULLET: #1 (symbol-partitioned topics preserve per-symbol ordering).
# =============================================================================
"""Create the Kafka topics (spec §5).

    uv run python -m scripts.create_topics

Idempotent: topics that already exist are left alone. Reused by integration
tests via :func:`create_topics`.
"""

from __future__ import annotations

import sys

from confluent_kafka.admin import AdminClient, NewTopic  # type: ignore[attr-defined]

from shared.kafka import make_admin

INFINITE = "-1"
SEVEN_DAYS_MS = str(7 * 24 * 60 * 60 * 1000)
THIRTY_DAYS_MS = str(30 * 24 * 60 * 60 * 1000)

# (name, partitions, retention.ms)
TOPICS: list[tuple[str, int, str]] = [
    ("orders.commands", 6, INFINITE),
    ("orders.events", 6, INFINITE),
    ("trades", 6, INFINITE),
    ("settlement.events", 6, SEVEN_DAYS_MS),
    # Dead-letter queues: one partition, 30-day retention.
    ("orders.commands.dlq", 1, THIRTY_DAYS_MS),
    ("orders.events.dlq", 1, THIRTY_DAYS_MS),
    ("trades.dlq", 1, THIRTY_DAYS_MS),
    ("settlement.events.dlq", 1, THIRTY_DAYS_MS),
]


def create_topics(admin: AdminClient) -> list[str]:
    """Create any missing topics; return the names that were created."""
    existing = set(admin.list_topics(timeout=10).topics)
    to_create = [
        NewTopic(name, num_partitions=parts, replication_factor=1,
                 config={"retention.ms": retention, "cleanup.policy": "delete"})
        for name, parts, retention in TOPICS
        if name not in existing
    ]
    if not to_create:
        return []
    futures = admin.create_topics(to_create)
    created: list[str] = []
    for name, future in futures.items():
        future.result()  # raises on failure
        created.append(name)
    return created


def main() -> int:
    admin = make_admin()
    created = create_topics(admin)
    if created:
        print("Created topics:", ", ".join(sorted(created)))
    else:
        print("All topics already exist.")
    all_topics = admin.list_topics(timeout=10).topics
    for name, _, _ in TOPICS:
        meta = all_topics.get(name)
        parts = len(meta.partitions) if meta else 0
        print(f"  {name:24s} partitions={parts}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
