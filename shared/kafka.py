# =============================================================================
# shared/kafka.py  ·  LAYER: shared infrastructure
# WHAT: Factory functions for correctly-configured Kafka producers/consumers.
#       The defaults encode our safety rules: producers use acks=all +
#       enable.idempotence (no silent message loss or duplication); the engine
#       gets a TRANSACTIONAL producer (exactly-once read-process-write);
#       consumers disable auto-commit and read only committed records.
# WHY CENTRAL: these flags are easy to get subtly wrong, so they live in one
#       place and every service inherits the safe configuration.
# BULLET: #1 (Kafka transport) and #4 (idempotent/transactional delivery).
# =============================================================================
"""Kafka client helpers (confluent-kafka).

Producers use ``acks=all`` and ``enable.idempotence=true`` (spec §5). The engine
uses a *transactional* producer for read-process-write. Consumers disable
auto-commit and read only committed records.
"""

from __future__ import annotations

from typing import Any

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient

from shared.config import settings


def producer_config(
    bootstrap: str | None = None, transactional_id: str | None = None
) -> dict[str, Any]:
    cfg: dict[str, Any] = {
        "bootstrap.servers": bootstrap or settings.kafka_bootstrap_servers,
        "enable.idempotence": True,
        "acks": "all",
    }
    if transactional_id is not None:
        cfg["transactional.id"] = transactional_id
    return cfg


def consumer_config(
    group_id: str,
    bootstrap: str | None = None,
    *,
    auto_offset_reset: str = "earliest",
    read_committed: bool = True,
) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap or settings.kafka_bootstrap_servers,
        "group.id": group_id,
        "enable.auto.commit": False,
        "auto.offset.reset": auto_offset_reset,
        "isolation.level": "read_committed" if read_committed else "read_uncommitted",
    }


def make_producer(bootstrap: str | None = None, transactional_id: str | None = None) -> Producer:
    return Producer(producer_config(bootstrap, transactional_id))


def make_consumer(group_id: str, bootstrap: str | None = None, **kwargs: Any) -> Consumer:
    return Consumer(consumer_config(group_id, bootstrap, **kwargs))


def make_admin(bootstrap: str | None = None) -> AdminClient:
    return AdminClient({"bootstrap.servers": bootstrap or settings.kafka_bootstrap_servers})
