# =============================================================================
# services/outbox_relay/relay.py  ·  SERVICE 2 of 7: the Outbox Relay
# WHAT: The bridge from Postgres to Kafka. The API only writes commands to the
#       `outbox` table (inside its transaction). This relay polls that table and
#       actually publishes each row to Kafka, then marks it published.
# WHY IT EXISTS: it completes the transactional-outbox pattern. The API never
#       talks to Kafka directly (it can't do a DB+Kafka atomic write), so it
#       writes the intent to the DB and the relay delivers it reliably.
# AT-LEAST-ONCE: a crash between "produced" and "marked" re-publishes; downstream
#       consumers dedupe by event_id, so no harm. FOR UPDATE SKIP LOCKED lets
#       several relay copies share the work without stepping on each other.
# BULLET: #4 (transactional outbox between PostgreSQL and Kafka).
# =============================================================================
"""Outbox relay: publishes unpublished ``outbox`` rows to Kafka (spec §6.2).

Polls ``outbox`` with ``FOR UPDATE SKIP LOCKED`` (so several relays can share the
load), produces each row to Kafka with an idempotent producer, waits for acks,
then marks the rows published. A crash between produce and mark causes a
re-publish; downstream consumers deduplicate by ``event_id``.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime

from confluent_kafka import KafkaError, Message, Producer
from prometheus_client import Gauge
from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from shared.codec import json_dumps
from shared.models import Outbox

BATCH_SIZE = 500

outbox_lag_rows = Gauge("outbox_lag_rows", "Unpublished outbox rows")
outbox_oldest_unpublished_seconds = Gauge(
    "outbox_oldest_unpublished_seconds", "Age of the oldest unpublished outbox row")
outbox_published_total = Gauge("outbox_published_total", "Rows published (running gauge)")


class DeliveryError(RuntimeError):
    pass


def publish_batch(session: Session, producer: Producer) -> int:
    """Publish up to ``BATCH_SIZE`` unpublished rows; return how many. Commits."""
    rows = (session.execute(
        select(Outbox)
        .where(Outbox.published_at.is_(None))
        .order_by(Outbox.id)
        .limit(BATCH_SIZE)
        .with_for_update(skip_locked=True))).scalars().all()
    if not rows:
        session.commit()  # release the (empty) transaction
        return 0

    errors: list[str] = []

    def on_delivery(err: KafkaError | None, _msg: Message) -> None:
        if err is not None:
            errors.append(str(err))

    for row in rows:
        producer.produce(row.topic, key=row.key, value=json_dumps(row.payload),
                         on_delivery=on_delivery)
    producer.flush()
    if errors:
        session.rollback()
        raise DeliveryError(f"{len(errors)} deliveries failed: {errors[0]}")

    now = datetime.now(UTC)
    for row in rows:
        row.published_at = now
    session.commit()
    outbox_published_total.inc(len(rows))
    return len(rows)


def update_lag_metrics(session: Session) -> None:
    lag = session.execute(
        select(func.count()).select_from(Outbox).where(Outbox.published_at.is_(None))
    ).scalar_one()
    outbox_lag_rows.set(lag)
    oldest = session.execute(
        select(func.min(Outbox.created_at)).where(Outbox.published_at.is_(None))
    ).scalar_one()
    if oldest is not None:
        age = (datetime.now(UTC) - oldest).total_seconds()
        outbox_oldest_unpublished_seconds.set(max(0.0, age))
    else:
        outbox_oldest_unpublished_seconds.set(0.0)
    session.commit()


def run(factory: sessionmaker[Session], producer: Producer, *, idle_sleep: float = 0.2) -> None:
    """Run the relay loop forever."""
    while True:
        with factory() as session:
            published = publish_batch(session, producer)
            update_lag_metrics(session)
        if published == 0:
            time.sleep(idle_sleep)
