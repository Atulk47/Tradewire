# =============================================================================
# services/projector/projector.py  ·  SERVICE 4 of 7: the Order Projector
# WHAT: Reads orders.events and updates the `orders` table (status, filled_qty)
#       so the API's "GET my orders" reflects what the engine did. A classic
#       read-model/projection in event sourcing: the events are truth, this table
#       is just a convenient view rebuilt from them.
# IDEMPOTENT: each event sets ABSOLUTE values (not deltas), and the Kafka offset
#       is committed only after the DB commit — so re-delivering an event is
#       harmless (at-least-once delivery + idempotent write).
# BULLET: #4 (idempotent consumers).
# =============================================================================
"""Order status projector (spec §6.3, Phase 4 deliverable).

Consumes ``orders.events`` and keeps the ``orders`` projection (status,
filled_qty) up to date so the API's read endpoints reflect matching. Events on a
symbol arrive in order, and every update sets absolute values, so the handler is
idempotent: the offset is committed only after the database commit (at-least-once
delivery + idempotent write).
"""

from __future__ import annotations

import time
import uuid
from typing import Any

from confluent_kafka import Consumer
from prometheus_client import Counter
from sqlalchemy.orm import Session, sessionmaker

from shared.codec import json_loads
from shared.logging import get_logger
from shared.models import Order
from shared.wire import TOPIC_EVENTS

log = get_logger("projector")
projector_events_total = Counter("projector_events_total", "orders.events applied", ["type"])

# Event type -> the status it puts the order into (None = leave status as is).
_STATUS = {
    "OrderAccepted": "OPEN",
    "OrderRejected": "REJECTED",
    "OrderPartiallyFilled": "PARTIALLY_FILLED",
    "OrderFilled": "FILLED",
    "OrderCancelled": "CANCELLED",
}


def apply_event(session: Session, envelope: dict[str, Any]) -> None:
    """Update the orders projection for one event. Does not commit."""
    etype = envelope["event_type"]
    payload = envelope["payload"]
    order = session.get(Order, uuid.UUID(payload["order_id"]))
    if order is None:
        return  # unknown order (e.g. a maker cancelled by STP that we don't track here)
    status = _STATUS.get(etype)
    if status is not None:
        order.status = status
    if "filled_qty" in payload:
        order.filled_qty = payload["filled_qty"]


class ProjectorRunner:
    def __init__(self, consumer: Consumer, factory: sessionmaker[Session],
                 *, poll_timeout: float = 1.0) -> None:
        self._consumer = consumer
        self._factory = factory
        self._poll_timeout = poll_timeout

    def setup(self) -> None:
        self._consumer.subscribe([TOPIC_EVENTS])

    def process_one(self) -> int:
        msg = self._consumer.poll(self._poll_timeout)
        if msg is None:
            return 0
        if msg.error() is not None:
            log.warning("projector.consume_error", error=str(msg.error()))
            return 0
        value = msg.value()
        if value is None:
            return 0
        envelope = json_loads(value)
        with self._factory() as session:
            apply_event(session, envelope)
            session.commit()
        self._consumer.commit(message=msg, asynchronous=False)  # only after the DB commit
        projector_events_total.labels(envelope["event_type"]).inc()
        return 1

    def run(self) -> None:
        self.setup()
        log.info("projector.started")
        while True:
            if self.process_one() == 0:
                time.sleep(0.01)

    def close(self) -> None:
        self._consumer.close()
