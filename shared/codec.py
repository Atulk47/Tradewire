# =============================================================================
# shared/codec.py  ·  LAYER: shared infrastructure
# WHAT: The translator between the wire (JSON bytes on Kafka) and the domain
#       (Python dataclasses from core/). `parse_command` decodes an incoming
#       command; `serialize_event`/`event_envelope` encode an outgoing event.
# WHY SEPARATE FROM core/: core/ stays pure and framework-free; all the messy
#       JSON/encoding lives here at the boundary.
# BULLET: #1 (orders flow through Kafka as these envelopes).
# =============================================================================
"""JSON (de)serialization between Kafka envelopes and domain objects.

The engine consumes command envelopes (``parse_command``) and produces event
envelopes (``serialize_event``). The envelope shape is defined in
:mod:`shared.wire`.
"""

from __future__ import annotations

import dataclasses
import json
from typing import Any

from core.events import Event, EventType
from core.orders import CancelCommand, OrderType, Side, SubmitCommand, TimeInForce
from shared.wire import SCHEMA_VERSION, TOPIC_EVENTS, TOPIC_TRADES


def json_dumps(obj: Any) -> bytes:
    return json.dumps(obj, separators=(",", ":"), default=str).encode()


def json_loads(raw: bytes | str) -> dict[str, Any]:
    data: dict[str, Any] = json.loads(raw)
    return data


def parse_command(envelope: dict[str, Any]) -> SubmitCommand | CancelCommand:
    """Turn a command envelope into a domain command."""
    etype = envelope["event_type"]
    header = {
        "command_id": envelope["event_id"],
        "trace_id": envelope["trace_id"],
        "ts_ns": envelope["ts_ns"],
    }
    p = envelope["payload"]
    if etype == "OrderSubmitted":
        return SubmitCommand(
            order_id=p["order_id"], account_id=p["account_id"], side=Side(p["side"]),
            order_type=OrderType(p["type"]), tif=TimeInForce(p["tif"]),
            qty=p["qty"], price=p["price"], **header)
    if etype == "CancelRequested":
        return CancelCommand(order_id=p["order_id"], account_id=p["account_id"], **header)
    raise ValueError(f"unknown command event_type: {etype!r}")


def event_envelope(ev: Event) -> dict[str, Any]:
    return {
        "event_id": ev.event_id,
        "event_type": ev.type.value,
        "schema_version": SCHEMA_VERSION,
        "symbol": ev.symbol,
        "sequence": ev.sequence,
        "causation_id": ev.causation_id,
        "trace_id": ev.trace_id,
        "ts_ns": ev.ts_ns,
        "payload": dataclasses.asdict(ev.payload),
    }


def serialize_event(ev: Event) -> tuple[str, str, bytes]:
    """Return (topic, key, value_bytes) for an engine output event.

    Trade executions go to the ``trades`` topic; all other order events go to
    ``orders.events``. Both are keyed by symbol.
    """
    topic = TOPIC_TRADES if ev.type is EventType.TRADE_EXECUTED else TOPIC_EVENTS
    return topic, ev.symbol, json_dumps(event_envelope(ev))
