# =============================================================================
# shared/wire.py  ·  LAYER: shared infrastructure
# WHAT: The "contract" between services — the Kafka topic names and the exact
#       JSON envelope shape that every message uses. One place so a producer and
#       a consumer can never disagree about the format.
# TOPICS: orders.commands (API→engine), orders.events (engine→world),
#       trades (engine→settlement/marketdata), settlement.events (settlement→UI).
# BULLET: #1 (symbol-partitioned topics) and #2 (settlement events → WebSockets).
# =============================================================================
"""Kafka topic names and the on-the-wire event/command envelope (spec §5).

Events and commands travel as JSON envelopes on Kafka. The API produces
``OrderSubmitted`` and ``CancelRequested`` commands (via the outbox); the engine
consumes them (Phase 4) and produces the resulting events. Keeping the envelope
shape in one place means producer and consumer cannot drift.
"""

from __future__ import annotations

import uuid
from typing import Any

SCHEMA_VERSION = 1

# Topics (spec §5). Partition key is the symbol for the order flow.
TOPIC_COMMANDS = "orders.commands"
TOPIC_EVENTS = "orders.events"
TOPIC_TRADES = "trades"
TOPIC_SETTLEMENT = "settlement.events"


def _envelope(
    event_type: str,
    symbol: str,
    payload: dict[str, Any],
    *,
    trace_id: str,
    ts_ns: int,
    event_id: str | None = None,
    causation_id: str | None = None,
    sequence: int | None = None,
) -> dict[str, Any]:
    return {
        "event_id": event_id or str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": SCHEMA_VERSION,
        "symbol": symbol,
        "sequence": sequence,  # assigned by the engine for its output events
        "causation_id": causation_id,
        "trace_id": trace_id,
        "ts_ns": ts_ns,
        "payload": payload,
    }


def order_submitted(
    *,
    order_id: str,
    account_id: str,
    symbol: str,
    side: str,
    order_type: str,
    tif: str,
    qty: int,
    price: int | None,
    idempotency_key: str,
    trace_id: str,
    ts_ns: int,
) -> dict[str, Any]:
    """The OrderSubmitted command envelope for the orders.commands topic."""
    return _envelope("OrderSubmitted", symbol, {
        "order_id": order_id,
        "account_id": account_id,
        "side": side,
        "type": order_type,
        "tif": tif,
        "price": price,
        "qty": qty,
        "idempotency_key": idempotency_key,
    }, trace_id=trace_id, ts_ns=ts_ns)


def cancel_requested(
    *,
    order_id: str,
    account_id: str,
    symbol: str,
    trace_id: str,
    ts_ns: int,
) -> dict[str, Any]:
    """The CancelRequested command envelope for the orders.commands topic."""
    return _envelope("CancelRequested", symbol, {
        "order_id": order_id,
        "account_id": account_id,
    }, trace_id=trace_id, ts_ns=ts_ns)


def trade_settled(
    *,
    account_id: str,
    symbol: str,
    trade_id: str,
    journal_id: int,
    trace_id: str,
    ts_ns: int,
    causation_id: str | None = None,
) -> dict[str, Any]:
    """The TradeSettled event envelope for the settlement.events topic (spec §5).

    Keyed by ``account_id`` (the outbox row's key) so market data can push a
    balance update to that account's subscribers; the payload names the trade and
    the journal entry that moved the money.
    """
    return _envelope("TradeSettled", symbol, {
        "trade_id": trade_id,
        "journal_id": journal_id,
    }, trace_id=trace_id, ts_ns=ts_ns, causation_id=causation_id)
