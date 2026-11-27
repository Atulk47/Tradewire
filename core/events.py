# =============================================================================
# core/events.py  ·  LAYER: pure domain (core/, no I/O)
# WHAT: The *facts* the engine emits — the Event envelope + one payload per
#       event type (OrderAccepted, TradeExecuted, OrderFilled, ...). In an
#       event-sourced system these events ARE the source of truth; everything
#       else (balances, order book, UI) is a projection rebuilt from them.
# KEY IDEA: event_id and sequence are DERIVED deterministically from
#       (symbol, sequence) — no UUIDs, no clock — so replaying the same commands
#       yields byte-identical events. That is what makes recovery possible.
# PIPELINE: engine output → Kafka (orders.events / trades topics).
# BULLET: #1 (per-symbol ordering via `sequence`) and #4 (replay/recovery).
# =============================================================================
"""Event envelope and the engine's output event payloads.

Every state change is an :class:`Event` — the envelope from spec §5 wrapping a
typed payload. Envelope fields:

* ``sequence`` — a gap-free, strictly increasing, per-symbol counter assigned by
  the engine. Consumers use it to detect gaps and drop duplicates (invariant I10).
* ``event_id`` — derived deterministically from ``(symbol, sequence)`` so that
  replaying the same commands yields byte-identical ids (see :func:`derive_event_id`).
* ``causation_id`` — the ``event_id`` of the command that caused this event.
* ``trace_id`` / ``ts_ns`` — carried from the causing command, never the wall clock,
  so output is deterministic.

Payloads are small slotted dataclasses, one per event type (treated as
immutable by convention; kept mutable for construction speed on the hot path).
``payload`` on the envelope is the union of them; consumers match on
:attr:`Event.type`.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from enum import StrEnum
from functools import lru_cache

from core.money import Paise, PricePaise, Shares
from core.orders import Side

SCHEMA_VERSION = 1


@lru_cache(maxsize=4096)
def _symbol_tag(symbol: str) -> int:
    """A stable 48-bit tag for a symbol, hashed once per symbol and cached."""
    return int.from_bytes(hashlib.blake2b(symbol.encode(), digest_size=6).digest(), "big")


@lru_cache(maxsize=4096)
def event_id_prefix(symbol: str) -> str:
    """The first two UUID groups (``xxxxxxxx-xxxx``) for a symbol, cached.

    The engine precomputes this once and formats only the sequence per event,
    keeping id generation off the hashing path (see :func:`derive_event_id`).
    """
    tag = f"{_symbol_tag(symbol):012x}"
    return f"{tag[0:8]}-{tag[8:12]}"


def derive_event_id(symbol: str, sequence: int) -> str:
    """Deterministic UUID-shaped id for the event at ``(symbol, sequence)``.

    A per-symbol tag fills the leading groups and the sequence the trailing ones,
    so the id is unique, byte-identical on replay, and cheap to build (no
    per-event hashing).
    """
    s = f"{sequence:020x}"
    return f"{event_id_prefix(symbol)}-{s[0:4]}-{s[4:8]}-{s[8:20]}"


def derive_trade_id(symbol: str, sequence: int) -> str:
    """Deterministic trade id ``symbol-sequence`` (spec §6.3)."""
    return f"{symbol}-{sequence}"


class EventType(StrEnum):
    ORDER_ACCEPTED = "OrderAccepted"
    ORDER_REJECTED = "OrderRejected"
    TRADE_EXECUTED = "TradeExecuted"
    ORDER_FILLED = "OrderFilled"
    ORDER_PARTIALLY_FILLED = "OrderPartiallyFilled"
    ORDER_CANCELLED = "OrderCancelled"


class CancelReason(StrEnum):
    USER = "USER"
    IOC_REMAINDER = "IOC_REMAINDER"
    MARKET_NO_LIQUIDITY = "MARKET_NO_LIQUIDITY"
    # Self-trade prevention cancels a resting order; the spec implies this case
    # but lists no reason for it, so we add one (see ADR 0002).
    SELF_TRADE = "SELF_TRADE"


class RejectReason(StrEnum):
    NO_REFERENCE_PRICE = "NO_REFERENCE_PRICE"


@dataclass(slots=True)
class OrderAccepted:
    order_id: str
    resting_qty: Shares


@dataclass(slots=True)
class OrderRejected:
    order_id: str
    reason: RejectReason


@dataclass(slots=True)
class TradeExecuted:
    trade_id: str
    buy_order_id: str
    sell_order_id: str
    buyer: str
    seller: str
    price: PricePaise
    qty: Shares
    aggressor_side: Side


@dataclass(slots=True)
class OrderFilled:
    order_id: str
    filled_qty: Shares
    remaining_qty: Shares
    avg_price: PricePaise


@dataclass(slots=True)
class OrderPartiallyFilled:
    order_id: str
    filled_qty: Shares
    remaining_qty: Shares
    avg_price: PricePaise


@dataclass(slots=True)
class OrderCancelled:
    order_id: str
    cancelled_qty: Shares
    reason: CancelReason


Payload = (
    OrderAccepted
    | OrderRejected
    | TradeExecuted
    | OrderFilled
    | OrderPartiallyFilled
    | OrderCancelled
)


@dataclass(slots=True)
class Event:
    """The envelope from spec §5 wrapping a typed payload."""

    event_id: str
    type: EventType
    symbol: str
    sequence: int
    ts_ns: int
    trace_id: str
    causation_id: str | None
    payload: Payload
    schema_version: int = SCHEMA_VERSION


def notional_of(trade: TradeExecuted) -> Paise:
    """Cash value of a trade, in paise."""
    return trade.price * trade.qty
