# =============================================================================
# core/orders.py  ·  LAYER: pure domain (core/, no I/O)
# WHAT: The vocabulary of an order — Side (BUY/SELL), OrderType (LIMIT/MARKET),
#       TimeInForce (GTC/IOC), OrderStatus — plus the two *commands* that drive
#       the engine (SubmitCommand, CancelCommand) and the Order projection.
# PIPELINE: a REST request becomes a SubmitCommand; the engine consumes it and
#       emits events. Commands carry a header (command_id/trace_id/ts_ns) that
#       every output event inherits, which is what makes replay deterministic.
# BULLET: #1 (order ingestion → matching) and #4 (trace_id for safe retries).
# =============================================================================
"""Order-domain enums, the order projection, and the commands the engine consumes.

The matching engine is driven by two **commands** (the payloads carried on the
``orders.commands`` topic): :class:`SubmitCommand` and :class:`CancelCommand`.
Each command carries a small header — the id of the source event, the trace id,
and the submit timestamp — that output events inherit so that replay is
byte-identical (no wall-clock, no randomness; see :mod:`core.matching`).

:class:`Order` is the *projection* of an order's current state. The pure engine
does not need it to match (it tracks resting orders internally), but the API and
tests use it, so it lives here beside the enums it depends on.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum

from core.money import PricePaise, Shares


class Side(StrEnum):
    BUY = "BUY"
    SELL = "SELL"

    @property
    def opposite(self) -> Side:
        return Side.SELL if self is Side.BUY else Side.BUY


class OrderType(StrEnum):
    LIMIT = "LIMIT"
    MARKET = "MARKET"


class TimeInForce(StrEnum):
    GTC = "GTC"  # good till cancelled — remainder rests
    IOC = "IOC"  # immediate or cancel — remainder is cancelled


class OrderStatus(StrEnum):
    PENDING = "PENDING"
    OPEN = "OPEN"
    PARTIALLY_FILLED = "PARTIALLY_FILLED"
    FILLED = "FILLED"
    CANCELLED = "CANCELLED"
    REJECTED = "REJECTED"


@dataclass(frozen=True, slots=True)
class SubmitCommand:
    """A request to place an order (the ``OrderSubmitted`` command payload).

    ``price`` is ``None`` for market orders. ``command_id``/``trace_id``/``ts_ns``
    form the header inherited by every event this command produces.
    """

    command_id: str
    trace_id: str
    ts_ns: int
    order_id: str
    account_id: str
    side: Side
    order_type: OrderType
    tif: TimeInForce
    qty: Shares
    price: PricePaise | None = None


@dataclass(frozen=True, slots=True)
class CancelCommand:
    """A request to cancel a resting order (the ``CancelRequested`` command payload)."""

    command_id: str
    trace_id: str
    ts_ns: int
    order_id: str
    account_id: str


@dataclass(slots=True)
class Order:
    """Mutable projection of an order's lifecycle (used by the API and tests)."""

    id: str
    account_id: str
    symbol: str
    side: Side
    order_type: OrderType
    tif: TimeInForce
    qty: Shares
    price: PricePaise | None = None
    filled_qty: Shares = 0
    status: OrderStatus = OrderStatus.PENDING
    avg_price: PricePaise = 0
    notional_filled: int = field(default=0, repr=False)

    @property
    def remaining_qty(self) -> Shares:
        return self.qty - self.filled_qty
