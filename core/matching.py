# =============================================================================
# core/matching.py  ·  LAYER: pure domain (core/, no I/O)  ·  THE HEART
# WHAT: The matching engine. `apply(command) -> list[Event]` takes one order (or
#       cancel) and returns the events it produced (accepted / trades / fills /
#       cancels). It is a PURE function of (engine state, command): no database,
#       no network, no clock, no randomness.
# WHY PURE MATTERS: determinism. Same commands in → same events out, every time.
#       That is what lets us snapshot + replay to recover a crashed engine, and
#       what makes the whole thing unit-testable without any infrastructure.
# BENCHMARK: this in-process loop is the "~13,000 orders/sec" figure (bullet #1).
# PIPELINE: fed by the engine SERVICE (services/engine/) which handles the Kafka
#       I/O; this file only knows order-book logic.
# BULLET: #1 (matching engine) and #4 (deterministic replay).
# =============================================================================
"""The deterministic, single-symbol matching engine (spec §6.3).

``MatchingEngine.apply(command) -> list[Event]`` is the whole contract. It is a
**pure** function of the engine's state and the command: no I/O, no wall clock,
no randomness. The same sequence of commands always produces the same events
with the same per-symbol ``sequence`` numbers, which is what makes replay and
recovery (Phase 6) possible.

Matching rules:

* **Price-time priority.** An aggressor matches the best opposite order while the
  prices cross; within a price, the oldest resting order trades first.
* **Trade price is the resting order's price** (the aggressor crosses the spread).
* **Partial fills** leave the remainder resting (GTC limit) or cancelled (IOC,
  market).
* **Self-trade prevention (cancel-oldest).** If the aggressor would match its own
  resting order, that resting order is cancelled and matching continues.
* **Market buy collar.** A market buy pays at most ``reference + collar%`` (floored
  to a tick); it needs a reference price (last trade), else it is rejected.

Event emission order for a submit: ``OrderAccepted`` first; then, per fill, a
``TradeExecuted`` followed by the *maker's* status (``OrderFilled`` or
``OrderPartiallyFilled``), with any self-trade cancels interleaved in the order
they occur; finally the *aggressor's* terminal status. Rationale is recorded in
ADR 0003.
"""

from __future__ import annotations

from dataclasses import dataclass

from core.events import (
    CancelReason,
    Event,
    EventType,
    OrderAccepted,
    OrderCancelled,
    OrderFilled,
    OrderPartiallyFilled,
    OrderRejected,
    Payload,
    RejectReason,
    TradeExecuted,
    derive_trade_id,
    event_id_prefix,
)
from core.money import DEFAULT_COLLAR_PCT, DEFAULT_TICK_SIZE, PricePaise, Shares, collar_price
from core.orderbook import OrderBook, RestingOrder
from core.orders import (
    CancelCommand,
    OrderType,
    Side,
    SubmitCommand,
    TimeInForce,
)


@dataclass(slots=True)
class _Trade:
    maker: RestingOrder
    qty: Shares
    price: PricePaise


@dataclass(slots=True)
class _SelfTradeCancel:
    maker: RestingOrder
    cancelled_qty: Shares


class MatchingEngine:
    """Owns the order book and sequence counter for exactly one symbol."""

    def __init__(
        self,
        symbol: str,
        tick_size: PricePaise = DEFAULT_TICK_SIZE,
        collar_pct: int = DEFAULT_COLLAR_PCT,
    ) -> None:
        self.symbol = symbol
        self.tick_size = tick_size
        self.collar_pct = collar_pct
        self.book = OrderBook()
        self.last_trade_price: PricePaise | None = None
        self._seq = 0
        self._eid_prefix = event_id_prefix(symbol)

    # --- public API ------------------------------------------------------
    def apply(self, command: SubmitCommand | CancelCommand) -> list[Event]:
        if isinstance(command, SubmitCommand):
            return self._apply_submit(command)
        return self._apply_cancel(command)

    @property
    def sequence(self) -> int:
        """The last per-symbol event sequence assigned (0 before any event)."""
        return self._seq

    def restore(self, *, sequence: int, last_trade_price: PricePaise | None) -> None:
        """Set the scalar state from a snapshot (the caller re-adds resting orders)."""
        self._seq = sequence
        self.last_trade_price = last_trade_price

    # --- submit ----------------------------------------------------------
    def _apply_submit(self, cmd: SubmitCommand) -> list[Event]:
        out: list[Event] = []

        if cmd.order_type is OrderType.LIMIT and cmd.price is None:
            raise ValueError("limit order requires a price")

        # A market buy needs a reference price to compute its collar (spec §6.1).
        if (
            cmd.order_type is OrderType.MARKET
            and cmd.side is Side.BUY
            and self.last_trade_price is None
        ):
            self._push(out, cmd, EventType.ORDER_REJECTED,
                       OrderRejected(cmd.order_id, RejectReason.NO_REFERENCE_PRICE))
            return out

        limit = self._effective_limit(cmd)
        remaining = cmd.qty
        filled = 0
        notional = 0
        actions: list[_Trade | _SelfTradeCancel] = []

        while remaining > 0:
            maker = self.book.best_ask() if cmd.side is Side.BUY else self.book.best_bid()
            if maker is None:
                break
            if cmd.side is Side.BUY and maker.price > limit:
                break
            if cmd.side is Side.SELL and maker.price < limit:
                break

            if maker.account_id == cmd.account_id:
                # Self-trade prevention: cancel the (oldest) resting order, continue.
                cancelled_qty = maker.remaining
                self.book.remove(maker.order_id)
                actions.append(_SelfTradeCancel(maker, cancelled_qty))
                continue

            trade_qty = min(remaining, maker.remaining)
            trade_price = maker.price
            self.book.reduce_front(maker, trade_qty, trade_price)
            remaining -= trade_qty
            filled += trade_qty
            notional += trade_price * trade_qty
            self.last_trade_price = trade_price
            actions.append(_Trade(maker, trade_qty, trade_price))

        rests = remaining > 0 and cmd.order_type is OrderType.LIMIT and cmd.tif is TimeInForce.GTC

        # 1) acceptance ack, telling how much will rest.
        self._push(out, cmd, EventType.ORDER_ACCEPTED,
                   OrderAccepted(cmd.order_id, remaining if rests else 0))

        # 2) trades and maker statuses, in the order they happened.
        for action in actions:
            if isinstance(action, _SelfTradeCancel):
                self._push(out, cmd, EventType.ORDER_CANCELLED,
                           OrderCancelled(action.maker.order_id, action.cancelled_qty,
                                          CancelReason.SELF_TRADE))
                continue
            maker = action.maker
            buy_id, sell_id, buyer, seller = self._sides(cmd, maker)
            self._push_trade(out, cmd, buy_id, sell_id, buyer, seller,
                             action.price, action.qty)
            if maker.remaining == 0:
                self._push(out, cmd, EventType.ORDER_FILLED,
                           OrderFilled(maker.order_id, maker.filled, 0, maker.avg_price))
            else:
                self._push(out, cmd, EventType.ORDER_PARTIALLY_FILLED,
                           OrderPartiallyFilled(maker.order_id, maker.filled,
                                                maker.remaining, maker.avg_price))

        # 3) aggressor terminal status.
        avg = notional // filled if filled else 0
        if remaining == 0:
            self._push(out, cmd, EventType.ORDER_FILLED,
                       OrderFilled(cmd.order_id, filled, 0, avg))
        elif rests:
            self.book.add(RestingOrder(
                order_id=cmd.order_id, account_id=cmd.account_id, side=cmd.side,
                price=limit, qty=cmd.qty, remaining=remaining, filled=filled, notional=notional))
            if filled > 0:
                self._push(out, cmd, EventType.ORDER_PARTIALLY_FILLED,
                           OrderPartiallyFilled(cmd.order_id, filled, remaining, avg))
        else:
            reason = (CancelReason.MARKET_NO_LIQUIDITY
                      if cmd.order_type is OrderType.MARKET
                      else CancelReason.IOC_REMAINDER)
            self._push(out, cmd, EventType.ORDER_CANCELLED,
                       OrderCancelled(cmd.order_id, remaining, reason))
        return out

    # --- cancel ----------------------------------------------------------
    def _apply_cancel(self, cmd: CancelCommand) -> list[Event]:
        out: list[Event] = []
        node = self.book.get(cmd.order_id)
        if node is None or node.account_id != cmd.account_id:
            # Unknown, already-inactive, or not the owner: idempotent no-op.
            return out
        self.book.remove(cmd.order_id)
        self._push(out, cmd, EventType.ORDER_CANCELLED,
                   OrderCancelled(cmd.order_id, node.remaining, CancelReason.USER))
        return out

    # --- helpers ---------------------------------------------------------
    def _effective_limit(self, cmd: SubmitCommand) -> PricePaise:
        if cmd.order_type is OrderType.LIMIT:
            assert cmd.price is not None  # guaranteed above
            return cmd.price
        if cmd.side is Side.BUY:
            assert self.last_trade_price is not None  # guaranteed above
            return collar_price(self.last_trade_price, self.collar_pct, self.tick_size)
        # A market sell matches any bid (no collar).
        return 0

    @staticmethod
    def _sides(cmd: SubmitCommand, maker: RestingOrder) -> tuple[str, str, str, str]:
        """Return (buy_order_id, sell_order_id, buyer, seller) for a trade."""
        if cmd.side is Side.BUY:
            return cmd.order_id, maker.order_id, cmd.account_id, maker.account_id
        return maker.order_id, cmd.order_id, maker.account_id, cmd.account_id

    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _wrap(self, cmd: SubmitCommand | CancelCommand, etype: EventType,
              payload: Payload, seq: int) -> Event:
        s = f"{seq:020x}"
        return Event(
            event_id=f"{self._eid_prefix}-{s[0:4]}-{s[4:8]}-{s[8:20]}",
            type=etype,
            symbol=self.symbol,
            sequence=seq,
            ts_ns=cmd.ts_ns,
            trace_id=cmd.trace_id,
            causation_id=cmd.command_id,
            payload=payload,
        )

    def _push(self, out: list[Event], cmd: SubmitCommand | CancelCommand,
              etype: EventType, payload: Payload) -> None:
        out.append(self._wrap(cmd, etype, payload, self._next_seq()))

    def _push_trade(self, out: list[Event], cmd: SubmitCommand, buy_id: str, sell_id: str,
                    buyer: str, seller: str, price: PricePaise, qty: Shares) -> None:
        seq = self._next_seq()
        trade = TradeExecuted(
            trade_id=derive_trade_id(self.symbol, seq),
            buy_order_id=buy_id, sell_order_id=sell_id, buyer=buyer, seller=seller,
            price=price, qty=qty, aggressor_side=cmd.side)
        out.append(self._wrap(cmd, EventType.TRADE_EXECUTED, trade, seq))
