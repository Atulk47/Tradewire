# =============================================================================
# services/settlement/settlement.py  ·  SERVICE 5 of 7: Settlement (moves money)
# WHAT: Reads `trades` and turns each TradeExecuted into real money movement via
#       the double-entry ledger (core/ledger.py): buyer's HELD cash → seller's
#       AVAILABLE cash, seller's HELD shares → buyer's AVAILABLE shares, excess
#       hold refunded. Also releases holds on cancels/rejects. All in ONE DB txn.
# EXACTLY-ONCE SETTLEMENT (invariant I7): a `processed_events` row + a UNIQUE
#       trade_id make a re-delivered trade a no-op — a trade can never settle
#       twice. Offset committed AFTER the DB commit. Poison messages → DLQ with
#       exponential backoff after 5 failures.
# BULLET: #3 (double-entry ledger) and #4 (idempotent consumer).
# =============================================================================
"""Settlement service (spec §6.4).

Consumes ``trades`` (at-least-once) and settles each ``TradeExecuted`` into the
double-entry ledger, and consumes ``OrderCancelled`` / ``OrderRejected`` from
``orders.events`` to release the order's remaining hold. Everything for one
message happens in **one database transaction**:

- record the event in ``processed_events`` (a duplicate is skipped — invariant
  I7, "each trade settled exactly once");
- post the ``TRADE_SETTLEMENT`` journal entry (``trade_id`` is UNIQUE, a second
  guard for I7): buyer HELD cash -> seller AVAILABLE cash for ``price * qty``, the
  buyer's excess hold (limit above trade price) back to buyer AVAILABLE, and the
  seller's HELD shares -> buyer AVAILABLE shares;
- draw both ``holds`` down;
- write ``TradeSettled`` to the outbox (the relay ships it to ``settlement.events``).

The Kafka offset is committed only **after** the DB commit, so a crash re-delivers
the message and the ``processed_events`` row makes the retry a no-op. A message
that fails five times is sent to the source topic's DLQ with exponential backoff.
"""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, Producer
from prometheus_client import Counter, Histogram
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from core.ledger import release, settle_trade
from shared.codec import json_dumps, json_loads
from shared.ledger_repo import post_journal
from shared.logging import bind_trace_id, clear_context, get_logger
from shared.models import Hold, Order, Outbox, ProcessedEvent
from shared.wire import TOPIC_EVENTS, TOPIC_SETTLEMENT, TOPIC_TRADES, trade_settled

CONSUMER = "settlement"

log = get_logger("settlement")

settle_seconds = Histogram("settle_seconds", "Time to settle one trade")
settlement_lag_seconds = Histogram(
    "settlement_lag_seconds", "Latency from order placement to settlement",
    buckets=(0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30))
settlements_total = Counter("settlements_total", "Messages processed", ["kind", "result"])


def _already_processed(session: Session, event_id: str) -> bool:
    """True if this consumer has already handled ``event_id`` (idempotency, I7)."""
    seen = session.execute(
        select(ProcessedEvent).where(
            ProcessedEvent.consumer == CONSUMER, ProcessedEvent.event_id == event_id)
    ).scalar_one_or_none()
    return seen is not None


def _buyer_held_price(order: Order, hold: Hold) -> int:
    """The per-share cash the buyer had on hold (paise).

    A limit order held exactly its limit price per share, which is stored on the
    order. A market buy held the collar price, which is not stored, so we recover
    the per-share rate from the (still constant) hold: ``amount_remaining`` over
    the order's remaining quantity.
    """
    if order.price is not None:
        return order.price
    remaining = order.qty - order.filled_qty
    if remaining > 0:
        return hold.amount_remaining // remaining
    return hold.amount_remaining // order.qty


@dataclass(slots=True)
class Settled:
    """What settling one trade produced (for logging/metrics)."""

    journal_id: int
    buyer: str
    seller: str


def settle_trade_event(session: Session, env: dict[str, Any]) -> Settled | None:
    """Settle one ``TradeExecuted`` envelope. Returns ``None`` if a duplicate.

    Does not commit — the caller owns the transaction so the deferred I1 trigger
    and the ``trade_id`` UNIQUE constraint both run at commit time.
    """
    event_id = env["event_id"]
    if _already_processed(session, event_id):
        return None

    p = env["payload"]
    symbol = env["symbol"]
    qty = int(p["qty"])
    price = int(p["price"])
    buyer = p["buyer"]
    seller = p["seller"]

    buy_order = session.get(Order, uuid.UUID(p["buy_order_id"]))
    buy_hold = session.get(Hold, uuid.UUID(p["buy_order_id"]))
    sell_hold = session.get(Hold, uuid.UUID(p["sell_order_id"]))
    if buy_order is None or buy_hold is None or sell_hold is None:
        raise SettlementError(
            f"trade {p['trade_id']}: missing order/hold "
            f"(order={buy_order is not None}, buy_hold={buy_hold is not None}, "
            f"sell_hold={sell_hold is not None})")

    buyer_cash_held = _buyer_held_price(buy_order, buy_hold) * qty
    entry = settle_trade(
        trade_id=p["trade_id"], symbol=symbol, qty=qty, trade_price=price,
        buyer=buyer, seller=seller, buyer_cash_held=buyer_cash_held)
    journal_id = post_journal(session, entry)

    buy_hold.amount_remaining -= buyer_cash_held   # HELD cash consumed + excess released
    sell_hold.amount_remaining -= qty              # HELD shares delivered

    session.add(ProcessedEvent(consumer=CONSUMER, event_id=event_id))
    ts_ns = int(env.get("ts_ns", 0))
    if ts_ns:  # ts_ns is the API placement time (real wall clock) carried on the event
        settlement_lag_seconds.observe(max(0.0, time.time() - ts_ns / 1e9))
    # A balance-push event per account (keyed by account for market data, Phase 7).
    for account_id in (buyer, seller):
        session.add(Outbox(
            topic=TOPIC_SETTLEMENT, key=account_id,
            payload=trade_settled(
                account_id=account_id, symbol=symbol, trade_id=p["trade_id"],
                journal_id=journal_id, trace_id=env.get("trace_id", ""),
                ts_ns=int(env.get("ts_ns", 0)), causation_id=event_id)))
    return Settled(journal_id=journal_id, buyer=buyer, seller=seller)


def release_hold_event(session: Session, env: dict[str, Any]) -> bool:
    """Release an order's remaining hold on cancel/reject. Returns False if a duplicate."""
    event_id = env["event_id"]
    if _already_processed(session, event_id):
        return False
    session.add(ProcessedEvent(consumer=CONSUMER, event_id=event_id))

    hold = session.get(Hold, uuid.UUID(env["payload"]["order_id"]))
    if hold is not None and hold.amount_remaining > 0:
        post_journal(session, release(str(hold.account_id), hold.asset, hold.amount_remaining))
        hold.amount_remaining = 0
    return True


class SettlementError(RuntimeError):
    pass


class SettlementRunner:
    """Consumes ``trades`` and ``orders.events`` and settles/releases each message."""

    def __init__(
        self,
        consumer: Consumer,
        producer: Producer,
        factory: sessionmaker[Session],
        *,
        poll_timeout: float = 1.0,
        max_retries: int = 5,
        base_backoff: float = 0.1,
    ) -> None:
        self._consumer = consumer
        self._producer = producer
        self._factory = factory
        self._poll_timeout = poll_timeout
        self._max_retries = max_retries
        self._base_backoff = base_backoff

    def setup(self) -> None:
        self._consumer.subscribe([TOPIC_TRADES, TOPIC_EVENTS])

    def process_one(self) -> int:
        msg = self._consumer.poll(self._poll_timeout)
        if msg is None:
            return 0
        if msg.error() is not None:
            log.warning("settlement.consume_error", error=str(msg.error()))
            return 0
        value = msg.value()
        if value is None:
            return 0

        env = json_loads(value)
        etype = env["event_type"]
        if msg.topic() == TOPIC_TRADES and etype == "TradeExecuted":
            kind, handler = "trade", self._handle_trade
        elif etype in ("OrderCancelled", "OrderRejected"):
            kind, handler = "release", self._handle_release
        else:
            self._commit(msg)  # not ours (e.g. OrderAccepted/Filled on orders.events)
            return 1

        bind_trace_id(env.get("trace_id", ""), service="settlement", symbol=env.get("symbol") or "")
        try:
            self._with_retries(handler, env, kind)
            self._commit(msg)
        finally:
            clear_context()
        return 1

    def _handle_trade(self, env: dict[str, Any]) -> None:
        with self._factory() as session, settle_seconds.time():
            result = settle_trade_event(session, env)
            session.commit()
        settlements_total.labels("trade", "duplicate" if result is None else "settled").inc()

    def _handle_release(self, env: dict[str, Any]) -> None:
        with self._factory() as session:
            released = release_hold_event(session, env)
            session.commit()
        settlements_total.labels("release", "released" if released else "duplicate").inc()

    def _with_retries(self, handler: Any, env: dict[str, Any], kind: str) -> None:
        for attempt in range(self._max_retries):
            try:
                handler(env)
                return
            except Exception as exc:  # retry any handler failure
                backoff = self._base_backoff * (2 ** attempt)
                log.warning("settlement.retry", kind=kind, attempt=attempt + 1,
                            error=str(exc), backoff=backoff)
                time.sleep(backoff)
        self._to_dlq(env, kind)

    def _to_dlq(self, env: dict[str, Any], kind: str) -> None:
        dlq = f"{TOPIC_TRADES if kind == 'trade' else TOPIC_EVENTS}.dlq"
        self._producer.produce(dlq, key=env.get("symbol"), value=json_dumps(env))
        self._producer.flush()
        settlements_total.labels(kind, "dlq").inc()
        log.error("settlement.dlq", kind=kind, event_id=env.get("event_id"), topic=dlq)

    def _commit(self, msg: Any) -> None:
        self._consumer.commit(message=msg, asynchronous=False)  # only after the DB commit

    def run(self) -> None:
        self.setup()
        log.info("settlement.started")
        while True:
            if self.process_one() == 0:
                time.sleep(0.01)

    def close(self) -> None:
        self._consumer.close()
