# =============================================================================
# services/api/orders_service.py  ·  SERVICE 1 (API) — the transactional heart
# WHAT: `place_order` does EVERYTHING a submit needs in ONE database transaction:
#       check the idempotency key, validate, place a fund hold (ledger CHECK
#       enforces it), write the `orders` projection row, AND write the `outbox`
#       row carrying the OrderSubmitted command.
# THE KEY IDEA (transactional outbox): the business change and the "to-be-sent"
#       Kafka message commit together or not at all. So a crash can never leave
#       money held with no order sent, or an order sent with no money held.
# BULLET: #4 (idempotency keys + transactional outbox = safe retries/crashes).
# =============================================================================
"""Order placement and cancellation — the transactional core of the API (spec §6.1).

``place_order`` does everything a submit needs in **one transaction**: idempotency,
validation, a fund hold (which the ledger and its CHECK enforce), the ``orders``
projection row, and the ``outbox`` row carrying the ``OrderSubmitted`` command.
Either all of it commits or none of it does, so a database commit and its Kafka
event can never diverge.
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid

from redis.asyncio import Redis
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from core.ledger import INR, reserve
from core.money import collar_price
from core.orders import OrderType, Side
from services.api.problems import Problem
from services.api.schemas import PlaceOrderRequest, PlaceOrderResponse
from shared.config import settings
from shared.ledger_repo import post_journal_async
from shared.models import Hold, IdempotencyKey, Instrument, Order, Outbox
from shared.wire import TOPIC_COMMANDS, cancel_requested, order_submitted

CONSUMER = "api"


def _request_hash(req: PlaceOrderRequest) -> str:
    canonical = json.dumps(
        {"symbol": req.symbol, "side": str(req.side), "type": str(req.type),
         "tif": str(req.tif), "qty": req.qty, "price": req.price},
        sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


async def _reference_price(redis: Redis, symbol: str) -> int | None:
    value = await redis.get(f"md:last:{symbol}")
    return int(value) if value is not None else None


async def place_order(
    session: AsyncSession,
    redis: Redis,
    account_id: str,
    req: PlaceOrderRequest,
    idempotency_key: str,
    trace_id: str,
) -> tuple[PlaceOrderResponse, bool]:
    """Place an order. Returns (response, replayed?)."""
    req_hash = _request_hash(req)

    # Idempotency: an existing key with the same body replays; a different body is an error.
    existing = (
        await session.execute(
            select(IdempotencyKey)
            .where(IdempotencyKey.account_id == uuid.UUID(account_id),
                   IdempotencyKey.key == idempotency_key)
            .with_for_update())
    ).scalar_one_or_none()
    if existing is not None:
        if existing.request_hash != req_hash:
            raise Problem(422, "Idempotency key reused",
                          "This Idempotency-Key was used with a different request body.")
        if existing.response_json is not None:
            return PlaceOrderResponse(**existing.response_json), True

    # Validation.
    instrument = await session.get(Instrument, req.symbol)
    if instrument is None or not instrument.active:
        raise Problem(422, "Unknown instrument", f"Symbol {req.symbol!r} is not tradable.")
    if req.type is OrderType.LIMIT:
        if req.price is None or req.price <= 0 or req.price % instrument.tick_size != 0:
            raise Problem(422, "Invalid price",
                          f"Limit price must be a positive multiple of the "
                          f"{instrument.tick_size}-paise tick.")
    elif req.price is not None:
        raise Problem(422, "Invalid price", "Market orders must not carry a price.")

    # Fund reservation (AVAILABLE -> HELD). Amount and asset depend on side/type.
    if req.side is Side.SELL:
        asset, amount = req.symbol, req.qty
    elif req.type is OrderType.LIMIT:
        assert req.price is not None
        asset, amount = INR, req.price * req.qty
    else:  # market buy
        reference = await _reference_price(redis, req.symbol)
        if reference is None:
            raise Problem(422, "No reference price",
                          "A market buy needs a last-trade reference price.")
        asset = INR
        amount = collar_price(reference, settings.market_collar_pct, instrument.tick_size) * req.qty

    order_id = str(uuid.uuid4())
    ts_ns = time.time_ns()

    if existing is None:
        session.add(IdempotencyKey(
            account_id=uuid.UUID(account_id), key=idempotency_key,
            request_hash=req_hash, response_json=None))
        await session.flush()

    # The order row must exist before the hold (holds.order_id FK -> orders.id).
    session.add(Order(
        id=uuid.UUID(order_id), account_id=uuid.UUID(account_id), symbol=req.symbol,
        side=str(req.side), order_type=str(req.type), tif=str(req.tif),
        price=req.price, qty=req.qty, filled_qty=0, status="PENDING"))
    await session.flush()

    try:
        await post_journal_async(session, reserve(account_id, asset, amount))
        session.add(Hold(order_id=uuid.UUID(order_id), account_id=uuid.UUID(account_id),
                         asset=asset, amount_remaining=amount))
        await session.flush()
    except IntegrityError as exc:  # balances CHECK -> insufficient funds (I3)
        await session.rollback()
        raise Problem(422, "Insufficient funds",
                      f"Not enough {asset} available to reserve {amount}.") from exc

    envelope = order_submitted(
        order_id=order_id, account_id=account_id, symbol=req.symbol,
        side=str(req.side), order_type=str(req.type), tif=str(req.tif),
        qty=req.qty, price=req.price, idempotency_key=idempotency_key,
        trace_id=trace_id, ts_ns=ts_ns)
    session.add(Outbox(topic=TOPIC_COMMANDS, key=req.symbol, payload=envelope))

    response = PlaceOrderResponse(order_id=order_id, status="PENDING")
    key_row = await session.get(
        IdempotencyKey, (uuid.UUID(account_id), idempotency_key))
    assert key_row is not None
    key_row.response_json = response.model_dump()

    await session.commit()
    return response, False


async def cancel_order(
    session: AsyncSession,
    account_id: str,
    order_id: str,
    trace_id: str,
) -> None:
    """Request cancellation: write a CancelRequested command to the outbox."""
    try:
        order_uuid = uuid.UUID(order_id)
    except ValueError as exc:
        raise Problem(404, "Order not found", f"No order {order_id!r}.") from exc
    order = await session.get(Order, order_uuid)
    if order is None or str(order.account_id) != account_id:
        raise Problem(404, "Order not found", f"No order {order_id!r} for this account.")

    envelope = cancel_requested(
        order_id=order_id, account_id=account_id, symbol=order.symbol,
        trace_id=trace_id, ts_ns=time.time_ns())
    session.add(Outbox(topic=TOPIC_COMMANDS, key=order.symbol, payload=envelope))
    await session.commit()
