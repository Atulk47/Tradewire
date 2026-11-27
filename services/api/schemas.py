# =============================================================================
# services/api/schemas.py  ·  SERVICE 1 (API)
# WHAT: Pydantic request/response models — the shape of JSON the API accepts and
#       returns. Pydantic validates/coerces incoming bodies before any logic runs
#       (bad input is rejected at the edge, not deep inside the engine).
# =============================================================================
"""Request and response models for the Order API."""

from __future__ import annotations

from pydantic import BaseModel, Field

from core.orders import OrderType, Side, TimeInForce


class PlaceOrderRequest(BaseModel):
    symbol: str = Field(min_length=1, max_length=16)
    side: Side
    type: OrderType
    tif: TimeInForce
    qty: int = Field(gt=0, description="Whole shares")
    price: int | None = Field(default=None, description="Paise per share; omit for market orders")


class PlaceOrderResponse(BaseModel):
    order_id: str
    status: str


class OrderView(BaseModel):
    order_id: str
    symbol: str
    side: str
    type: str
    tif: str
    qty: int
    price: int | None
    filled_qty: int
    status: str


class OrderList(BaseModel):
    orders: list[OrderView]
    next_cursor: str | None = None


class AssetBalance(BaseModel):
    asset: str
    available: int
    held: int


class BalancesResponse(BaseModel):
    account_id: str
    balances: list[AssetBalance]
