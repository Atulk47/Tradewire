"""Test helpers: concise builders for engine commands."""

from __future__ import annotations

import itertools

from core.orders import CancelCommand, OrderType, Side, SubmitCommand, TimeInForce

_seq = itertools.count(1)


def submit(
    side: Side,
    qty: int,
    price: int | None = None,
    *,
    order_type: OrderType = OrderType.LIMIT,
    tif: TimeInForce = TimeInForce.GTC,
    account: str = "acct-1",
    order_id: str | None = None,
    ts_ns: int | None = None,
) -> SubmitCommand:
    n = next(_seq)
    return SubmitCommand(
        command_id=f"cmd-{n}",
        trace_id=f"trace-{n}",
        ts_ns=ts_ns if ts_ns is not None else n,
        order_id=order_id or f"o-{n}",
        account_id=account,
        side=side,
        order_type=order_type,
        tif=tif,
        qty=qty,
        price=price,
    )


def cancel(order_id: str, *, account: str = "acct-1") -> CancelCommand:
    n = next(_seq)
    return CancelCommand(
        command_id=f"cmd-{n}",
        trace_id=f"trace-{n}",
        ts_ns=n,
        order_id=order_id,
        account_id=account,
    )
