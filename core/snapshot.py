"""Serialize and restore a :class:`~core.matching.MatchingEngine` (spec §6.3).

A snapshot is a compact, deterministic byte blob holding everything needed to
resume a symbol's engine: its sequence counter, last trade price, the resting
order book (in price-time order, so it rebuilds identically), and the set of
command ids it has already applied (dedup state). Restoring a snapshot and
replaying the commands after its offset reproduces byte-identical events
(invariant I9), which is what bounds crash-recovery time — instead of replaying
from the beginning of the log, a new owner replays only since the last snapshot.

The blob is gzip'd JSON with a fixed ``mtime`` so equal state serializes to equal
bytes; it is stored in ``engine_snapshots.blob`` alongside the input offset.
"""

from __future__ import annotations

import gzip
import json
from collections.abc import Iterable

from core.matching import MatchingEngine
from core.money import PricePaise
from core.orderbook import RestingOrder
from core.orders import Side

SNAPSHOT_VERSION = 1


def dump_state(engine: MatchingEngine, seen: Iterable[str]) -> bytes:
    """Serialize ``engine`` and its dedup set to a deterministic gzip'd JSON blob."""
    doc = {
        "v": SNAPSHOT_VERSION,
        "symbol": engine.symbol,
        "seq": engine.sequence,
        "last_trade_price": engine.last_trade_price,
        "orders": [
            [o.order_id, o.account_id, o.side.value, o.price, o.qty,
             o.remaining, o.filled, o.notional]
            for o in engine.book.ordered()
        ],
        "seen": sorted(seen),
    }
    raw = json.dumps(doc, separators=(",", ":")).encode()
    return gzip.compress(raw, mtime=0)


def load_state(
    blob: bytes,
    *,
    tick_size: PricePaise,
    collar_pct: int,
) -> tuple[MatchingEngine, set[str]]:
    """Rebuild an engine and its dedup set from a snapshot blob."""
    doc = json.loads(gzip.decompress(blob))
    if doc["v"] != SNAPSHOT_VERSION:
        raise ValueError(f"unsupported snapshot version {doc['v']!r}")
    engine = MatchingEngine(doc["symbol"], tick_size=tick_size, collar_pct=collar_pct)
    engine.restore(sequence=doc["seq"], last_trade_price=doc["last_trade_price"])
    for o in doc["orders"]:
        engine.book.add(RestingOrder(
            order_id=o[0], account_id=o[1], side=Side(o[2]), price=o[3],
            qty=o[4], remaining=o[5], filled=o[6], notional=o[7]))
    return engine, set(doc["seen"])
