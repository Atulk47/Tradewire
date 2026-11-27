# =============================================================================
# core/orderbook.py  ·  LAYER: pure domain (core/, no I/O)
# WHAT: The data structure that holds resting (unmatched) orders for ONE symbol:
#       bids sorted high→low, asks low→high, each price level a FIFO queue so
#       the oldest order at a price trades first ("price-time priority").
# WHY TWO STRUCTURES: a SortedDict (price → level) finds the best price in
#       O(log n); an order_id → node dict cancels any order in O(1). Each level
#       is a doubly-linked list so unlinking a node is O(1) (no scan).
# PIPELINE: owned by the matching engine (core/matching.py); only stores/mutates
#       orders — the matching *logic* lives next door.
# BULLET: #1 (the ~13k orders/sec matching engine core).
# =============================================================================
"""A single-symbol limit order book.

Layout follows spec §6.3: bids sorted high→low, asks low→high, and each price
level is a FIFO queue so that within a price, older orders trade first
(price-time priority). Two data structures cooperate:

* a :class:`~sortedcontainers.SortedDict` per side maps *price → level*, giving
  O(log n) access to the best price;
* each level is an intrusive doubly-linked list of :class:`RestingOrder` nodes,
  and a single ``order_id → node`` dict lets us cancel any order in **O(1)** by
  unlinking it — no scan of the level.

The book holds only *resting* orders (limit remainders that did not trade
immediately). Market and IOC orders never rest. Matching itself lives in
:mod:`core.matching`; this module only stores and mutates the book.
"""

from __future__ import annotations

from dataclasses import dataclass

from sortedcontainers import SortedDict

from core.money import PricePaise, Shares
from core.orders import Side


@dataclass(slots=True)
class RestingOrder:
    """A node in a price level's FIFO list.

    ``remaining`` shrinks as the order trades; ``filled`` and ``notional``
    accumulate so an average fill price can be reported.
    """

    order_id: str
    account_id: str
    side: Side
    price: PricePaise
    qty: Shares
    remaining: Shares
    filled: Shares = 0
    notional: int = 0
    prev: RestingOrder | None = None
    next: RestingOrder | None = None

    @property
    def avg_price(self) -> PricePaise:
        return self.notional // self.filled if self.filled else 0


@dataclass(slots=True)
class _Level:
    """A doubly-linked FIFO of resting orders at one price."""

    head: RestingOrder | None = None
    tail: RestingOrder | None = None
    size: int = 0


class OrderBook:
    def __init__(self) -> None:
        self._bids: SortedDict[PricePaise, _Level] = SortedDict()
        self._asks: SortedDict[PricePaise, _Level] = SortedDict()
        self._index: dict[str, RestingOrder] = {}

    # --- introspection ---------------------------------------------------
    def __contains__(self, order_id: str) -> bool:
        return order_id in self._index

    def get(self, order_id: str) -> RestingOrder | None:
        return self._index.get(order_id)

    def resting(self) -> list[RestingOrder]:
        """All resting orders, in no particular order (for tests/reconciliation)."""
        return list(self._index.values())

    def ordered(self) -> list[RestingOrder]:
        """Resting orders in deterministic price-time order (asks then bids, ascending
        price, oldest-first within a level). Re-adding this list with :meth:`add`
        rebuilds a byte-identical book — the basis for engine snapshots (Phase 6)."""
        out: list[RestingOrder] = []
        for book in (self._asks, self._bids):
            for price in book:  # SortedDict iterates ascending
                node: RestingOrder | None = book[price].head
                while node is not None:
                    out.append(node)
                    node = node.next
        return out

    def best_bid(self) -> RestingOrder | None:
        """Highest-priced bid, oldest first; ``None`` if there are no bids."""
        if not self._bids:
            return None
        level: _Level = self._bids.peekitem(-1)[1]
        return level.head

    def best_ask(self) -> RestingOrder | None:
        """Lowest-priced ask, oldest first; ``None`` if there are no asks."""
        if not self._asks:
            return None
        level: _Level = self._asks.peekitem(0)[1]
        return level.head

    def best_bid_price(self) -> PricePaise | None:
        if not self._bids:
            return None
        price: PricePaise = self._bids.peekitem(-1)[0]
        return price

    def best_ask_price(self) -> PricePaise | None:
        if not self._asks:
            return None
        price: PricePaise = self._asks.peekitem(0)[0]
        return price

    def is_empty(self) -> bool:
        return not self._index

    def __len__(self) -> int:
        return len(self._index)

    # --- mutation --------------------------------------------------------
    def add(self, node: RestingOrder) -> None:
        """Append ``node`` to the tail of its price level (newest = last to trade)."""
        book = self._bids if node.side is Side.BUY else self._asks
        level = book.get(node.price)
        if level is None:
            level = _Level()
            book[node.price] = level
        node.prev = level.tail
        node.next = None
        if level.tail is None:
            level.head = node
        else:
            level.tail.next = node
        level.tail = node
        level.size += 1
        self._index[node.order_id] = node

    def remove(self, order_id: str) -> RestingOrder | None:
        """Unlink an order by id in O(1); return it, or ``None`` if absent."""
        node = self._index.pop(order_id, None)
        if node is None:
            return None
        self._unlink(node)
        return node

    def reduce_front(self, node: RestingOrder, qty: Shares, trade_price: PricePaise) -> None:
        """Apply a fill of ``qty`` to ``node``; remove it if fully consumed.

        ``node`` must be a resting order currently in the book. ``trade_price``
        is the price the fill happened at (always the resting order's price).
        """
        node.remaining -= qty
        node.filled += qty
        node.notional += trade_price * qty
        if node.remaining == 0:
            self.remove(node.order_id)

    # --- depth (used by market-data projections later) -------------------
    def depth(self, side: Side, levels: int) -> list[tuple[PricePaise, Shares]]:
        """Top ``levels`` (price, total_qty) tuples for ``side``, best first."""
        book = self._bids if side is Side.BUY else self._asks
        prices = reversed(book) if side is Side.BUY else iter(book)
        out: list[tuple[PricePaise, Shares]] = []
        for price in prices:
            if len(out) >= levels:
                break
            level = book[price]
            total = 0
            n = level.head
            while n is not None:
                total += n.remaining
                n = n.next
            out.append((price, total))
        return out

    # --- internal --------------------------------------------------------
    def _unlink(self, node: RestingOrder) -> None:
        book = self._bids if node.side is Side.BUY else self._asks
        level = book[node.price]
        if node.prev is not None:
            node.prev.next = node.next
        else:
            level.head = node.next
        if node.next is not None:
            node.next.prev = node.prev
        else:
            level.tail = node.prev
        level.size -= 1
        node.prev = node.next = None
        if level.size == 0:
            del book[node.price]
