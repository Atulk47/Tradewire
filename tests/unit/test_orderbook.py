from core.orderbook import OrderBook, RestingOrder
from core.orders import Side


def _node(order_id: str, side: Side, price: int, qty: int, account: str = "a") -> RestingOrder:
    return RestingOrder(order_id, account, side, price, qty, remaining=qty)


def test_best_bid_is_highest_price() -> None:
    book = OrderBook()
    book.add(_node("b1", Side.BUY, 100, 10))
    book.add(_node("b2", Side.BUY, 102, 10))
    book.add(_node("b3", Side.BUY, 101, 10))
    assert book.best_bid_price() == 102
    assert book.best_bid().order_id == "b2"


def test_best_ask_is_lowest_price() -> None:
    book = OrderBook()
    book.add(_node("a1", Side.SELL, 105, 10))
    book.add(_node("a2", Side.SELL, 103, 10))
    assert book.best_ask_price() == 103
    assert book.best_ask().order_id == "a2"


def test_fifo_within_a_price_level() -> None:
    book = OrderBook()
    book.add(_node("first", Side.BUY, 100, 10))
    book.add(_node("second", Side.BUY, 100, 10))
    assert book.best_bid().order_id == "first"  # oldest trades first


def test_remove_is_by_id_and_empties_level() -> None:
    book = OrderBook()
    book.add(_node("x", Side.SELL, 100, 10))
    assert "x" in book
    assert book.remove("x").order_id == "x"
    assert "x" not in book
    assert book.best_ask() is None
    assert book.remove("x") is None  # idempotent


def test_remove_middle_node_relinks_neighbours() -> None:
    book = OrderBook()
    for oid in ("n1", "n2", "n3"):
        book.add(_node(oid, Side.BUY, 100, 10))
    book.remove("n2")
    # n1 -> n3 should remain in order.
    first = book.best_bid()
    assert first.order_id == "n1"
    assert first.next.order_id == "n3"
    assert first.next.prev.order_id == "n1"


def test_reduce_front_partial_and_full() -> None:
    book = OrderBook()
    node = _node("m", Side.SELL, 100, 10)
    book.add(node)
    book.reduce_front(node, 4, 100)
    assert node.remaining == 6
    assert node.filled == 4
    assert node.avg_price == 100
    assert "m" in book
    book.reduce_front(node, 6, 100)
    assert node.remaining == 0
    assert "m" not in book  # fully consumed -> removed


def test_depth_aggregates_by_level_best_first() -> None:
    book = OrderBook()
    book.add(_node("a1", Side.SELL, 100, 5))
    book.add(_node("a2", Side.SELL, 100, 3))
    book.add(_node("a3", Side.SELL, 101, 7))
    assert book.depth(Side.SELL, 10) == [(100, 8), (101, 7)]
