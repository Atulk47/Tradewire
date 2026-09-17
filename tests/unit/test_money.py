import pytest

from core.money import (
    collar_price,
    is_aligned_to_tick,
    notional,
    paise_to_rupees_str,
    require_int,
)


def test_require_int_accepts_int() -> None:
    assert require_int("x", 5) == 5


@pytest.mark.parametrize("bad", [1.0, "5", True, False, None])
def test_require_int_rejects_non_ints(bad: object) -> None:
    with pytest.raises(TypeError):
        require_int("x", bad)


@pytest.mark.parametrize(
    ("price", "ok"),
    [(5, True), (100, True), (105, True), (3, False), (0, False), (-5, False), (101, False)],
)
def test_tick_alignment(price: int, ok: bool) -> None:
    assert is_aligned_to_tick(price, tick=5) is ok


def test_notional() -> None:
    assert notional(10000, 3) == 30000


def test_collar_price_floors_to_tick() -> None:
    # 10000 + 5% = 10500, already tick-aligned.
    assert collar_price(10000, pct=5, tick=5) == 10500
    # 10010 + 5% = 10510.5 -> 10510 (int) -> floor to tick 5 -> 10510.
    assert collar_price(10010, pct=5, tick=5) == 10510
    # 101 + 5% = 106.05 -> 106 -> floor to tick 5 -> 105.
    assert collar_price(101, pct=5, tick=5) == 105


@pytest.mark.parametrize(
    ("paise", "text"),
    [(12345, "123.45"), (100, "1.00"), (5, "0.05"), (0, "0.00"), (-250, "-2.50")],
)
def test_paise_to_rupees_str(paise: int, text: str) -> None:
    assert paise_to_rupees_str(paise) == text
