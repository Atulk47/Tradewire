# =============================================================================
# core/money.py  ·  LAYER: pure domain (core/, no I/O, no frameworks)
# WHAT: The money "alphabet". Cash is integer *paise* (₹1 = 100 paise); shares
#       are integer counts. NEVER floats — floats drift and can invent or lose
#       fractions of a paisa. Every price/amount in the system is built here.
# PIPELINE: foundation layer — imported by orders, events, ledger, matching.
# BULLET: #3 (double-entry ledger) — exactness starts with integers-only money.
# =============================================================================
"""Integer money and quantity primitives.

Every value in the money path is an **integer**: cash in *paise* (1 rupee = 100
paise) and quantities in whole *shares*. Floats are never used — they cannot
represent most decimal fractions exactly, so repeated arithmetic drifts and can
create or destroy fractions of a paisa. Keeping everything integral makes every
operation exact and every invariant checkable.

Type aliases below (``Paise``, ``PricePaise``, ``Shares``) are documentation: at
runtime they are plain ``int``. The helpers enforce the domain rules (tick
alignment, positivity) that the rest of the core relies on.
"""

from __future__ import annotations

# A price or cash amount expressed in paise (1/100 of a rupee).
type Paise = int
type PricePaise = int
# A quantity of shares (lot size 1, so always a whole number).
type Shares = int

PAISE_PER_RUPEE: int = 100
#: Default minimum price increment (spec §5: tick size 5 paise).
DEFAULT_TICK_SIZE: PricePaise = 5
#: Default market-buy price collar, in percent above the reference price (§6.1).
DEFAULT_COLLAR_PCT: int = 5


def require_int(name: str, value: object) -> int:
    """Return ``value`` if it is a non-bool ``int``, else raise ``TypeError``.

    ``bool`` is a subclass of ``int`` in Python; rejecting it here stops a
    ``True`` from silently masquerading as the amount ``1``.
    """
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int (paise/shares), got {type(value).__name__}")
    return value


def is_aligned_to_tick(price: PricePaise, tick: PricePaise = DEFAULT_TICK_SIZE) -> bool:
    """True when ``price`` is a positive whole multiple of ``tick``."""
    return price > 0 and price % tick == 0


def notional(price: PricePaise, qty: Shares) -> Paise:
    """Cash value of ``qty`` shares at ``price`` paise per share."""
    return price * qty


def collar_price(
    reference: PricePaise,
    pct: int = DEFAULT_COLLAR_PCT,
    tick: PricePaise = DEFAULT_TICK_SIZE,
) -> PricePaise:
    """Highest price a market buy may pay: ``reference`` + ``pct``%, floored to a tick.

    Flooring to the tick keeps the collar a valid, tradeable price and errs on
    the conservative side (never above ``reference`` + ``pct``%).
    """
    raw = reference * (100 + pct) // 100
    return (raw // tick) * tick


def paise_to_rupees_str(amount: Paise) -> str:
    """Format paise as a human-readable rupee string, e.g. ``12345`` -> ``"123.45"``."""
    sign = "-" if amount < 0 else ""
    a = abs(amount)
    return f"{sign}{a // PAISE_PER_RUPEE}.{a % PAISE_PER_RUPEE:02d}"
