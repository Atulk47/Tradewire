"""Phase 0 property-test placeholder: proves Hypothesis is installed and runs.

Real property tests (invariants I2, I3, I6, I8 and determinism) arrive in Phase 1.
"""

from hypothesis import given
from hypothesis import strategies as st


@given(st.integers(), st.integers())
def test_integer_addition_is_commutative(a: int, b: int) -> None:
    assert a + b == b + a
