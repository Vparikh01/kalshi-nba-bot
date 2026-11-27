"""Fixed-point money and size units. No floats.

Kalshi sends prices as dollar strings with up to 4 decimals ("0.4000") and contract counts as
strings with 2 decimals ("26315.24", fractional contracts). Internally:

* price: int, units of 1/10,000 dollar (PRICE_SCALE). 40 cents == 4000.
* size:  int, units of 1/100 contract (SIZE_SCALE).   1.5 contracts == 150.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation

PRICE_SCALE = 10_000
SIZE_SCALE = 100
ONE_DOLLAR = PRICE_SCALE


def _to_scaled(value: str | int | Decimal, scale: int, what: str) -> int:
    if isinstance(value, float | bool):
        raise TypeError(f"{what}: floats/bools are not accepted for money ({value!r})")
    try:
        d = value if isinstance(value, Decimal) else Decimal(value)
    except InvalidOperation as e:
        raise ValueError(f"{what}: not a number: {value!r}") from e
    if not d.is_finite():
        raise ValueError(f"{what}: not finite: {value!r}")
    scaled = d * scale
    if scaled != scaled.to_integral_value():
        raise ValueError(f"{what}: {value!r} has more precision than 1/{scale}")
    return int(scaled)


def parse_price(value: str | int | Decimal) -> int:
    """Dollar string -> int price units. Must lie in [0, 1] dollar."""
    p = _to_scaled(value, PRICE_SCALE, "price")
    if not 0 <= p <= ONE_DOLLAR:
        raise ValueError(f"price out of range [0, 1]: {value!r}")
    return p


def parse_size(value: str | int | Decimal) -> int:
    """Fixed-point contract count string -> int size units (may be negative for deltas)."""
    return _to_scaled(value, SIZE_SCALE, "size")


def price_to_str(p: int) -> str:
    return f"{Decimal(p) / PRICE_SCALE:.4f}"


def size_to_str(s: int) -> str:
    return f"{Decimal(s) / SIZE_SCALE:.2f}"


def complement(p: int) -> int:
    """YES price <-> NO price."""
    return ONE_DOLLAR - p
