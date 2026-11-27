"""Kalshi trading fees. The only place fee math lives (CLAUDE.md); constants come only from
``config/fees.yaml``.

    fee = coef(fee_type, role) * multiplier * C * P * (1 - P)     (dollars)

with C contracts and P the trade price in dollars. ``fee_type`` and ``multiplier`` come from the
series metadata on production (``GET /series/{ticker}``), with ``series_overrides`` in fees.yaml
taking precedence.

Rounding variants (docs/getting_started/fee_rounding.md):
* ``exact``: trade fee rounded up to ``trade_fee_quantum`` ($0.000001).
* ``direct``: net charge for a direct member, approximated as the fee rounded up to the
  $0.0001 balance precision. Kalshi's per-order accumulator rebates over-rounding across fills,
  so per-order this is exact for a single fill and an upper bound otherwise.
* ``fcm``: rounded up to $0.01 (non-direct / FCM members); a conservative upper bound.

All inputs are integers in internal units (money.py): price in 1/10,000 $, count in 1/100.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_CEILING, Decimal
from pathlib import Path
from typing import Literal

import polars as pl

from knba.config import load_yaml
from knba.money import PRICE_SCALE, SIZE_SCALE

Role = Literal["taker", "maker"]
Rounding = Literal["exact", "direct", "fcm"]
_ROUND_TO = {"direct": Decimal("0.0001"), "fcm": Decimal("0.01")}


def _ceil_to(x: Decimal, q: Decimal) -> Decimal:
    return (x / q).to_integral_value(rounding=ROUND_CEILING) * q


@dataclass(frozen=True)
class FeeSchedule:
    coefs: dict[str, tuple[Decimal, Decimal]]  # fee_type -> (taker, maker)
    trade_fee_quantum: Decimal
    overrides: dict[str, dict]
    source: str
    checked: str
    verified: bool

    @classmethod
    def load(cls, path: str | Path = "config/fees.yaml") -> FeeSchedule:
        d = load_yaml(path)
        coefs = {
            name: (Decimal(v["taker_coef"]), Decimal(v["maker_coef"]))
            for name, v in d["fee_types"].items()
        }
        return cls(
            coefs=coefs,
            trade_fee_quantum=Decimal(d["rounding"]["trade_fee_quantum"]),
            overrides=d.get("series_overrides") or {},
            source=d["source"],
            checked=str(d["checked"]),
            verified=bool(d.get("verified")),
        )

    def resolve(self, series: str, fee_type: str, multiplier) -> tuple[str, Decimal]:
        o = self.overrides.get(series) or {}
        ft = o.get("fee_type", fee_type)
        mult = Decimal(str(o.get("multiplier", multiplier)))
        if ft not in self.coefs:
            raise ValueError(f"unknown fee_type {ft!r} for {series}; add it to fees.yaml")
        return ft, mult

    def fee(
        self,
        fee_type: str,
        role: Role,
        price: int,
        count: int,
        *,
        multiplier: Decimal | int | str = 1,
        rounding: Rounding = "exact",
        maker_fees: bool = True,
    ) -> Decimal:
        """Fee in dollars for one fill. ``maker_fees=False`` gives the zero-maker-fee
        counterfactual."""
        if not 0 <= price <= PRICE_SCALE:
            raise ValueError(f"price out of range: {price}")
        taker_c, maker_c = self.coefs[fee_type]
        coef = taker_c if role == "taker" else (maker_c if maker_fees else Decimal(0))
        p = Decimal(price) / PRICE_SCALE
        c = Decimal(count) / SIZE_SCALE
        raw = coef * Decimal(str(multiplier)) * c * p * (1 - p)
        fee = _ceil_to(raw, self.trade_fee_quantum)
        if rounding != "exact":
            fee = _ceil_to(fee, _ROUND_TO[rounding])
        return fee

    def fee_expr(
        self,
        fee_type: str,
        role: Role,
        price: pl.Expr,
        count: pl.Expr,
        *,
        multiplier: Decimal | int | str = 1,
        rounding: Rounding = "exact",
        maker_fees: bool = True,
    ) -> pl.Expr:
        """Vectorized ``fee`` for research aggregates: Int128 fee in micro-dollars (1e-6 $),
        integer arithmetic only, identical to ``fee()`` for every row (tests/test_fees.py)."""
        taker_c, maker_c = self.coefs[fee_type]
        coef = taker_c if role == "taker" else (maker_c if maker_fees else Decimal(0))
        num, den = (coef * Decimal(str(multiplier))).as_integer_ratio()
        if num == 0:
            return (count * 0).cast(pl.Int128)  # keep row shape
        # raw $ = num/den * (count/1e2) * (p/1e4) * (1 - p/1e4); in micro-$ that is
        # num * count * p * (1e4 - p) / (den * 1e4). Ceil = trade_fee_quantum ($0.000001).
        assert self.trade_fee_quantum == Decimal("0.000001")
        x = count.cast(pl.Int128) * price * (PRICE_SCALE - price) * num
        d = den * PRICE_SCALE
        fee = (x + (d - 1)) // d
        step = {"exact": 1, "direct": 100, "fcm": 10_000}[rounding]
        if step > 1:
            fee = (fee + (step - 1)) // step * step
        return fee
