"""De-vig sportsbook odds into fair probabilities, per book, then a weighted consensus.

Odds parsing goes through ``Decimal`` so ``-110`` becomes exactly ``21/11`` decimal odds before any
float math. Probabilities are floats (they are not money).

Methods (``q_i`` = 1/decimal_odds_i, the book's implied probabilities, ``sum q_i = 1 + margin``):

* ``multiplicative`` (a.k.a. proportional / basic normalisation): ``p_i = q_i / sum q``.
* ``additive``: remove the margin equally, ``p_i = q_i - (sum q - 1) / n``. Can go negative for
  long shots in n-way markets (raises). For two outcomes it equals Shin.
* ``power``: ``p_i = q_i ** k`` with ``k`` solved by bisection so ``sum q_i ** k = 1``.
  Shrinks long shots more than favourites (favourite-longshot bias).
* ``shin``: Shin (1993) insider-trading model via the ``shin`` package (decisions D3).
"""

from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Literal

import shin as _shin

from knba.config import DevigCfg

Method = Literal["multiplicative", "additive", "power", "shin"]
METHODS: tuple[str, ...] = ("multiplicative", "additive", "power", "shin")


# ------------------------------------------------------------------------------------ parsing


def american_to_decimal(odds: int | str | Decimal) -> Decimal:
    """American odds to decimal odds, exactly. ``+150 -> 2.5``, ``-200 -> 1.5``."""
    a = Decimal(str(odds).strip().lstrip("+"))
    if a != a.to_integral_value() or abs(a) < 100:
        raise ValueError(f"invalid American odds {odds!r} (|odds| must be >= 100)")
    if a > 0:
        return 1 + a / 100
    return 1 + Decimal(100) / -a


def decimal_odds(odds: float | int | str | Decimal) -> Decimal:
    d = Decimal(str(odds))
    if not d > 1:
        raise ValueError(f"decimal odds must be > 1, got {odds!r}")
    return d


def implied(decimal: Sequence[Decimal | float | str]) -> list[float]:
    """Raw implied probabilities 1/odds (they sum to 1 + overround)."""
    return [float(1 / decimal_odds(d)) for d in decimal]


def overround(q: Sequence[float]) -> float:
    return math.fsum(q) - 1.0


# ------------------------------------------------------------------------------------ methods


def _check(q: Sequence[float]) -> list[float]:
    q = [float(x) for x in q]
    if len(q) < 2:
        raise ValueError("need at least two outcomes")
    if any(not 0 < x < 1 for x in q):
        raise ValueError(f"implied probabilities must be in (0, 1): {q}")
    return q


def multiplicative(q: Sequence[float]) -> list[float]:
    q = _check(q)
    s = math.fsum(q)
    return [x / s for x in q]


def additive(q: Sequence[float]) -> list[float]:
    q = _check(q)
    m = (math.fsum(q) - 1.0) / len(q)
    p = [x - m for x in q]
    if any(x <= 0 for x in p):
        raise ValueError(f"additive de-vig gives non-positive probability: {p}")
    return p


def power_exponent(q: Sequence[float], tol: float = 1e-15, max_iter: int = 200) -> float:
    """Solve ``sum q_i ** k = 1`` for k by bisection (f is decreasing in k)."""
    q = _check(q)

    def f(k: float) -> float:
        return math.fsum(x**k for x in q) - 1.0

    if f(1.0) < 0:  # under-round (sum q < 1): k < 1, and f(0+) = n - 1 > 0
        lo, hi = 1e-9, 1.0
    else:
        lo, hi = 1.0, 2.0
        while f(hi) > 0:
            hi *= 2
            if hi > 1e6:
                raise ValueError("power de-vig did not bracket a root")
    for _ in range(max_iter):
        mid = 0.5 * (lo + hi)
        if f(mid) > 0:
            lo = mid
        else:
            hi = mid
        if hi - lo < tol:
            break
    return 0.5 * (lo + hi)


def power(q: Sequence[float]) -> list[float]:
    k = power_exponent(q)
    p = [x**k for x in _check(q)]
    s = math.fsum(p)  # == 1 to ~1e-15; renormalise away the residual
    return [x / s for x in p]


def shin(q: Sequence[float]) -> list[float]:
    q = _check(q)
    return [float(x) for x in _shin.calculate_implied_probabilities([1.0 / x for x in q])]


def shin_z(q: Sequence[float]) -> float:
    """Shin's estimated share of insider money ``z``."""
    q = _check(q)
    out = _shin.calculate_implied_probabilities([1.0 / x for x in q], full_output=True)
    return float(out.z)


_FUNCS = {"multiplicative": multiplicative, "additive": additive, "power": power, "shin": shin}


def devig(q: Sequence[float], method: Method = "power") -> list[float]:
    """De-vig implied probabilities ``q`` with ``method``. Returns probabilities summing to 1."""
    try:
        fn = _FUNCS[method]
    except KeyError:
        raise ValueError(f"unknown de-vig method {method!r}; one of {METHODS}") from None
    return fn(q)


def devig_american(odds: Sequence[int | str], method: Method = "power") -> list[float]:
    return devig(implied([american_to_decimal(o) for o in odds]), method)


def devig_decimal(odds: Sequence[float | str | Decimal], method: Method = "power") -> list[float]:
    return devig(implied(odds), method)


# ---------------------------------------------------------------------------------- consensus


@dataclass(frozen=True)
class BookQuote:
    """One book's prices for the same n outcomes, in the same order across books."""

    book: str
    decimal_odds: tuple[Decimal, ...]

    @classmethod
    def from_american(cls, book: str, odds: Sequence[int | str]) -> BookQuote:
        return cls(book, tuple(american_to_decimal(o) for o in odds))


@dataclass(frozen=True)
class Consensus:
    probs: tuple[float, ...]
    per_book: dict[str, tuple[float, ...]]
    weights: dict[str, float]


def book_weight(book: str, weights: Mapping[str, float], default: float) -> float:
    return float(weights.get(book.lower(), default))


def consensus(
    quotes: Sequence[BookQuote],
    *,
    method: Method = "power",
    weights: Mapping[str, float] | None = None,
    default_weight: float = 1.0,
) -> Consensus:
    """Weighted mean of per-book de-vigged probabilities (renormalised to sum to 1).

    ``weights`` maps lower-case book key to weight; books not listed get ``default_weight``; a
    weight of 0 drops the book. Raises if no book has positive weight."""
    weights = {k.lower(): v for k, v in (weights or {}).items()}
    if not quotes:
        raise ValueError("no quotes")
    n = len(quotes[0].decimal_odds)
    per_book: dict[str, tuple[float, ...]] = {}
    used: dict[str, float] = {}
    acc = [0.0] * n
    for qt in quotes:
        if len(qt.decimal_odds) != n:
            raise ValueError(f"{qt.book}: {len(qt.decimal_odds)} outcomes, expected {n}")
        if qt.book.lower() in per_book:
            raise ValueError(f"duplicate book {qt.book}")
        p = devig(implied(qt.decimal_odds), method)
        per_book[qt.book.lower()] = tuple(p)
        w = book_weight(qt.book, weights, default_weight)
        if w < 0:
            raise ValueError(f"negative weight for {qt.book}")
        if w == 0:
            continue
        used[qt.book.lower()] = w
        for i, x in enumerate(p):
            acc[i] += w * x
    total_w = math.fsum(used.values())
    if total_w <= 0:
        raise ValueError("no book with positive weight")
    s = math.fsum(acc)
    return Consensus(tuple(x / s for x in acc), per_book, used)


def consensus_from_cfg(quotes: Sequence[BookQuote], cfg: DevigCfg) -> Consensus:
    """Consensus using ``settings.models.devig`` (method and book weights)."""
    return consensus(
        quotes, method=cfg.method, weights=cfg.book_weights, default_weight=cfg.default_weight
    )
