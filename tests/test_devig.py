"""Golden tests for models/devig.py. Expected values are hand-computed in the comments."""

import math
from decimal import Decimal

import pytest

from knba.config import DevigCfg
from knba.models import devig as dv

APPROX = {"rel": 0, "abs": 1e-12}


def test_american_to_decimal_exact():
    assert dv.american_to_decimal(150) == Decimal("2.5")
    assert dv.american_to_decimal("+150") == Decimal("2.5")
    assert dv.american_to_decimal(-200) == Decimal("1.5")
    assert dv.american_to_decimal(100) == Decimal(2)
    assert dv.american_to_decimal(-100) == Decimal(2)
    # -110 -> 1 + 100/110 = 21/11
    assert float(dv.american_to_decimal(-110)) == pytest.approx(21 / 11, **APPROX)


@pytest.mark.parametrize("bad", [50, -99, "abc", "+150.5"])
def test_american_rejects_invalid(bad):
    with pytest.raises((ValueError, ArithmeticError)):
        dv.american_to_decimal(bad)


def test_decimal_odds_must_exceed_one():
    with pytest.raises(ValueError):
        dv.decimal_odds("1.0")
    assert dv.implied(["2.5", "1.25"]) == pytest.approx([0.4, 0.8], **APPROX)


@pytest.mark.parametrize("method", dv.METHODS)
def test_symmetric_minus110_is_fifty_fifty(method):
    assert dv.devig_american([-110, -110], method) == pytest.approx([0.5, 0.5], **APPROX)


def test_two_way_hand_computed():
    # -200 / +170 -> decimal 1.5 / 2.7 -> q = 2/3, 10/27, sum 28/27
    q = dv.implied([dv.american_to_decimal(-200), dv.american_to_decimal(170)])
    assert q == pytest.approx([2 / 3, 10 / 27], **APPROX)
    assert dv.overround(q) == pytest.approx(1 / 27, **APPROX)
    # multiplicative: (2/3)/(28/27) = 9/14, (10/27)/(28/27) = 5/14
    assert dv.multiplicative(q) == pytest.approx([9 / 14, 5 / 14], **APPROX)
    # additive: subtract (1/27)/2 = 1/54 -> 35/54, 19/54
    assert dv.additive(q) == pytest.approx([35 / 54, 19 / 54], **APPROX)
    # Shin equals additive for two outcomes
    assert dv.shin(q) == pytest.approx([35 / 54, 19 / 54], abs=1e-12)
    assert dv.devig_decimal(["1.5", "2.7"], "multiplicative") == pytest.approx(
        [9 / 14, 5 / 14], **APPROX
    )


def test_power_exact_two_way():
    # true p = (0.36, 0.64), k = 2 -> book q = (0.6, 0.8): decimal odds 5/3 and 1.25
    q = dv.implied([Decimal(5) / 3, "1.25"])
    assert dv.power_exponent(q) == pytest.approx(2.0, abs=1e-12)
    assert dv.power(q) == pytest.approx([0.36, 0.64], **APPROX)


def test_power_exact_three_way():
    # p = (0.25, 0.25, 0.5), k = 2 -> q = (0.5, 0.5, sqrt(0.5))
    q = [0.5, 0.5, math.sqrt(0.5)]
    assert dv.power_exponent(q) == pytest.approx(2.0, abs=1e-12)
    assert dv.power(q) == pytest.approx([0.25, 0.25, 0.5], **APPROX)


def test_power_underround_has_k_below_one():
    # p = (0.25, 0.75) = q ** 0.5 -> q = (1/16, 9/16), sum 10/16 < 1
    q = [1 / 16, 9 / 16]
    assert dv.power_exponent(q) == pytest.approx(0.5, abs=1e-12)
    assert dv.power(q) == pytest.approx([0.25, 0.75], **APPROX)


def test_power_no_vig_is_identity():
    assert dv.power([0.3, 0.7]) == pytest.approx([0.3, 0.7], **APPROX)


def _shin_forward(p, z):
    # Shin: q_i^2 / S = (1-z) p_i^2 + z p_i with S = sum q_i  =>  S = (sum sqrt(...))^2
    r = [math.sqrt((1 - z) * x * x + z * x) for x in p]
    s = sum(r) ** 2
    return [math.sqrt(s) * x for x in r]


def test_shin_round_trip_three_way():
    p, z = [0.5, 0.3, 0.2], 0.02
    q = _shin_forward(p, z)
    assert sum(q) > 1
    assert dv.shin(q) == pytest.approx(p, abs=1e-9)
    assert dv.shin_z(q) == pytest.approx(z, abs=1e-9)


def test_methods_order_longshot_shading():
    # power and Shin shade the long shot more than multiplicative does
    q = dv.implied([dv.american_to_decimal(-400), dv.american_to_decimal(300)])
    long_m = dv.multiplicative(q)[1]
    assert dv.power(q)[1] < long_m
    assert dv.shin(q)[1] < long_m


@pytest.mark.parametrize("method", dv.METHODS)
def test_all_methods_sum_to_one(method):
    q = dv.implied(["1.80", "3.90", "4.60"])
    assert math.fsum(dv.devig(q, method)) == pytest.approx(1.0, abs=1e-12)


def test_additive_rejects_negative():
    with pytest.raises(ValueError):
        dv.additive([0.95, 0.12, 0.03])


def test_unknown_method():
    with pytest.raises(ValueError):
        dv.devig([0.5, 0.55], "nope")  # type: ignore[arg-type]


def test_consensus_weighted_hand_computed():
    # book a: q = (0.6, 0.8) -> power (0.36, 0.64); book b: -110/-110 -> (0.5, 0.5)
    a = dv.BookQuote("A", (Decimal(5) / 3, Decimal("1.25")))
    b = dv.BookQuote.from_american("b", [-110, -110])
    c = dv.consensus([a, b], method="power", weights={"a": 3.0}, default_weight=1.0)
    # (3*0.36 + 1*0.5)/4 = 0.395, (3*0.64 + 0.5)/4 = 0.605
    assert c.probs == pytest.approx((0.395, 0.605), **APPROX)
    assert c.weights == {"a": 3.0, "b": 1.0}
    assert c.per_book["a"] == pytest.approx((0.36, 0.64), **APPROX)


def test_consensus_zero_weight_drops_book():
    a = dv.BookQuote("A", (Decimal(5) / 3, Decimal("1.25")))
    b = dv.BookQuote.from_american("B", [-110, -110])
    c = dv.consensus([a, b], weights={"b": 0.0})
    assert c.probs == pytest.approx((0.36, 0.64), **APPROX)
    assert "b" in c.per_book and "b" not in c.weights
    with pytest.raises(ValueError):
        dv.consensus([b], weights={"b": 0.0})


def test_consensus_rejects_mismatched_outcomes_and_duplicates():
    a = dv.BookQuote.from_american("a", [-110, -110])
    with pytest.raises(ValueError):
        dv.consensus([a, dv.BookQuote("b", (Decimal(2), Decimal(3), Decimal(4)))])
    with pytest.raises(ValueError):
        dv.consensus([a, dv.BookQuote.from_american("A", [-110, -110])])


def test_consensus_from_repo_config(cfg):
    d = cfg.settings.models.devig
    assert d.book_weights["pinnacle"] > d.book_weights["draftkings"]
    quotes = [
        dv.BookQuote.from_american("pinnacle", [-150, 135]),
        dv.BookQuote.from_american("draftkings", [-160, 135]),
        dv.BookQuote.from_american("someotherbook", [-155, 130]),
    ]
    c = dv.consensus_from_cfg(quotes, d)
    assert math.fsum(c.probs) == pytest.approx(1.0, abs=1e-12)
    assert c.weights["someotherbook"] == d.default_weight


def test_devig_cfg_validation():
    with pytest.raises(ValueError):
        DevigCfg(book_weights={"Pinnacle": 1.0})
    with pytest.raises(ValueError):
        DevigCfg(book_weights={"x": -1.0})
    with pytest.raises(ValueError):
        DevigCfg(method="bogus")  # type: ignore[arg-type]
