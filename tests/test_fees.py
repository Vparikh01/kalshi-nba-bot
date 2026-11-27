"""Golden fee tests, hand-computed from fee = coef * C * P * (1 - P)."""

from decimal import Decimal

import polars as pl
import pytest

from knba.sim.fees import FeeSchedule
from tests.conftest import REPO


@pytest.fixture(scope="module")
def fs():
    return FeeSchedule.load(REPO / "config" / "fees.yaml")


@pytest.mark.parametrize(
    ("fee_type", "role", "price", "count", "rounding", "expected"),
    [
        # 1 contract at 50c, taker: 0.07 * 1 * 0.25 = 0.0175
        ("quadratic_with_maker_fees", "taker", 5000, 100, "exact", Decimal("0.0175")),
        ("quadratic_with_maker_fees", "taker", 5000, 100, "direct", Decimal("0.0175")),
        ("quadratic_with_maker_fees", "taker", 5000, 100, "fcm", Decimal("0.02")),
        # maker at 50c: 0.0175 * 0.25 = 0.004375
        ("quadratic_with_maker_fees", "maker", 5000, 100, "exact", Decimal("0.004375")),
        ("quadratic_with_maker_fees", "maker", 5000, 100, "direct", Decimal("0.0044")),
        ("quadratic_with_maker_fees", "maker", 5000, 100, "fcm", Decimal("0.01")),
        # 100 contracts at 40c taker: 0.07 * 100 * 0.24 = 1.68
        ("quadratic_with_maker_fees", "taker", 4000, 10000, "exact", Decimal("1.68")),
        # 12.5 contracts at 90c taker: 0.07 * 12.5 * 0.09 = 0.07875
        ("quadratic", "taker", 9000, 1250, "exact", Decimal("0.07875")),
        ("quadratic", "taker", 9000, 1250, "direct", Decimal("0.0788")),
        # plain quadratic series charge no maker fee
        ("quadratic", "maker", 5000, 10000, "exact", Decimal("0")),
        # combo maker: 0.035 * 10 * 0.25 = 0.0875
        ("quadratic_with_combo_maker_fees", "maker", 5000, 1000, "exact", Decimal("0.0875")),
        # 1c contract: 0.07 * 1 * 0.01 * 0.99 = 0.000693
        ("quadratic_with_maker_fees", "taker", 100, 100, "exact", Decimal("0.000693")),
        ("quadratic_with_maker_fees", "taker", 100, 100, "fcm", Decimal("0.01")),
    ],
)
def test_golden(fs, fee_type, role, price, count, rounding, expected):
    assert fs.fee(fee_type, role, price, count, rounding=rounding) == expected


def test_trade_fee_rounds_up_to_quantum(fs):
    # maker 1 contract at 33c: 0.0175 * 0.33 * 0.67 = 0.00386925 -> 0.003870
    assert fs.fee("quadratic_with_maker_fees", "maker", 3300, 100) == Decimal("0.003870")


def test_multiplier_and_zero_maker_counterfactual(fs):
    assert fs.fee("quadratic_with_maker_fees", "taker", 5000, 100, multiplier=2) == Decimal("0.035")
    assert fs.fee("quadratic_with_maker_fees", "maker", 5000, 100, maker_fees=False) == 0


def test_overrides_and_unknown_type(fs):
    import dataclasses

    fs2 = dataclasses.replace(fs, overrides={"S": {"fee_type": "quadratic", "multiplier": "0.5"}})
    assert fs2.resolve("S", "quadratic_with_maker_fees", 1) == ("quadratic", Decimal("0.5"))
    with pytest.raises(ValueError):
        fs.resolve("X", "flat", 1)


def test_rejects_out_of_range_price(fs):
    with pytest.raises(ValueError):
        fs.fee("quadratic", "taker", 10001, 100)


def test_schedule_metadata(fs):
    assert fs.source.startswith("https://") and fs.verified is False


@pytest.mark.parametrize("rounding", ["exact", "direct", "fcm"])
@pytest.mark.parametrize(
    "fee_type", ["quadratic", "quadratic_with_maker_fees", "quadratic_with_combo_maker_fees"]
)
@pytest.mark.parametrize("role", ["taker", "maker"])
def test_vectorized_fee_matches_scalar(fs, rounding, fee_type, role):
    import random

    rng = random.Random(7)
    prices = [0, 1, 100, 3300, 5000, 9999, 10000] + [rng.randint(0, 10000) for _ in range(300)]
    counts = [1, 100, 1250, 3_000_000_000] + [rng.randint(1, 10**8) for _ in range(303)]
    df = pl.DataFrame({"p": prices, "c": counts})
    got = df.select(
        fs.fee_expr(fee_type, role, pl.col("p"), pl.col("c"), rounding=rounding).alias("f")
    )["f"].to_list()
    want = [
        int(fs.fee(fee_type, role, p, c, rounding=rounding) * 1_000_000)
        for p, c in zip(prices, counts, strict=True)
    ]
    assert got == want
