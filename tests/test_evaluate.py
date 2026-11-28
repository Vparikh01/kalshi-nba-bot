import math

import numpy as np
import polars as pl
import pytest

from knba.models import evaluate as ev


def test_brier_hand_computed():
    # (0.8-1)^2=0.04, (0.3-0)^2=0.09, (0.5-1)^2=0.25 -> mean 0.38/3
    assert ev.brier([1, 0, 1], [0.8, 0.3, 0.5]) == pytest.approx(0.38 / 3)
    assert ev.brier([1, 0], [1.0, 0.0]) == 0.0


def test_log_loss_hand_computed():
    expect = -(math.log(0.8) + math.log(0.7) + math.log(0.5)) / 3
    assert ev.log_loss([1, 0, 1], [0.8, 0.3, 0.5]) == pytest.approx(expect)
    # clipped: a certain miss is finite
    assert ev.log_loss([1], [0.0]) == pytest.approx(-math.log(ev.EPS))


def test_weights():
    assert ev.brier([1, 0], [0.5, 0.0], weights=[3, 1]) == pytest.approx(0.75 * 0.25)


@pytest.mark.parametrize(
    ("y", "p"), [([1, 2], [0.5, 0.5]), ([1], [1.2]), ([1, 0], [0.5]), ([], [])]
)
def test_bad_inputs(y, p):
    with pytest.raises(ValueError):
        ev.brier(y, p)


def test_calibration_table_buckets_and_groups():
    df = pl.DataFrame(
        {
            "y": [0, 1, 1, 1, 0, 0],
            "p": [0.0, 0.05, 0.95, 1.0, 0.55, 0.6],
            "phase": ["a", "a", "a", "b", "b", "b"],
        }
    )
    t = ev.calibration_table(df, "y", "p", bins=(0, 0.5, 1))
    assert t["bucket"].to_list() == ["0.00-0.50", "0.50-1.00"]
    assert t["n"].to_list() == [2, 4]
    assert t["observed"].to_list() == pytest.approx([0.5, 0.5])
    assert t["mean_pred"].to_list() == pytest.approx([0.025, 0.775])
    g = ev.calibration_table(df, "y", "p", bins=(0, 0.5, 1), by="phase")
    assert g.filter(pl.col("phase") == "b")["n"].to_list() == [3]


def test_score_table_compares_models_on_same_rows():
    df = pl.DataFrame(
        {
            "y": [1, 0, 1, 0],
            "good": [0.9, 0.1, 0.8, 0.2],
            "bad": [0.5, 0.5, None, 0.5],
            "g": ["x", "x", "y", "y"],
        }
    )
    t = ev.score_table(df, "y", ["good", "bad"], by="g")
    allrows = t.filter(pl.col("group") == "all")
    assert allrows["n"].to_list() == [3, 3]  # null row dropped for both
    b = dict(zip(allrows["model"], allrows["brier"], strict=True))
    assert b["good"] < b["bad"] == pytest.approx(0.25)
    assert set(t["group"]) == {"all", "x", "y"}


def test_ece_perfectly_calibrated_is_small():
    rng = np.random.default_rng(0)
    p = rng.uniform(size=200_000)
    y = (rng.uniform(size=p.size) < p).astype(int)
    assert ev.expected_calibration_error(pl.DataFrame({"y": y, "p": p}), "y", "p") < 0.01
