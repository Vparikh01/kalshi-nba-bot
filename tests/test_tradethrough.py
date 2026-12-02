"""Trade-through fill rule: fills need a strictly lower print, no look-ahead, cap respected."""

from __future__ import annotations

from decimal import Decimal

import polars as pl

from knba.research.tradethrough import US, Params, score, simulate
from knba.sim.fees import FeeSchedule
from tests.conftest import REPO

WS = 1_000 * US
WE = WS + 23 * 3600 * US


def _t(rows):
    # rows: (seconds after ws, yes_price, count in contracts, taker_outcome_side)
    return pl.DataFrame(
        [
            {
                "ticker": "KXNBAGAME-26NOV20BOSNYK-NYK",
                "game": "26NOV20BOSNYK",
                "ts": WS + int(s * US),
                "ws": WS,
                "we": WE,
                "yes_price": y,
                "no_price": 10_000 - y,
                "count": c * 100,
                "taker_outcome_side": side,
                "result": "no",
            }
            for s, y, c, side in rows
        ]
    )


P = Params(side="no", min_price=9000, max_price=9900, mode="join")


def test_join_fills_only_on_strictly_lower_print():
    t = _t(
        [
            (-30, 700, 5, "yes"),  # NO bid seen at 93c before the window
            (65, 700, 10, "yes"),  # another hit at 93c: same price as our join bid, no fill
            (70, 800, 4, "yes"),  # hit at NO 92c < 93c: trade-through, fill 4 at 93c
        ]
    )
    f = simulate(t, P)
    assert f["count"].to_list() == [400] and f["price"].to_list() == [9300]


def test_no_look_ahead_quote_uses_only_earlier_trades():
    # the first bid information arrives inside the first minute; the 0s decision has none,
    # so a trade-through in [2s, 62s) cannot fill; the 60s decision can use it
    t = _t([(10, 700, 5, "yes"), (30, 800, 5, "yes"), (90, 900, 3, "yes")])
    f = simulate(t, P)
    # decision at 60s sees last NO bid 92c (the 30s print) -> bid 92c; the 90s print is NO 91c
    assert f["ts"].to_list() == [WS + 90 * US]
    assert f["price"].to_list() == [9200] and f["count"].to_list() == [300]


def test_improve_fills_on_print_at_old_best_and_respects_cap():
    p = Params(side="no", min_price=9000, max_price=9900, mode="improve")
    t = _t([(-30, 700, 5, "yes"), (-20, 500, 1, "no"), (65, 700, 80, "yes"), (66, 700, 80, "yes")])
    f = simulate(t, p, cap=100 * 100)
    # improve 93c -> 94c (ask 95c), prints at 93c fill us; 80 + 20 then capped
    assert f["price"].unique().to_list() == [9400]
    assert f["count"].to_list() == [8000, 2000]


def test_score_pnl_and_fee():
    fs = FeeSchedule.load(REPO / "config" / "fees.yaml")
    t = _t([(-30, 700, 5, "yes"), (70, 800, 4, "yes")])
    s = score(simulate(t, P), fs, "quadratic_with_maker_fees", Decimal(1))
    fee = fs.fee("quadratic_with_maker_fees", "maker", 9300, 400, rounding="direct")
    # NO won: (1.00 - 0.93) * 4 contracts = $0.28 = 280,000 micro-$
    assert int(s["pnl_gross"][0]) == 280_000
    assert int(s["pnl"][0]) == 280_000 - int(fee * 1_000_000)


def test_improve_never_bids_below_best_bid_when_estimates_cross():
    p = Params(side="no", min_price=9000, max_price=9900, mode="improve")
    # stale-but-fresh NO ask estimate 80c (lift at -100s) below the NO bid estimate 93c
    t = _t([(-100, 2000, 1, "no"), (-30, 700, 5, "yes"), (70, 800, 4, "yes")])
    f = simulate(t, p)
    assert f["price"].to_list() == [9300]  # joined at the bid, not 79c


def test_same_timestamp_trades_are_order_independent():
    # two prints at the same instant set the bid estimate and both trade through a capped bid:
    # the result must not depend on the order the rows arrive in
    rows = [(-30, 700, 5, "yes"), (10, 600, 5, "yes"), (10, 800, 5, "yes")]
    rows += [(70, 900, 80, "yes"), (70, 950, 80, "yes")]
    t = _t(rows).with_columns(trade_id=pl.Series([f"t{i}" for i in range(len(rows))]))
    out = set()
    for seed in range(8):
        f = simulate(t.sample(fraction=1.0, shuffle=True, seed=seed), P)
        out.add(tuple(zip(f["price"].to_list(), f["count"].to_list(), strict=True)))
    assert len(out) == 1
