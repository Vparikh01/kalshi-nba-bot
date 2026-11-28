"""M2 research math on a tiny synthetic history with hand-computed answers."""

import polars as pl
import pytest

from knba.research import m2
from knba.sim.fees import FeeSchedule
from tests.conftest import REPO


def _write(root, trades, markets, games, fee_type="quadratic_with_maker_fees"):
    (root / "markets").mkdir(parents=True)
    (root / "trades" / "S").mkdir(parents=True)
    pl.DataFrame(markets).write_parquet(root / "markets" / "S.parquet")
    pl.DataFrame(games).write_parquet(root / "games.parquet")
    pl.DataFrame(
        [
            {
                "series_ticker": "S",
                "title": "t",
                "scope": "Game",
                "fee_type": fee_type,
                "fee_multiplier": "1",
                "fetched_at": "x",
            }
        ]
    ).write_parquet(root / "series.parquet")
    for tk in {t["ticker"] for t in trades}:
        rows = [t for t in trades if t["ticker"] == tk]
        pl.DataFrame(
            rows,
            schema={
                "trade_id": pl.Utf8,
                "ticker": pl.Utf8,
                "created_time": pl.Utf8,
                "yes_price": pl.Int64,
                "no_price": pl.Int64,
                "count": pl.Int64,
                "taker_outcome_side": pl.Utf8,
                "taker_book_side": pl.Utf8,
                "is_block_trade": pl.Boolean,
                "source": pl.Utf8,
            },
            orient="row",
        ).write_parquet(root / "trades" / "S" / f"{tk}.parquet")


def _t(tid, tk, ts, yes, count, side, block=False):
    return {
        "trade_id": tid,
        "ticker": tk,
        "created_time": ts,
        "yes_price": yes,
        "no_price": 10000 - yes,
        "count": count,
        "taker_outcome_side": side,
        "taker_book_side": "bid",
        "is_block_trade": block,
        "source": "historical",
    }


@pytest.fixture
def hist(tmp_path):
    root = tmp_path / "kalshi_hist"
    markets = [
        {
            "ticker": "A",
            "event_ticker": "S-26MAR19MILUTA",
            "series_ticker": "S",
            "result": "yes",
            "close_time": "2026-03-20T03:30:00Z",
        },
        {
            "ticker": "B",
            "event_ticker": "S-26MAR20BOSNYK",
            "series_ticker": "S",
            "result": "no",
            "close_time": "2026-03-21T03:30:00Z",
        },
    ]
    games = [
        {
            "event_ticker": "S-26MAR19MILUTA",
            "milestone_id": "m1",
            "start_date": "2026-03-20T01:00:00Z",
            "series_ticker": "S",
        },
        {
            "event_ticker": "S-26MAR20BOSNYK",
            "milestone_id": "m2",
            "start_date": "2026-03-21T01:00:00Z",
            "series_ticker": "S",
        },
    ]
    trades = [
        # game 1 (YES wins): taker buys YES at 40c, 10 contracts, 2 days before tip
        _t("1", "A", "2026-03-18T01:00:00Z", 4000, 1000, "yes"),
        # taker buys NO at 30c (yes 70c), 5 contracts, in-game
        _t("2", "A", "2026-03-20T02:00:00Z", 7000, 500, "no"),
        # final 10 minutes
        _t("3", "A", "2026-03-20T03:25:00Z", 9500, 100, "yes"),
        # block trade: excluded
        _t("4", "A", "2026-03-20T02:00:00Z", 5000, 100000, "yes", block=True),
        # game 2 (NO wins): taker buys YES at 60c, 2 contracts, 30 min before tip
        _t("5", "B", "2026-03-21T00:30:00Z", 6000, 200, "yes"),
    ]
    _write(root, trades, markets, games)
    return root


def test_panel_hand_computed(hist):
    fs = FeeSchedule.load(REPO / "config" / "fees.yaml")
    p = m2.build_panel(hist, fs)
    tk = p.filter(pl.col("role") == "taker")
    mk = p.filter(pl.col("role") == "maker")
    # gross is zero-sum between taker and maker
    assert int(tk["pnl_gross"].sum()) == -int(mk["pnl_gross"].sum())
    # taker pnl (micro-$): t1 +6.00 (10 x 0.60); t2 -1.50 (5 x -0.30); t3 +0.05; t5 -1.20
    assert int(tk["pnl_gross"].sum()) == 6_000_000 - 1_500_000 + 50_000 - 1_200_000
    assert int(tk["trades"].sum()) == 4  # block trade excluded
    # trade 1 fees: taker 0.07*10*0.24 = 0.168; maker 0.0175*10*0.24 = 0.042
    t1 = p.filter(pl.col("tte") == ">24h")
    assert int(t1.filter(pl.col("role") == "taker")["fee_direct"].sum()) == 168_000
    assert int(t1.filter(pl.col("role") == "maker")["fee_direct"].sum()) == 42_000
    assert int(t1.filter(pl.col("role") == "maker")["fee_nomaker"].sum()) == 0
    # sides and buckets: trade 2 maker is long YES at 70c
    t2m = p.filter((pl.col("tte") == "in-game") & (pl.col("role") == "maker"))
    assert t2m.select("side", "pbucket").row(0) == ("yes", 7)
    assert set(p["tte"]) == {">24h", "in-game", "final10m", "pregame<1h"}
    assert set(p["season"]) == {"2025-26"}


def test_returns_table_and_bootstrap_determinism(hist):
    fs = FeeSchedule.load(REPO / "config" / "fees.yaml")
    p = m2.build_panel(hist, fs)
    a = m2.returns_table(p, ["role"], None, min_games=1)
    b = m2.returns_table(p, ["role"], None, min_games=1)
    assert a.equals(b)
    taker = a.filter(pl.col("role") == "taker").row(0, named=True)
    # $3.35 over 18 contracts (10 + 5 + 1 + 2) -> 18.6c per contract
    assert taker["ret_c"] == pytest.approx(335 / 18, rel=1e-12)
    assert taker["lo_c"] <= taker["ret_c"] <= taker["hi_c"]
    assert m2.returns_table(p, ["role"], None, min_games=3).is_empty()


def test_calibration(hist):
    cal = m2.build_calibration(hist)
    t = m2.calibration_table(cal, ["tte"], min_games=1)
    pre = t.filter(pl.col("tte") == "pregame<1h").row(0, named=True)
    assert pre["avg_price"] == pytest.approx(0.60) and pre["win_rate"] == 0.0


def test_bootstrap_is_order_independent():
    import polars as pl

    p = pl.DataFrame({"game": list("abcdefgh"), "n": [1, -2, 3, 4, -5, 6, 7, -1], "d": [2] * 8})
    a = m2.cluster_bootstrap_ratio(p, "n", "d", n_boot=200)
    b = m2.cluster_bootstrap_ratio(p.reverse(), "n", "d", n_boot=200)
    assert a == b
