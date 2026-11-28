"""End to end: synthetic curated days -> episodes -> walk-forward and holdout runs."""

from __future__ import annotations

import json

import polars as pl
import pytest
import yaml

from knba.data.episodes import Catalog, game_date, game_key
from knba.data.schemas import TABLES, frame
from knba.run import backtest as bt
from tests.conftest import REPO

S = 1_000_000_000
# five games on five dates; with holdout_days=2 the last two dates are the holdout
GAMES = ["26NOV20BOSNYK", "26NOV21MIAORL", "26NOV22LALGSW", "26NOV23DENPHX", "26NOV24CHIDET"]


def _book_rows(m, t):
    base = {"conn": "c", "n": 1, "seq": 1, "clock": None, "exch_ts_ms": None}
    rows = [
        base
        | {
            "recv_ns": t,
            "market": m,
            "kind": "snapshot",
            "side": None,
            "price": None,
            "delta": None,
            "size_after": None,
        }
    ]
    for side, p, s in (("yes", 4000, 1000), ("no", 5400, 1000)):  # 40c bid / 46c ask
        rows.append(
            base
            | {
                "recv_ns": t,
                "market": m,
                "kind": "level",
                "side": side,
                "price": p,
                "delta": s,
                "size_after": s,
            }
        )
    return rows


def _trade(m, t, yes_price, count, side, tid):
    return {
        "recv_ns": t,
        "trade_id": tid,
        "market": m,
        "yes_price": yes_price,
        "no_price": 10000 - yes_price,
        "count": count,
        "taker_outcome_side": side,
        "taker_book_side": "bid",
        "is_block_trade": False,
        "exch_ts_ms": None,
    }


@pytest.fixture
def world(cfg):
    cur = cfg.path("curated") / "kalshi"
    hist = cfg.path("external") / "kalshi_hist"
    hist.mkdir(parents=True)
    pl.DataFrame(
        [
            {
                "series_ticker": "KXNBAGAME",
                "fee_type": "quadratic_with_maker_fees",
                "fee_multiplier": "1",
            }
        ]
    ).write_parquet(hist / "series.parquet")
    markets = []
    for i, g in enumerate(GAMES):
        day = game_date(g).isoformat()
        m = f"KXNBAGAME-{g}-{g[-3:]}"
        t0 = (1_795_000_000 + i * 86_400) * S
        book = _book_rows(m, t0)
        # sellers hit the 40c YES bid repeatedly; buyers lift the NO bid (taker YES at 46c)
        trades = [_trade(m, t0 + k * S, 4000, 800, "no", f"{g}a{k}") for k in range(1, 6)]
        trades += [
            _trade(m, t0 + k * S + S // 2, 4600, 800, "yes", f"{g}b{k}") for k in range(1, 6)
        ]
        tables = {name: [] for name in TABLES}
        tables["book_events"] = book
        tables["trades"] = trades
        for name, schema in TABLES.items():
            p = cur / name / f"date={day}.parquet"
            p.parent.mkdir(parents=True, exist_ok=True)
            frame(tables[name], schema).write_parquet(p)
        markets.append({"ticker": m, "result": "yes" if i % 2 == 0 else "no"})
    (hist / "markets").mkdir()
    pl.DataFrame(markets).write_parquet(hist / "markets" / "KXNBAGAME.parquet")
    scfg = yaml.safe_load((REPO / "config/strategies/maker_fv.yaml").read_text())
    scfg["series"] = ["KXNBAGAME"]
    scfg["grid"] = {"half_spread": [100, 200]}
    scfg["walk_forward_folds"] = 3
    p = cfg.root / "maker_fv.yaml"
    p.write_text(yaml.safe_dump(scfg))
    return cfg, p


def test_catalog_orders_games_and_loads_rows(world):
    cfg, _ = world
    cat = Catalog(cfg)
    assert cat.games(["KXNBAGAME"]) == GAMES
    rows = list(cat.rows(GAMES[0], ["KXNBAGAME"]))
    assert [r.kind for r in rows[:3]] == ["book"] * 3 and rows[3].kind == "trade"
    assert [r.t for r in rows] == sorted(r.t for r in rows)
    assert cat.results(GAMES[1]) == {f"KXNBAGAME-{GAMES[1]}-ORL": "no"}
    assert game_key("KXNBASPREAD-26NOV28MIANYK-MIA5") == "26NOV28MIANYK"


def test_holdout_split_is_last_n_days():
    train, hold = bt.split_holdout(GAMES, holdout_days=2)
    assert train == GAMES[:3] and hold == GAMES[3:]


def test_walk_forward_never_touches_holdout_and_is_deterministic(world, tmp_path):
    cfg, scfg = world
    object.__setattr__(cfg.settings.backtest, "holdout_days", 2)
    a = bt.run(cfg, scfg, holdout=False, out_root=tmp_path / "a")
    b = bt.run(cfg, scfg, holdout=False, out_root=tmp_path / "b")
    assert a["games_train"] == 3 and a["games_holdout"] == 2
    seen = {g for w in a["walk_forward"] for g in w["test_games"]}
    assert seen.isdisjoint(GAMES[3:])
    strip = lambda m: {k: v for k, v in m.items() if k != "out"}  # noqa: E731
    assert strip(a) == strip(b)
    assert a["git_sha"] and a["config_hash"] and a["strategy_config_hash"]
    fills = pl.read_parquet(f"{a['out']}/fills.parquet")
    assert set(fills["game"]) <= set(GAMES[:3])
    assert {"mo_60s", "pnl_micro", "phase", "pbucket"} <= set(fills.columns)


def test_holdout_run_evaluates_gate(world, tmp_path):
    cfg, scfg = world
    object.__setattr__(cfg.settings.backtest, "holdout_days", 2)
    h = bt.run(cfg, scfg, holdout=True, out_root=tmp_path)
    assert h["mode"] == "holdout" and h["games_holdout"] == 2
    g4 = h["gate_g4"]
    assert set(g4["checks"]) == {
        "net_pnl_positive",
        "mean_60s_markout_nonnegative",
        "holds_under_prorata_queue",
        "holds_under_plus_100ms",
        "no_game_over_25pct",
    }
    # two holdout games can't satisfy "no game > 25% of PnL"
    assert g4["pass"] is False
    summary = json.loads((tmp_path / "maker_fv").glob("*/summary.json").__next__().read_text())
    assert summary["params"]["half_spread"] == 200  # fixed params, no grid on the holdout
