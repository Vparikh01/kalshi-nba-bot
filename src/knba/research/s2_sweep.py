"""Wider sweep of the pregame favorite strategy (S2) on training seasons only.

    uv run python -m knba.research.s2_sweep

``research/tradethrough.py`` tested S2 only at 90c or more and only from 24h to 1h before
tip-off. This widens it in the directions PLAN.md and the recording schedule care about:

* **Price floor down to 50c**, which is PLAN.md's original S2 ("favorite side at 50c+"), and
  the in-between floors that would make more games qualify.
* **Other windows** before tip-off (the last hour, the last 6 h, 48 h).
* **Return by fill-price bucket**, so a floor's result can be split into the part that comes
  from 92c+ fills and the part that is new.
* **Stability across two training periods** (2025 playoffs, then the 2025-26 season and its
  playoffs), as a check that uses no test-season games.

Same pessimistic trade-through fill rule, fees and 100-contract cap as ``tradethrough.py``.
Only games before ``TEST_FROM`` are read: the 2026-27 season was already scored once there,
and this sweep is many more looks, so it is not scored on it again.
"""

from __future__ import annotations

import itertools
import json
from datetime import date
from pathlib import Path

import polars as pl

from knba.config import load_config
from knba.data.episodes import game_date, game_key
from knba.research.tradethrough import SERIES, TEST_FROM, Params, score, simulate, summarize
from knba.sim.fees import FeeSchedule

US = 1_000_000
HOUR_US = 3600 * US
WINDOWS = [(24, 1), (48, 1), (24, 6), (6, 1), (1, 0), (48, 0)]  # hours before tip: (start, end)
FLOORS = [5000, 6000, 7000, 8000, 8500, 8800, 9000, 9200]
SPLIT = date(2025, 10, 1)  # period A: before (2025 playoffs); period B: from (2025-26)
BUCKETS = [5000, 6000, 7000, 8000, 8500, 9000, 9200, 9400, 10_000]


def load(root: str, start_h: int, end_h: int) -> pl.DataFrame:
    cfg = load_config(f"{root}/config/settings.yaml")
    h = cfg.path("external") / "kalshi_hist"
    to_us = lambda c: pl.col(c).str.to_datetime(time_zone="UTC", time_unit="us").dt.epoch("us")  # noqa: E731
    games = pl.read_parquet(h / "games.parquet").select("event_ticker", start=to_us("start_date"))
    m = (
        pl.read_parquet(h / "markets" / f"{SERIES}.parquet")
        .filter(pl.col("result").is_in(["yes", "no"]))
        .select("ticker", "event_ticker", "result")
        .join(games, on="event_ticker")
    )
    t = (
        pl.scan_parquet(h / "trades" / SERIES / "*.parquet")
        .filter(~pl.col("is_block_trade"))
        .select(
            "trade_id",
            "ticker",
            "created_time",
            "yes_price",
            "no_price",
            "count",
            "taker_outcome_side",
        )
        .with_columns(ts=to_us("created_time"))
        .join(m.lazy(), on="ticker")
        .with_columns(ws=pl.col("start") - start_h * HOUR_US, we=pl.col("start") - end_h * HOUR_US)
        .filter((pl.col("ts") >= pl.col("ws") - 3 * HOUR_US) & (pl.col("ts") < pl.col("we")))
        .drop("created_time", "event_ticker", "start")
        .collect()
    )
    t = t.with_columns(game=pl.col("ticker").map_elements(game_key, return_dtype=pl.String))
    keep = [g for g in t["game"].unique().to_list() if game_date(g) < TEST_FROM]
    return t.filter(pl.col("game").is_in(keep))


def both_sides(t: pl.DataFrame, floor: int, fs, fee_type, mult) -> pl.DataFrame:
    """YES on the favorite's market and NO on the underdog's: the strategy quotes both."""
    return pl.concat(
        [
            score(simulate(t, Params(side=sd, min_price=floor, mode="improve")), fs, fee_type, mult)
            for sd in ("yes", "no")
        ]
    )


def roi(s: pl.DataFrame) -> float | None:
    cap = float((s["price"].cast(pl.Int64) * s["contracts"]).sum())
    return float(s["pnl"].sum()) / cap * 100 if cap else None


def run(root: str = ".", out: str = "reports/M4_s2_sweep") -> dict:
    cfg = load_config(f"{root}/config/settings.yaml")
    fs = FeeSchedule.load(cfg.root / "config" / "fees.yaml")
    ser = pl.read_parquet(cfg.path("external") / "kalshi_hist" / "series.parquet")
    r = ser.filter(pl.col("series_ticker") == SERIES).row(0, named=True)
    fee_type, mult = fs.resolve(SERIES, r["fee_type"], r["fee_multiplier"])
    rows, buckets, periods = [], [], []
    n_games = {}
    for (sh, eh), floor in itertools.product(WINDOWS, FLOORS):
        key = (sh, eh)
        if key not in n_games:
            t = load(root, sh, eh)
            games = sorted(t["game"].unique().to_list())
            n_games[key] = (t, games)
        t, games = n_games[key]
        s = both_sides(t, floor, fs, fee_type, mult)
        rows.append(
            {"window": f"{sh}h-{eh}h", "floor_c": floor // 100, "games": len(games)}
            | summarize(s, games)
            | {"roi_pct": roi(s) if s.height else None}
        )
        if floor == FLOORS[0]:
            s = s.with_columns(bucket=pl.col("price").cut(BUCKETS, left_closed=True))
            for b, part in s.group_by("bucket"):
                gs = sorted(part["game"].unique().to_list())
                buckets.append(
                    {"window": f"{sh}h-{eh}h", "bucket": str(b[0])}
                    | summarize(part, gs)
                    | {"roi_pct": roi(part)}
                )
        if key == (24, 1):
            for name, cond in (("A_2025_playoffs", True), ("B_2025_26", False)):
                gs = [g for g in games if (game_date(g) < SPLIT) == cond]
                part = both_sides(t.filter(pl.col("game").is_in(gs)), floor, fs, fee_type, mult)
                periods.append(
                    {"period": name, "floor_c": floor // 100, "games": len(gs)}
                    | summarize(part, gs)
                    | {"roi_pct": roi(part) if part.height else None}
                )
    o = Path(root) / out
    o.mkdir(parents=True, exist_ok=True)
    grid = pl.DataFrame(rows, infer_schema_length=None)
    bk = pl.DataFrame(buckets, infer_schema_length=None).sort("window", "bucket")
    per = pl.DataFrame(periods, infer_schema_length=None)
    grid.write_csv(o / "grid.csv")
    bk.write_csv(o / "buckets.csv")
    per.write_csv(o / "periods.csv")
    meta = {
        "series": SERIES,
        "games_before": TEST_FROM.isoformat(),
        "config_hash": cfg.config_hash(),
        "fees_verified": fs.verified,
        "windows": [f"{a}h-{b}h" for a, b in WINDOWS],
        "floors_c": [f // 100 for f in FLOORS],
    }
    (o / "summary.json").write_text(json.dumps(meta, indent=1))
    return {"grid": grid, "buckets": bk, "periods": per, "meta": meta}


if __name__ == "__main__":
    pl.Config.set_tbl_rows(100)
    pl.Config.set_tbl_cols(20)
    res = run()
    cols = ["games_filled", "contracts", "ret_c", "lo_c", "hi_c", "net_usd", "roi_pct"]
    cols += ["games_lost", "worst_game_usd"]
    print(res["grid"].select("window", "floor_c", *cols))
    print(res["buckets"].select("window", "bucket", *cols))
    print(res["periods"].select("period", "floor_c", *cols))
