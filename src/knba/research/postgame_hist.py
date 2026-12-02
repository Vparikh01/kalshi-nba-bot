"""Historical trade-through test of late/post-game bids on the decided side (M2 lead 2).

    uv run python -m knba.research.postgame_hist

M2 saw makers buying the favorite at 90c+ in the last 10 minutes before market close earn
+2.4 to +2.7c after fees, mostly after the final buzzer. Kalshi's history has no buzzer time,
so this tests a rule a live strategy can apply without a game feed: quote from ``tip-off +
start_min`` until the market closes, on the side whose best bid is at least ``min_price``.
The live strategy (``strategy/postgame_winner.py``) waits for the ESPN final instead, which is
safer; this proxy also catches decided-looking late-game prices, so it carries more risk.

Fills use the same pessimistic trade-through rule as ``research/tradethrough.py`` (a fill only
when a later trade prints strictly below our bid), held to settlement, current maker fee.
Parameters are chosen on games before ``TEST_FROM``; the 2026-27 season is scored once.
"""

from __future__ import annotations

import itertools
import json
from dataclasses import asdict
from pathlib import Path

import polars as pl

from knba.config import load_config
from knba.data.episodes import game_date, game_key
from knba.research.tradethrough import (
    SERIES,
    TEST_FROM,
    Params,
    score,
    simulate,
    summarize,
)
from knba.sim.fees import FeeSchedule

US = 1_000_000
MIN_US = 60 * US
GRID = {"start_min": [135, 150, 165], "min_price": [9500, 9700], "mode": ["join", "improve"]}


def load(root: str = ".", start_min: int = 150) -> pl.DataFrame:
    cfg = load_config(f"{root}/config/settings.yaml")
    h = cfg.path("external") / "kalshi_hist"
    to_us = lambda c: pl.col(c).str.to_datetime(time_zone="UTC", time_unit="us").dt.epoch("us")  # noqa: E731
    games = pl.read_parquet(h / "games.parquet").select("event_ticker", start=to_us("start_date"))
    m = (
        pl.read_parquet(h / "markets" / f"{SERIES}.parquet")
        .filter(pl.col("result").is_in(["yes", "no"]))
        .select("ticker", "event_ticker", "result", close=to_us("close_time"))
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
        .with_columns(ws=pl.col("start") + start_min * MIN_US, we=pl.col("close"))
        .filter((pl.col("ts") >= pl.col("ws") - 30 * MIN_US) & (pl.col("ts") < pl.col("we")))
        .drop("created_time", "event_ticker", "start", "close")
        .collect()
    )
    return t.with_columns(game=pl.col("ticker").map_elements(game_key, return_dtype=pl.String))


def run(root: str = ".", out: str = "reports/M4_postgame_hist") -> dict:
    cfg = load_config(f"{root}/config/settings.yaml")
    fs = FeeSchedule.load(cfg.root / "config" / "fees.yaml")
    ser = pl.read_parquet(cfg.path("external") / "kalshi_hist" / "series.parquet")
    r = ser.filter(pl.col("series_ticker") == SERIES).row(0, named=True)
    fee_type, mult = fs.resolve(SERIES, r["fee_type"], r["fee_multiplier"])
    rows, data = [], {}
    for sm in GRID["start_min"]:
        data[sm] = load(root, sm)
    games = sorted(data[GRID["start_min"][0]]["game"].unique().to_list())
    train_g = [g for g in games if game_date(g) < TEST_FROM]
    test_g = [g for g in games if game_date(g) >= TEST_FROM]
    for sm, mp, mode in itertools.product(*GRID.values()):
        t = data[sm].filter(pl.col("game").is_in(train_g))
        # the decided side can be either; quote both books' favorite side, as the strategy does
        fills = pl.concat(
            [
                simulate(t, Params(side=sd, min_price=mp, max_price=9900, mode=mode, stale_s=600))
                for sd in ("yes", "no")
            ]
        )
        s = score(fills, fs, fee_type, mult)
        rows.append({"start_min": sm, "min_price": mp, "mode": mode} | summarize(s, train_g))
    best = max(rows, key=lambda x: (x["net_usd"], -x["start_min"]))
    t = data[best["start_min"]].filter(pl.col("game").is_in(test_g))
    fills = pl.concat(
        [
            simulate(
                t,
                Params(
                    side=sd,
                    min_price=best["min_price"],
                    max_price=9900,
                    mode=best["mode"],
                    stale_s=600,
                ),
            )
            for sd in ("yes", "no")
        ]
    )
    test = summarize(score(fills, fs, fee_type, mult), test_g)
    o = Path(root) / out
    o.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(rows, infer_schema_length=None).write_csv(o / "train_grid.csv")
    meta = {
        "series": SERIES,
        "games_train": len(train_g),
        "games_test": len(test_g),
        "fees_verified": fs.verified,
        "config_hash": cfg.config_hash(),
        "chosen": {k: best[k] for k in ("start_min", "min_price", "mode")},
        "train": best,
        "test": test,
        "params_fixed": asdict(Params(max_price=9900, stale_s=600)),
    }
    (o / "summary.json").write_text(json.dumps(meta, indent=1, default=str))
    return meta


if __name__ == "__main__":
    print(json.dumps(run(), indent=1, default=str))
