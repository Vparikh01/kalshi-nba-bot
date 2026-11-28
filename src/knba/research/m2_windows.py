"""M2 robustness: maker post-fee returns by window relative to tip-off and market close.

    uv run python -m knba.research.m2_windows

The main M2 ``final10m`` bucket is "the 10 minutes before market close". NBA game markets close a
median 164 minutes after tip-off (2024-26 history), i.e. typically after the final buzzer, so that
bucket is mostly post-game. This splits trades into pregame, a clean in-game window (first 120
minutes after tip-off, before any regulation game can end), 120 minutes to close-10m (late game
and post-game mixed) and the last 10 minutes before close. Fees: current maker fee, direct-member
rounding, via sim/fees.py. 95% CIs resample games (same bootstrap as m2).
"""

from __future__ import annotations

import polars as pl

from knba.config import load_config
from knba.research.m2 import cluster_bootstrap_ratio
from knba.sim.fees import FeeSchedule

WINDOW_IN_GAME_MIN = 120


def run(root: str = ".") -> pl.DataFrame:
    cfg = load_config(f"{root}/config/settings.yaml")
    fs = FeeSchedule.load(cfg.root / "config" / "fees.yaml")
    h = cfg.path("external") / "kalshi_hist"
    games = (
        pl.read_parquet(f"{h}/games.parquet")
        .with_columns(
            start=pl.col("start_date").str.to_datetime(
                time_zone="UTC", time_unit="us", strict=False
            )
        )
        .select("event_ticker", "start")
    )
    out = []
    for s in ["KXNBAGAME", "KXNBASPREAD", "KXNBATOTAL"]:
        m = (
            pl.read_parquet(f"{h}/markets/{s}.parquet")
            .select("ticker", "event_ticker", "result", "close_time")
            .with_columns(
                close=pl.col("close_time").str.to_datetime(time_zone="UTC", time_unit="us")
            )
        )
        m = m.join(games, on="event_ticker", how="inner")
        t = (
            pl.scan_parquet(f"{h}/trades/{s}/*.parquet")
            .filter(~pl.col("is_block_trade"))
            .select("ticker", "created_time", "yes_price", "count", "taker_outcome_side")
            .with_columns(
                ts=pl.col("created_time").str.to_datetime(time_zone="UTC", time_unit="us")
            )
            .join(m.lazy(), on="ticker")
        )
        t = t.with_columns(
            since=(pl.col("ts") - pl.col("start")).dt.total_minutes(),
            mside=pl.when(pl.col("taker_outcome_side") == "yes")
            .then(pl.lit("no"))
            .otherwise(pl.lit("yes")),
        )
        t = t.with_columns(
            window=pl.when(pl.col("since") < 0)
            .then(pl.lit("pregame"))
            .when(pl.col("since") < WINDOW_IN_GAME_MIN)
            .then(pl.lit("in-game 0-120m"))
            .when(pl.col("ts") < pl.col("close") - pl.duration(minutes=10))
            .then(pl.lit("120m to close-10m"))
            .otherwise(pl.lit("last 10m before close"))
        )
        t = t.with_columns(
            mprice=pl.when(pl.col("mside") == "yes")
            .then(pl.col("yes_price"))
            .otherwise(10000 - pl.col("yes_price"))
        )
        t = t.with_columns(
            pay=pl.when(pl.col("mside") == pl.col("result")).then(10000).otherwise(0)
        )
        t = t.with_columns(
            gross=((pl.col("pay") - pl.col("mprice")).cast(pl.Int128) * pl.col("count")),
            fee=fs.fee_expr(
                "quadratic_with_maker_fees",
                "maker",
                pl.col("mprice"),
                pl.col("count"),
                rounding="direct",
            ),
        )
        p = (
            t.with_columns(
                net=pl.col("gross") - pl.col("fee"),
                game=pl.col("event_ticker").str.split("-").list.get(1),
            )
            .group_by("window", "game")
            .agg(pl.col("net").sum(), pl.col("count").sum())
            .collect()
        )
        for w in p["window"].unique().sort():
            q = p.filter(pl.col("window") == w)
            r, lo, hi = cluster_bootstrap_ratio(q, "net", "count")
            out.append(
                {
                    "series": s,
                    "window": w,
                    "games": q.height,
                    "contracts": int(q["count"].sum()) // 100,
                    "ret_c": round(r / 100, 3),
                    "lo_c": round(lo / 100, 3),
                    "hi_c": round(hi / 100, 3),
                }
            )
    df = pl.DataFrame(out)
    df.write_csv(cfg.root / "reports" / "M2" / "maker_window_fee.csv")
    return df


def main() -> None:
    pl.Config.set_tbl_rows(30)
    print(run())


if __name__ == "__main__":
    main()
