"""Conservative historical test of the M2 pregame pocket (PLAN M4 precursor).

    uv run python -m knba.research.tradethrough

M2 found that makers resting bids on heavy favorites (90c or more) in KXNBAGAME between 24h
and 1h before tip-off earned +6.7c per contract after fees. Those are the returns of makers
who actually got filled. Kalshi publishes no historical order books, so this replays the
recorded trade tape with a *trade-through* fill rule that needs no queue model:

* Every ``decision_s`` seconds (time T) the strategy looks only at trades with timestamp < T.
  Its estimate of the best bid on its side is the price of the latest trade that hit that
  side's bids; the best ask is the latest trade that lifted that side. Estimates older than
  ``stale_s`` are ignored.
* If the bid estimate is at least ``min_price``, it bids ``join`` (at the estimate) or
  ``improve`` (one tick better, never at or through the ask estimate), capped at
  ``max_price``. The quote is live from T + ``latency_s`` until the next decision's quote.
* The bid fills **only when a trade hits that side's bids at a strictly lower price**: price
  priority means every bid at our price, ours included, was exhausted first. Fill size is
  the printed size, until ``cap`` contracts per market.
* Fills are maker fills at our limit price, held to settlement. Fees: current maker fee via
  ``sim/fees.py``, direct-member rounding.

The rule misses fills a real queue would give and fills only when the price moves through us,
which is adverse selection at its worst. It is a pessimistic bound; the M4 replay on recorded
L2 books is the real test.

Sides: ``no`` bids on the underdog's market (the M2 pocket: maker bought NO at >= 90c);
``yes`` bids on the favorite's own market (same economic bet, separate book).

Split: parameters are chosen on games before ``TEST_FROM``; the 2026-27 season is scored once
with the chosen point. M2 found the pocket on all seasons, including 12 games of 2026-27, so
the test season is not fully independent of the hypothesis.
"""

from __future__ import annotations

import itertools
import json
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path

import polars as pl

from knba.config import load_config
from knba.data.episodes import game_date, game_key
from knba.research.m2 import cluster_bootstrap_ratio
from knba.sim.fees import FeeSchedule

SERIES = "KXNBAGAME"
US = 1_000_000
HOUR_US = 3600 * US
WINDOW = (24 * HOUR_US, 1 * HOUR_US)  # from tip-off minus 24h to tip-off minus 1h
TEST_FROM = date(2026, 10, 1)
TICK = 100  # 1c in price units (1/10,000 $)
CAP = 100 * 100  # 100 contracts per market, in 1/100 contract


@dataclass(frozen=True)
class Params:
    side: str = "no"  # which side's bids we rest on
    min_price: int = 9000
    max_price: int = 9900
    mode: str = "join"  # join | improve
    decision_s: int = 60
    latency_s: int = 2
    stale_s: int = 1800


GRID = {
    "side": ["no", "yes"],
    "min_price": [9000, 9200, 9400, 9600],
    "max_price": [9700, 9900],
    "mode": ["join", "improve"],
}


def grid() -> list[Params]:
    keys = list(GRID)
    return [Params(**dict(zip(keys, v, strict=True))) for v in itertools.product(*GRID.values())]


def load_window(root: str = ".") -> pl.DataFrame:
    """Non-block KXNBAGAME trades inside each game's pregame window, with result and window
    start. ts in microseconds since the epoch."""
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
        .with_columns(ws=pl.col("start") - WINDOW[0], we=pl.col("start") - WINDOW[1])
        .filter((pl.col("ts") >= pl.col("ws") - 3 * HOUR_US) & (pl.col("ts") < pl.col("we")))
        .drop("created_time", "event_ticker")
        .collect()
    )
    # trades from up to 3h before the window are kept: they seed the quote estimates only
    return t.with_columns(game=pl.col("ticker").map_elements(game_key, return_dtype=pl.String))


def simulate(t: pl.DataFrame, p: Params, *, cap: int = CAP) -> pl.DataFrame:
    """Fills of one parameter point. ``t``: ticker, game, ts, ws, we, yes_price, no_price,
    count, taker_outcome_side, result. Returns one row per (partial) fill."""
    # trades can share a timestamp: trade_id breaks ties so the cap and the latest-price
    # estimates are deterministic
    tie = ["trade_id"] if "trade_id" in t.columns else []
    px = pl.col("yes_price") if p.side == "yes" else pl.col("no_price")
    hit = pl.col("taker_outcome_side") != p.side  # taker bought the other side -> our bids
    d = t.with_columns(px=px, hit=hit).sort("ticker", "ts", *tie)
    lat, step = p.latency_s * US, p.decision_s * US
    # the decision whose quote is live at ts: the latest T = ws + k*step with T + lat <= ts
    d = d.with_columns(k=((pl.col("ts") - pl.col("ws") - lat) // step))
    d = d.with_columns(T=pl.col("ws") + pl.col("k") * step)
    state = []
    for name, cond in (("bid", pl.col("hit")), ("ask", ~pl.col("hit"))):
        s = (
            d.filter(cond)
            .select("ticker", pl.col("ts").alias(f"{name}_ts"), pl.col("px").alias(name), *tie)
            .with_columns(key=pl.col(f"{name}_ts") + 1)  # strictly before T: ts < T <=> ts+1 <= T
            .sort("ticker", "key", *tie)
            .unique(["ticker", "key"], keep="last", maintain_order=True)  # last trade at a ts
            .drop(tie)
        )
        state.append(s)
    q = d.filter(pl.col("k") >= 0).sort("ticker", "T", *tie)
    for s in state:
        q = q.join_asof(
            s, left_on="T", right_on="key", by="ticker", strategy="backward", check_sortedness=False
        ).drop("key")
    fresh = lambda n: pl.col(n).is_not_null() & (pl.col("T") - pl.col(f"{n}_ts") <= p.stale_s * US)  # noqa: E731
    ask_cap = pl.when(fresh("ask")).then(pl.col("ask") - TICK).otherwise(p.max_price)
    raw = pl.col("bid") + (TICK if p.mode == "improve" else 0)
    b = pl.min_horizontal(
        pl.max_horizontal(pl.col("bid"), pl.min_horizontal(raw, ask_cap))
        if p.mode == "improve"
        else raw,
        pl.lit(p.max_price),
    )
    q = q.with_columns(
        b=pl.when(fresh("bid") & (pl.col("bid") >= p.min_price)).then(b).otherwise(None)
    )
    q = q.with_columns(
        elig=pl.col("hit")
        & pl.col("b").is_not_null()
        & (pl.col("px") < pl.col("b"))
        & (pl.col("ts") < pl.col("we"))
    ).sort("ticker", "ts", *tie)
    c = pl.when(pl.col("elig")).then(pl.col("count")).otherwise(0)
    q = q.with_columns(cum=c.cum_sum().over("ticker"))
    q = q.with_columns(fill=pl.col("cum").clip(0, cap) - (pl.col("cum") - c).clip(0, cap)).filter(
        pl.col("fill") > 0
    )
    return q.select(
        "ticker", "game", "ts", "result", pl.col("b").alias("price"), pl.col("fill").alias("count")
    ).with_columns(side=pl.lit(p.side))


def score(fills: pl.DataFrame, fs: FeeSchedule, fee_type: str, mult) -> pl.DataFrame:
    """Per-fill PnL in micro-dollars (price units x 1/100 contracts), after the maker fee."""
    pay = pl.when(pl.col("result") == pl.col("side")).then(10_000).otherwise(0)
    gross = (pay - pl.col("price")).cast(pl.Int128) * pl.col("count")
    fee = fs.fee_expr(
        fee_type, "maker", pl.col("price"), pl.col("count"), multiplier=mult, rounding="direct"
    )
    return fills.with_columns(pnl_gross=gross, fee=fee, contracts=pl.col("count")).with_columns(
        pnl=pl.col("pnl_gross") - pl.col("fee"), won=pl.col("result") == pl.col("side")
    )


def summarize(s: pl.DataFrame, games: list[str]) -> dict:
    if s.is_empty():
        return {
            "games_filled": 0,
            "contracts": 0.0,
            "ret_c": None,
            "lo_c": None,
            "hi_c": None,
            "net_usd": 0.0,
        }
    est, lo, hi = cluster_bootstrap_ratio(s, "pnl", "contracts", games=games)
    per_game = s.group_by("game").agg(pl.col("pnl").sum())["pnl"].cast(pl.Float64) / 1e6
    lost = s.filter(~pl.col("won"))
    return {
        "games_filled": s["game"].n_unique(),
        "contracts": float(s["contracts"].sum()) / 100,
        "ret_c": est / 100,
        "lo_c": lo / 100,
        "hi_c": hi / 100,
        "net_usd": float(s["pnl"].sum()) / 1e6,
        "mean_price_c": float((s["price"] * s["contracts"]).sum() / s["contracts"].sum()) / 100,
        "win_rate": float(s.filter(pl.col("won"))["contracts"].sum() / s["contracts"].sum()),
        "games_lost": lost["game"].n_unique(),
        "worst_game_usd": float(per_game.min()),
        "best_game_usd": float(per_game.max()),
    }


def run(root: str = ".", out: str = "reports/M4_tradethrough") -> dict:
    cfg = load_config(f"{root}/config/settings.yaml")
    fs = FeeSchedule.load(cfg.root / "config" / "fees.yaml")
    ser = pl.read_parquet(cfg.path("external") / "kalshi_hist" / "series.parquet")
    r = ser.filter(pl.col("series_ticker") == SERIES).row(0, named=True)
    fee_type, mult = fs.resolve(SERIES, r["fee_type"], r["fee_multiplier"])
    t = load_window(root)
    all_games = sorted(t["game"].unique().to_list())
    train_g = [g for g in all_games if game_date(g) < TEST_FROM]
    test_g = [g for g in all_games if game_date(g) >= TEST_FROM]
    train = t.filter(pl.col("game").is_in(train_g))
    test = t.filter(pl.col("game").is_in(test_g))
    rows = []
    for p in grid():
        s = score(simulate(train, p), fs, fee_type, mult)
        rows.append(asdict(p) | summarize(s, train_g))
    gdf = pl.DataFrame(rows, infer_schema_length=None)
    chosen = {}
    for side in GRID["side"]:
        cand = [x for x in rows if x["side"] == side]
        best = max(cand, key=lambda x: (x["net_usd"], -x["min_price"]))
        p = Params(**{k: best[k] for k in asdict(Params())})
        s = score(simulate(test, p), fs, fee_type, mult)
        chosen[side] = {"params": asdict(p), "train": best, "test": summarize(s, test_g)}
    o = Path(root) / out
    o.mkdir(parents=True, exist_ok=True)
    gdf.write_csv(o / "train_grid.csv")
    meta = {
        "series": SERIES,
        "window_hours_before_tip": [WINDOW[0] // HOUR_US, WINDOW[1] // HOUR_US],
        "test_from": TEST_FROM.isoformat(),
        "games_train": len(train_g),
        "games_test": len(test_g),
        "trades_in_window": t.height,
        "cap_contracts": CAP / 100,
        "fees_verified": fs.verified,
        "config_hash": cfg.config_hash(),
        "chosen": chosen,
    }
    (o / "summary.json").write_text(json.dumps(meta, indent=1, default=str))
    return meta


if __name__ == "__main__":
    m = run()
    print(json.dumps({k: v for k, v in m.items() if k != "chosen"}, indent=1))
    for side, c in m["chosen"].items():
        print(side, json.dumps(c["params"]))
        print("  train", json.dumps(c["train"], default=str))
        print("  test ", json.dumps(c["test"], default=str))
