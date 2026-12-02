"""Fixed-parameter replay of event strategies on recorded order books (M4, exploratory).

    uv run python -m knba.research.recorded_eval --config config/strategies/pregame_favorite.yaml

Runs one strategy config's fixed ``params`` (no grid, no selection) on every recorded game,
under the main queue model and the two G4 stress variants (pro-rata queue, +100 ms latency),
and writes per-game results plus totals to ``reports/M4_recorded/<strategy>/``.

This is not the G4 holdout run. While fewer than ``backtest.holdout_days`` days are recorded
every recorded game falls inside the current holdout window; the window moves forward with
the data, and the final holdout (the last 14 days before the G4 run) will not contain these
early games. Nothing here selects parameters: they come from the historical trade-through
study, so looking at these numbers is evaluation, not tuning.

Coverage: the recorder started 2026-11-27 22:24 UTC, and a day's raw files may not be on this
machine. For each game the report gives the share of the strategy's window that has book data,
so a game with a half-covered window isn't read as a full one.
"""

from __future__ import annotations

import argparse
import json
import logging
from pathlib import Path

import polars as pl

from knba.config import load_config, load_yaml
from knba.data.episodes import Catalog
from knba.run.backtest import Runner, git_sha
from knba.sim.fees import FeeSchedule

log = logging.getLogger("knba.recorded_eval")
S = 1_000_000_000
HOUR = 3600 * S


def window(strategy: str, params: dict, tip: int | None, side_final: int | None):
    """(start, end) in ns of the period the strategy may quote, or None if unknown."""
    if strategy == "pregame_favorite":
        if tip is None:
            return None
        return tip - int(params.get("window_start_s", 86400)) * S, tip - int(
            params.get("window_end_s", 3600)
        ) * S
    if strategy == "postgame_winner":
        if side_final is None:
            return None
        return side_final, side_final + 6 * HOUR  # until the market closes; bounded by the data
    return None


def coverage(rows: list, start: int, end: int, gap_s: int = 600) -> float:
    """Share of [start, end) within ``gap_s`` of a recorded book row."""
    ts = [r.t for r in rows if r.kind == "book" and start <= r.t < end]
    if not ts or end <= start:
        return 0.0
    covered, prev = 0, start
    for t in ts:
        covered += min(t - prev, gap_s * S)
        prev = t
    covered += min(end - prev, gap_s * S) if end - prev <= gap_s * S else 0
    return min(covered / (end - start), 1.0)


def first_final(rows: list) -> int | None:
    for r in rows:
        if r.kind == "side" and r.data.kind == "game" and r.data.payload.get("completed"):
            return r.t
    return None


def run(cfg_path: Path, settings: str = "config/settings.yaml", out: str = "reports/M4_recorded"):
    cfg = load_config(settings)
    scfg = load_yaml(cfg_path)
    fees = FeeSchedule.load(cfg.root / "config" / "fees.yaml")
    cat = Catalog(cfg)
    r = Runner(cfg, scfg, cat, fees)
    params = dict(scfg["params"])
    per_game = []
    for g in cat.games(r.series):
        rows = r._rows(g)
        tip = cat.start_ns(g)
        w = window(scfg["strategy"], params, tip, first_final(rows))
        cov = coverage(rows, *w) if w else 0.0
        row = {"game": g, "tip_ns": tip, "window_coverage": round(cov, 3)}
        for label, kw in (
            ("fifo", {}),
            ("prorata", {"queue": "prorata"}),
            ("plus100ms", {"extra_ms": 100}),
        ):
            s, fills = r.run_game(g, params, **kw)
            row[f"{label}_net_micro"] = s["net_micro"]
            if label == "fifo":
                row |= {
                    "fills": s["fills"],
                    "contracts": s["contracts"] / 100,
                    "fees_micro": s["fees_micro"],
                    "max_abs_inventory": s["max_abs_inventory"] / 100,
                    "mo_60s_mean": s["mo_60s_mean"],
                    "mean_price_c": (
                        sum(f["price"] * f["count"] for f in fills)
                        / 100
                        / sum(f["count"] for f in fills)
                        if fills
                        else None
                    ),
                    "lost_contracts": sum(
                        f["count"] for f in fills if not f["marked"] and f["pnl_gross_micro"] < 0
                    )
                    / 100,
                    "marked_markets": s["marked_markets"],  # no result yet: valued at last mid
                }
        r._rows_cache.pop(g, None)
        per_game.append(row)
        log.info(
            "%s cov=%.2f fills=%s net=$%.2f", g, cov, row["fills"], row["fifo_net_micro"] / 1e6
        )
    df = pl.DataFrame(per_game, infer_schema_length=None)
    active = df.filter(pl.col("fills") > 0)
    tot = {
        "strategy": scfg["strategy"],
        "params": params,
        "git_sha": git_sha(cfg.root),
        "config_hash": cfg.config_hash(),
        "fees_verified": fees.verified,
        "games": df.height,
        "games_with_window": int((df["window_coverage"] > 0).sum()),
        "games_full_window": int((df["window_coverage"] >= 0.9).sum()),
        "games_filled": active.height,
        "contracts": float(df["contracts"].sum()),
        "net_usd": {
            k: float(df[f"{k}_net_micro"].sum()) / 1e6 for k in ("fifo", "prorata", "plus100ms")
        },
        "fees_usd": float(df["fees_micro"].sum()) / 1e6,
        "net_c_per_contract": (
            float(df["fifo_net_micro"].sum()) / 1e4 / float(df["contracts"].sum())
            if df["contracts"].sum()
            else None
        ),
        "worst_game_usd": float(df["fifo_net_micro"].min()) / 1e6 if df.height else None,
        "best_game_usd": float(df["fifo_net_micro"].max()) / 1e6 if df.height else None,
    }
    o = cfg.root / out / scfg["strategy"]
    o.mkdir(parents=True, exist_ok=True)
    df.write_csv(o / "per_game.csv")
    (o / "summary.json").write_text(json.dumps(tot, indent=1, default=str))
    return tot, df


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", required=True)
    ap.add_argument("--settings", default="config/settings.yaml")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    tot, _ = run(Path(a.config), a.settings)
    print(json.dumps(tot, indent=1, default=str))


if __name__ == "__main__":
    main()
