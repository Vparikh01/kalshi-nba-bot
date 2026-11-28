"""M2 research: calibration, maker/taker returns, fee sensitivity on NBA trade history.

    uv run python -m knba.research.m2            # full run -> reports/M2/
    uv run python -m knba.research.m2 --root <external/kalshi_hist>

Data: ``data/backfill.py`` output (every settled NBA game/spread/total market and all trades,
free Kalshi API). docs/decisions.md D9 explains why this replaces the Becker bulk dataset.

Accounting is exact integers (CLAUDE.md): per trade, counts are 1/100 contract and prices
1/10,000 $, so ``count * price`` is micro-dollars. Gross PnL and fees (``sim/fees.py``
``fee_expr``) are summed in Int128. Floats appear only in the final statistics (means and
bootstrap confidence intervals), never in money accounting.

Roles: every trade has a taker (``taker_outcome_side``: the side they are long after the
trade) and a maker on the other side at the same price. Per contract:
    taker long YES at p:  pnl = y - p           maker long NO at 1-p:  pnl = (1-y) - (1-p)
    taker long NO at 1-p: pnl = (1-y) - (1-p)   maker long YES at p:   pnl = y - p
Pre-fee PnL is zero-sum between the two; fees use the trade's YES price (P(1-P) is symmetric).

Uncertainty: cluster bootstrap over games (all markets of one game share outcomes, so trades
are not independent). Fixed seed; the git SHA and config hash go into the output.
"""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
from pathlib import Path

import numpy as np
import polars as pl

from knba.config import AppConfig, load_config
from knba.money import PRICE_SCALE
from knba.sim.fees import FeeSchedule

log = logging.getLogger(__name__)
SEED = 20261127
N_BOOT = 2000
TTE_ORDER = [">24h", "24h-1h", "pregame<1h", "in-game", "final10m", "unknown"]


# ---------------------------------------------------------------------------- panel


def _fee_cols(fs: FeeSchedule, fee_types: dict[str, tuple[str, str]]) -> list[pl.Expr]:
    """Per-trade taker/maker fees (micro-$, Int128) for each rounding/maker-fee scenario.
    ``fee_types``: series -> (fee_type, multiplier) from production metadata."""
    out = []
    scenarios = {
        "fee_direct": ("direct", True),
        "fee_fcm": ("fcm", True),
        "fee_nomaker": ("direct", False),
    }
    for name, (rounding, maker_fees) in scenarios.items():
        for role in ("taker", "maker"):
            expr = pl.lit(0, dtype=pl.Int128)
            for series, (ft, mult) in fee_types.items():
                f = fs.fee_expr(
                    ft,
                    role,
                    pl.col("yes_price"),
                    pl.col("count"),
                    multiplier=mult,
                    rounding=rounding,
                    maker_fees=maker_fees,
                )
                expr = pl.when(pl.col("series_ticker") == series).then(f).otherwise(expr)
            out.append(expr.alias(f"{name}_{role}"))
    return out


def trades_frame(root: Path) -> pl.LazyFrame:
    markets = pl.concat(
        [pl.read_parquet(p) for p in sorted((root / "markets").glob("*.parquet"))],
        how="diagonal_relaxed",
    )
    markets = markets.select("ticker", "event_ticker", "series_ticker", "result", "close_time")
    games = pl.read_parquet(root / "games.parquet").select("event_ticker", "start_date")
    trades = pl.scan_parquet(str(root / "trades" / "*" / "*.parquet"))
    ts = pl.col("created_time").str.to_datetime(time_zone="UTC", time_unit="us")
    return (
        trades.join(markets.lazy(), on="ticker", how="inner")
        .join(games.lazy(), on="event_ticker", how="left")
        .filter(~pl.col("is_block_trade") & pl.col("result").is_in(["yes", "no"]))
        .with_columns(
            ts.alias("t"),
            pl.col("start_date").str.to_datetime(time_zone="UTC", time_unit="us").alias("start"),
            pl.col("close_time").str.to_datetime(time_zone="UTC", time_unit="us").alias("close"),
            (pl.col("result") == "yes").alias("y"),
            pl.col("event_ticker").str.split("-").list.get(1).alias("game"),
        )
    )


def tte_expr() -> pl.Expr:
    t, s, c = pl.col("t"), pl.col("start"), pl.col("close")
    return (
        pl.when(s.is_null())
        .then(pl.lit("unknown"))
        .when(t < s - pl.duration(hours=24))
        .then(pl.lit(">24h"))
        .when(t < s - pl.duration(hours=1))
        .then(pl.lit("24h-1h"))
        .when(t < s)
        .then(pl.lit("pregame<1h"))
        .when(t >= c - pl.duration(minutes=10))
        .then(pl.lit("final10m"))
        .otherwise(pl.lit("in-game"))
    )


def season_expr() -> pl.Expr:
    ref = pl.coalesce(pl.col("start"), pl.col("close"))
    yr = ref.dt.year()
    start_year = pl.when(ref.dt.month() >= 8).then(yr).otherwise(yr - 1)
    return (
        start_year.cast(pl.Utf8) + "-" + ((start_year + 1) % 100).cast(pl.Utf8).str.zfill(2)
    ).alias("season")


def build_panel(root: Path, fs: FeeSchedule) -> pl.DataFrame:
    """Per (game, series, season, tte, role, side, price bucket) integer sums."""
    meta = pl.read_parquet(root / "series.parquet")
    fee_types = {
        r["series_ticker"]: fs.resolve(r["series_ticker"], r["fee_type"], r["fee_multiplier"])
        for r in meta.iter_rows(named=True)
    }
    base = trades_frame(root).with_columns(
        tte_expr().alias("tte"), season_expr(), *_fee_cols(fs, fee_types)
    )
    yes_c = pl.col("count").cast(pl.Int128)
    legs = []
    for role in ("taker", "maker"):
        taker_yes = pl.col("taker_outcome_side") == "yes"
        long_yes = taker_yes if role == "taker" else ~taker_yes
        price_paid = pl.when(long_yes).then(pl.col("yes_price")).otherwise(pl.col("no_price"))
        won = pl.when(long_yes).then(pl.col("y")).otherwise(~pl.col("y"))
        legs.append(
            base.select(
                "game",
                "series_ticker",
                "season",
                "tte",
                pl.lit(role).alias("role"),
                pl.when(long_yes).then(pl.lit("yes")).otherwise(pl.lit("no")).alias("side"),
                (price_paid // 1000).clip(0, 9).alias("pbucket"),
                yes_c.alias("contracts"),
                (won.cast(pl.Int128) * yes_c * PRICE_SCALE - yes_c * price_paid).alias("pnl_gross"),
                pl.col(f"fee_direct_{role}").alias("fee_direct"),
                pl.col(f"fee_fcm_{role}").alias("fee_fcm"),
                pl.col(f"fee_nomaker_{role}").alias("fee_nomaker"),
                pl.lit(1, dtype=pl.Int64).alias("trades"),
            )
        )
    keys = ["game", "series_ticker", "season", "tte", "role", "side", "pbucket"]
    sums = [
        pl.col(c).sum()
        for c in ("contracts", "pnl_gross", "fee_direct", "fee_fcm", "fee_nomaker", "trades")
    ]
    return pl.concat(legs).group_by(keys).agg(sums).collect(engine="streaming")


def build_calibration(root: Path) -> pl.DataFrame:
    """Per (game, series, tte, 5c YES-price bucket): contracts, sum of YES price * contracts,
    and contracts that settled YES (each trade counted once)."""
    c = pl.col("count").cast(pl.Int128)
    return (
        trades_frame(root)
        .with_columns(tte_expr().alias("tte"))
        .select(
            "game",
            "series_ticker",
            "tte",
            (pl.col("yes_price") // 500).clip(0, 19).alias("cbucket"),
            c.alias("contracts"),
            (c * pl.col("yes_price")).alias("price_x_c"),
            (c * pl.col("y").cast(pl.Int128)).alias("yes_c"),
        )
        .group_by(["game", "series_ticker", "tte", "cbucket"])
        .agg(pl.col("contracts").sum(), pl.col("price_x_c").sum(), pl.col("yes_c").sum())
        .collect(engine="streaming")
    )


# ---------------------------------------------------------------------------- statistics


_WEIGHTS: dict[tuple[int, int, int], np.ndarray] = {}


def _boot_weights(n_games: int, n_boot: int, seed: int) -> np.ndarray:
    """Multinomial resampling counts (n_boot x n_games); deterministic and cached."""
    key = (n_games, n_boot, seed)
    if key not in _WEIGHTS:
        rng = np.random.default_rng(seed)
        idx = rng.integers(0, n_games, size=(n_boot, n_games))
        w = np.zeros((n_boot, n_games))
        np.add.at(w, (np.repeat(np.arange(n_boot), n_games), idx.ravel()), 1)
        _WEIGHTS[key] = w
    return _WEIGHTS[key]


def cluster_bootstrap_ratio(
    panel: pl.DataFrame,
    num: str,
    den: str,
    *,
    n_boot: int = N_BOOT,
    seed: int = SEED,
    games: list[str] | None = None,
) -> tuple[float, float, float]:
    """Ratio sum(num)/sum(den) and a 95% percentile CI, resampling games with replacement.
    ``games`` fixes the resampling universe so different cells share draws."""
    # sorted: group_by order is not deterministic, and draws are matched to games by position
    g = panel.group_by("game").agg(pl.col(num).sum(), pl.col(den).sum()).sort("game")
    if games is not None:
        g = pl.DataFrame({"game": games}).join(g, on="game", how="left").fill_null(0)
    n = np.array([float(x) for x in g[num].to_list()])
    d = np.array([float(x) for x in g[den].to_list()])
    if d.sum() == 0:
        return float("nan"), float("nan"), float("nan")
    w = _boot_weights(len(n), n_boot, seed)
    with np.errstate(invalid="ignore", divide="ignore"):
        boots = (w @ n) / (w @ d)
    boots = boots[np.isfinite(boots)]
    return (
        float(n.sum() / d.sum()),
        float(np.quantile(boots, 0.025)),
        float(np.quantile(boots, 0.975)),
    )


def returns_table(
    panel: pl.DataFrame, by: list[str], fee: str | None, *, min_games: int = 30
) -> pl.DataFrame:
    """Mean return per contract in cents (pnl / contracts) with game-cluster CIs."""
    p = panel.with_columns((pl.col("pnl_gross") - (pl.col(fee) if fee else 0)).alias("pnl"))
    rows = []
    games = sorted(set(p["game"].to_list()))
    for key, sub in p.group_by(by, maintain_order=True):
        key = key if isinstance(key, tuple) else (key,)
        n_games = sub["game"].n_unique()
        if n_games < min_games:
            continue
        est, lo, hi = cluster_bootstrap_ratio(sub, "pnl", "contracts", games=games)
        # pnl micro-$ / contracts (1/100) -> $/contract = /1e4 -> cents = /100
        rows.append(
            dict(zip(by, key, strict=True))
            | {
                "games": n_games,
                "trades": int(sub["trades"].sum()),
                "contracts": float(sub["contracts"].sum()) / 100,
                "ret_c": est / 100,
                "lo_c": lo / 100,
                "hi_c": hi / 100,
            }
        )
    return pl.DataFrame(rows).sort(by) if rows else pl.DataFrame()


def calibration_table(cal: pl.DataFrame, by: list[str], *, min_games: int = 30) -> pl.DataFrame:
    rows = []
    games = sorted(set(cal["game"].to_list()))
    for key, sub in cal.group_by(by, maintain_order=True):
        key = key if isinstance(key, tuple) else (key,)
        if sub["game"].n_unique() < min_games:
            continue
        win, lo, hi = cluster_bootstrap_ratio(sub, "yes_c", "contracts", games=games)
        price = float(sub["price_x_c"].sum()) / float(sub["contracts"].sum()) / PRICE_SCALE
        rows.append(
            dict(zip(by, key, strict=True))
            | {
                "games": sub["game"].n_unique(),
                "contracts": float(sub["contracts"].sum()) / 100,
                "avg_price": price,
                "win_rate": win,
                "lo": lo,
                "hi": hi,
                "gap": win - price,
            }
        )
    return pl.DataFrame(rows).sort(by) if rows else pl.DataFrame()


# ---------------------------------------------------------------------------- charts

INK, INK2, GRID = "#191919", "#666666", "#e5e5e5"
SERIES = ["#257de0", "#f47230", "#00b894"]  # reference palette slots 1-3 (dataviz skill)


def _style(ax):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(GRID)
    ax.tick_params(colors=INK2, labelsize=9)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)


def chart_calibration(tab: pl.DataFrame, path: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(6.4, 5.2), dpi=150)
    _style(ax)
    ax.plot([0, 1], [0, 1], color=INK2, linewidth=1, linestyle=(0, (4, 3)), label="perfect")
    t = tab.sort("avg_price")
    ax.errorbar(
        t["avg_price"],
        t["win_rate"],
        yerr=[t["win_rate"] - t["lo"], t["hi"] - t["win_rate"]],
        fmt="o",
        color=SERIES[0],
        ecolor=SERIES[0],
        elinewidth=1.5,
        markersize=5,
        label="realized YES rate (95% CI)",
    )
    ax.set_xlabel("Trade price (YES, $)", color=INK)
    ax.set_ylabel("Share of contracts settling YES", color=INK)
    ax.set_title(
        "Calibration: all NBA game/spread/total trades", color=INK, fontsize=11, loc="left"
    )
    ax.legend(frameon=False, fontsize=9, labelcolor=INK)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def chart_returns_by_price(tab: pl.DataFrame, path: Path, title: str) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    fig, ax = plt.subplots(figsize=(7.2, 4.4), dpi=150)
    _style(ax)
    ax.axhline(0, color=INK2, linewidth=1)
    for i, role in enumerate(["maker", "taker"]):
        t = tab.filter(pl.col("role") == role).sort("pbucket")
        x = t["pbucket"].to_numpy() * 10 + 5 + (i - 0.5) * 2.4
        ax.errorbar(
            x,
            t["ret_c"],
            yerr=[t["ret_c"] - t["lo_c"], t["hi_c"] - t["ret_c"]],
            fmt="o",
            color=SERIES[i],
            elinewidth=1.5,
            markersize=5,
            label=role,
        )
    ax.set_xlabel("Price paid by the participant (cents, 10c buckets)", color=INK)
    ax.set_ylabel("Return per contract (cents)", color=INK)
    ax.set_xticks(range(5, 100, 10))
    ax.set_title(title, color=INK, fontsize=11, loc="left")
    ax.legend(frameon=False, fontsize=9, labelcolor=INK)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


# ---------------------------------------------------------------------------- driver


def git_sha(repo: Path) -> str:
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def run(cfg: AppConfig, root: Path, out: Path, *, min_games: int = 30) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    fs = FeeSchedule.load(cfg.root / "config" / "fees.yaml")
    panel = build_panel(root, fs)
    cal = build_calibration(root)
    panel.write_parquet(out / "panel.parquet")
    mk = panel.filter(pl.col("role") == "maker")

    def rt(p, by, fee, floor=min_games):
        return returns_table(p, by, fee, min_games=floor)

    def ct(by):
        return calibration_table(cal, by, min_games=min_games)

    tables = {
        "calibration_by_price": ct(["cbucket"]),
        "calibration_by_tte_price": ct(["tte", "cbucket"]),
        "calibration_by_series_price": ct(["series_ticker", "cbucket"]),
        "role_gross": rt(panel, ["role"], None),
        "role_fee": rt(panel, ["role"], "fee_direct"),
        "role_series_fee": rt(panel, ["series_ticker", "role"], "fee_direct"),
        "role_side_fee": rt(panel, ["role", "side"], "fee_direct"),
        "role_price_gross": rt(panel, ["role", "pbucket"], None),
        "role_price_fee": rt(panel, ["role", "pbucket"], "fee_direct"),
        "maker_side_price_gross": rt(mk, ["side", "pbucket"], None),
        "maker_side_price_fee": rt(mk, ["side", "pbucket"], "fee_direct"),
        "maker_tte_fee": rt(mk, ["tte"], "fee_direct"),
        "maker_series_tte_fee": rt(mk, ["series_ticker", "tte"], "fee_direct"),
        "maker_season_fee": rt(mk, ["season"], "fee_direct"),
        # fee sensitivity: current fees with FCM rounding, and the zero-maker-fee counterfactual
        "maker_price_fee_fcm": rt(mk, ["side", "pbucket"], "fee_fcm"),
        "maker_price_nomakerfee": rt(mk, ["side", "pbucket"], "fee_nomaker"),
        "maker_cells_fee": rt(
            mk, ["series_ticker", "side", "pbucket", "tte"], "fee_direct", floor=max(min_games, 100)
        ),
    }
    for name, t in tables.items():
        t.write_csv(out / f"{name}.csv")
    if tables["calibration_by_price"].height:
        chart_calibration(tables["calibration_by_price"], out / "calibration.png")
    if tables["role_price_gross"].height:
        chart_returns_by_price(
            tables["role_price_gross"],
            out / "returns_by_price_gross.png",
            "Return per contract by price paid, before fees",
        )
        chart_returns_by_price(
            tables["role_price_fee"],
            out / "returns_by_price_fees.png",
            "Return per contract by price paid, after current fees",
        )
    totals = {
        "trades": int(panel.filter(pl.col("role") == "taker")["trades"].sum()),
        "contracts": float(panel.filter(pl.col("role") == "taker")["contracts"].sum()) / 100,
        "games": panel["game"].n_unique(),
        "markets_by_series": {
            p.stem: pl.read_parquet(p).height for p in sorted((root / "markets").glob("*.parquet"))
        },
        "trade_files": sum(1 for _ in (root / "trades").glob("*/*.parquet")),
        "seasons": sorted(set(panel["season"].to_list())),
    }
    meta = {
        "seed": SEED,
        "n_boot": N_BOOT,
        "git_sha": git_sha(cfg.root),
        "config_hash": cfg.config_hash(),
        "fees_source": fs.source,
        "fees_checked": fs.checked,
        "fees_verified": fs.verified,
        **totals,
    }
    (out / "meta.json").write_text(json.dumps(meta, indent=1))
    return meta


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config/settings.yaml")
    ap.add_argument("--root", default=None, help="kalshi_hist dir (default: paths.external)")
    ap.add_argument("--out", default="reports/M2")
    ap.add_argument("--min-games", type=int, default=30)
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO)
    cfg = load_config(args.config)
    root = Path(args.root) if args.root else cfg.path("external") / "kalshi_hist"
    print(json.dumps(run(cfg, root, Path(args.out), min_games=args.min_games), indent=1))


if __name__ == "__main__":
    main()
