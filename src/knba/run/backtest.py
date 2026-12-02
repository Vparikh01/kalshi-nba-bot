"""Walk-forward backtests on recorded L2 data, and the untouched holdout (PLAN M4).

    uv run python -m knba.run.backtest --config config/strategies/maker_fv.yaml
    uv run python -m knba.run.backtest --config config/strategies/maker_fv.yaml --holdout

Holdout (CLAUDE.md): games dated within the last ``backtest.holdout_days`` days of the most
recent recorded game. Without ``--holdout`` those games are excluded and never seen; tuning
(the parameter grid and walk-forward selection) only ever runs on earlier games. With
``--holdout`` only the holdout games run, with the config's fixed ``params`` (no grid), and the
G4 gate is evaluated, including the FIFO/pro-rata and +100 ms latency variants.

Walk-forward: training games are split chronologically into ``walk_forward_folds`` folds; for
each fold k >= 1 the grid point with the best net PnL on folds < k is scored on fold k. The
out-of-sample total over folds 1..K-1 is the honest number; in-sample grid results are reported
only for transparency.

Deterministic: per-game seeds derive from the config seed and the game key; the report carries
the settings hash, the strategy-config hash and the git SHA.
"""

from __future__ import annotations

import argparse
import dataclasses
import hashlib
import itertools
import json
import logging
import subprocess
import zlib
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl

from knba.broker.sim import SimExchange
from knba.config import AppConfig, load_config, load_yaml
from knba.data.episodes import Catalog, game_date
from knba.sim.engine import Backtest
from knba.sim.fees import FeeSchedule
from knba.sim.latency import Latency, LatencyCfg
from knba.sim.metrics import fill_rows, game_summary
from knba.strategy.maker_fv import MakerFV, MakerParams
from knba.strategy.no_favorite import NoFavorite
from knba.strategy.postgame_winner import PostgameParams, PostgameWinner
from knba.strategy.pregame_favorite import PregameFavorite, PregameParams
from knba.strategy.risk import RiskLimits
from knba.strategy.taker_baseline import TakerBaseline, TakerParams

log = logging.getLogger("knba.backtest")
GATE_MAX_GAME_SHARE = 0.25


def git_sha(repo: Path) -> str:
    try:
        return subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=True
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def make_strategy(name: str, params: dict, fees: FeeSchedule):
    if name == "maker_fv":
        return MakerFV(MakerParams.from_mapping(params))
    if name == "no_favorite":
        return NoFavorite(MakerParams.from_mapping(params))
    if name == "pregame_favorite":
        return PregameFavorite(PregameParams.from_mapping(params))
    if name == "postgame_winner":
        return PostgameWinner(PostgameParams.from_mapping(params))
    if name == "taker_baseline":
        return TakerBaseline(TakerParams.from_mapping(params), fees)
    raise ValueError(f"unknown strategy {name!r}")


def make_backtest(
    scfg: dict,
    fees: FeeSchedule,
    meta,
    seed_key: str,
    *,
    params: dict | None = None,
    queue: str | None = None,
    extra_ms: float = 0,
) -> Backtest:
    """One engine from a strategy config: the only construction path, shared by backtests
    and the shadow broker (``broker/shadow.py``) so both use the same fill, queue, latency and
    risk settings."""
    sim = scfg.get("sim", {})
    seed = zlib.crc32(f"{scfg['seed']}:{seed_key}".encode())
    lat = Latency(LatencyCfg(**scfg.get("latency", {})).shifted(extra_ms), seed)
    ex = SimExchange(
        fees,
        meta,
        queue_model=queue or sim.get("queue_model", "fifo"),
        match_window_ns=int(sim.get("match_window_ms", 500)) * 1_000_000,
        fee_rounding=sim.get("fee_rounding", "exact"),
    )
    strat = make_strategy(
        scfg["strategy"], dict(scfg["params"] if params is None else params), fees
    )
    return Backtest(
        strat,
        ex,
        lat,
        limits=RiskLimits.from_mapping(scfg["risk"]),
        timer_ms=int(sim.get("timer_ms", 1000)),
    )


def split_holdout(games: list[str], holdout_days: int) -> tuple[list[str], list[str]]:
    if not games:
        return [], []
    last = max(game_date(g) for g in games)
    cutoff = last - timedelta(days=holdout_days - 1)
    train = [g for g in games if game_date(g) < cutoff]
    hold = [g for g in games if game_date(g) >= cutoff]
    return train, hold


def grid_points(base: dict, grid: dict) -> list[dict]:
    if not grid:
        return [dict(base)]
    keys = sorted(grid)
    return [
        dict(base, **dict(zip(keys, vals, strict=True)))
        for vals in itertools.product(*(grid[k] for k in keys))
    ]


def folds(games: list[str], k: int) -> list[list[str]]:
    k = max(1, min(k, len(games)))
    size, extra = divmod(len(games), k)
    out, i = [], 0
    for j in range(k):
        n = size + (1 if j < extra else 0)
        out.append(games[i : i + n])
        i += n
    return out


@dataclasses.dataclass
class Runner:
    cfg: AppConfig
    scfg: dict
    cat: Catalog
    fees: FeeSchedule

    def __post_init__(self) -> None:
        self.series = list(self.scfg["series"])
        self.fee_types = self.cat.fee_types()
        self.meta = self.cat.meta_fn(self.fee_types)
        self.limits = RiskLimits.from_mapping(self.scfg["risk"])
        self.sim = self.scfg.get("sim", {})
        self.base_lat = LatencyCfg(**self.scfg.get("latency", {}))
        self._rows_cache: dict[str, list] = {}

    def _rows(self, game: str) -> list:
        if game not in self._rows_cache:
            self._rows_cache[game] = list(self.cat.rows(game, self.series))
        return self._rows_cache[game]

    def run_game(
        self, game: str, params: dict, *, queue: str | None = None, extra_ms: float = 0
    ) -> tuple[dict, list[dict]]:
        bt = make_backtest(
            self.scfg, self.fees, self.meta, game, params=params, queue=queue, extra_ms=extra_ms
        )
        res = bt.run(self._rows(game), self.cat.results(game))
        rows = fill_rows(res, self.cat.start_ns(game))
        for r in rows:
            r["game"] = game
        return game_summary(game, res, rows), rows


def _net(summaries: list[dict]) -> int:
    return sum(s["net_micro"] for s in summaries)


def _mean_markout(rows: list[dict], h: int = 60) -> float | None:
    k = f"mo_{h}s"
    num = sum(r[k] * r["count"] for r in rows if r[k] is not None)
    den = sum(r["count"] for r in rows if r[k] is not None)
    return num / den if den else None


def _unpack(xs: list[tuple[dict, list[dict]]]) -> tuple[list[dict], list[dict]]:
    return [s for s, _ in xs], [x for _, rows in xs for x in rows]


def gate_g4(main: tuple[list, list], prorata: tuple[list, list], slow: tuple[list, list]) -> dict:
    summaries, rows = main
    net = _net(summaries)
    shares = [s["net_micro"] / net for s in summaries] if net > 0 else []
    checks = {
        "net_pnl_positive": net > 0,
        "mean_60s_markout_nonnegative": (_mean_markout(rows) or -1) >= 0,
        "holds_under_prorata_queue": _net(prorata[0]) > 0,
        "holds_under_plus_100ms": _net(slow[0]) > 0,
        "no_game_over_25pct": bool(shares) and max(shares) <= GATE_MAX_GAME_SHARE,
    }
    return {"checks": checks, "pass": all(checks.values())}


def run(cfg: AppConfig, scfg_path: Path, *, holdout: bool, out_root: Path) -> dict:
    scfg = load_yaml(scfg_path)
    fees = FeeSchedule.load(cfg.root / "config" / "fees.yaml")
    cat = Catalog(cfg)
    r = Runner(cfg, scfg, cat, fees)
    games = cat.games(r.series)
    train, hold = split_holdout(games, cfg.settings.backtest.holdout_days)
    shash = hashlib.sha256(json.dumps(scfg, sort_keys=True).encode()).hexdigest()[:16]
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    out = out_root / scfg["strategy"] / f"{stamp}-{'holdout' if holdout else 'train'}-{shash}"
    out.mkdir(parents=True, exist_ok=True)
    meta = {
        "strategy": scfg["strategy"],
        "mode": "holdout" if holdout else "walk_forward",
        "seed": scfg["seed"],
        "git_sha": git_sha(cfg.root),
        "config_hash": cfg.config_hash(),
        "strategy_config_hash": shash,
        "strategy_config": scfg,
        "fees_source": fees.source,
        "fees_verified": fees.verified,
        "games_recorded": len(games),
        "games_train": len(train),
        "games_holdout": len(hold),
        "holdout_days": cfg.settings.backtest.holdout_days,
        "optimistic_assumptions": [
            "our orders never move the replayed book",
            "fills only on recorded trades at or through our price",
        ],
    }
    all_rows: list[dict] = []
    if holdout:
        params = dict(scfg["params"])
        main = [r.run_game(g, params) for g in hold]
        pror = [r.run_game(g, params, queue="prorata") for g in hold]
        slow = [r.run_game(g, params, extra_ms=100) for g in hold]
        m, p, s = _unpack(main), _unpack(pror), _unpack(slow)
        meta["params"] = params
        meta["net_micro"] = _net(m[0])
        meta["net_prorata_micro"] = _net(p[0])
        meta["net_plus100ms_micro"] = _net(s[0])
        meta["mean_60s_markout"] = _mean_markout(m[1])
        meta["gate_g4"] = gate_g4(m, p, s)
        per_game, all_rows = m
    else:
        points = grid_points(scfg["params"], scfg.get("grid") or {})
        fs = folds(train, int(scfg.get("walk_forward_folds", 4)))
        results: dict[int, dict[str, tuple[dict, list[dict]]]] = {}
        for i, pt in enumerate(points):
            results[i] = {g: r.run_game(g, pt) for g in train}
        insample = [
            {
                "point": i,
                "params": points[i],
                "net_micro": _net([v[0] for v in results[i].values()]),
            }
            for i in results
        ]
        wf = []
        for k in range(1, len(fs)):
            past = [g for f in fs[:k] for g in f]
            best = max(results, key=lambda i: (_net([results[i][g][0] for g in past]), -i))
            test = [results[best][g] for g in fs[k]]
            wf.append(
                {
                    "fold": k,
                    "chosen_point": best,
                    "params": points[best],
                    "test_games": fs[k],
                    "test_net_micro": _net([s for s, _ in test]),
                }
            )
            all_rows += [x for _, rows in test for x in rows]
        meta["grid"] = insample
        meta["walk_forward"] = wf
        meta["walk_forward_oos_net_micro"] = sum(w["test_net_micro"] for w in wf)
        meta["walk_forward_oos_mean_60s_markout"] = _mean_markout(all_rows)
        best_all = max(results, key=lambda i: (insample[i]["net_micro"], -i)) if results else None
        per_game = [v[0] for v in results[best_all].values()] if best_all is not None else []
    (out / "summary.json").write_text(json.dumps(meta, indent=1, default=str))
    if per_game:
        flat = [{k: v for k, v in g.items() if k != "rejects"} for g in per_game]
        pl.DataFrame(flat, infer_schema_length=None).write_csv(out / "per_game.csv")
    if all_rows:
        pl.DataFrame(all_rows, infer_schema_length=None).write_parquet(out / "fills.parquet")
    meta["out"] = str(out)
    return meta


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--config", required=True, help="strategy config, e.g. config/strategies/maker_fv.yaml"
    )
    ap.add_argument("--settings", default="config/settings.yaml")
    ap.add_argument("--holdout", action="store_true", help="run only the untouched holdout")
    ap.add_argument("--out", default="reports/backtests")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config(args.settings)
    meta = run(cfg, Path(args.config), holdout=args.holdout, out_root=cfg.root / args.out)
    keys = ("mode", "games_recorded", "games_train", "games_holdout", "out")
    print(json.dumps({k: meta[k] for k in keys}, indent=1))
    if "gate_g4" in meta:
        print(json.dumps(meta["gate_g4"], indent=1))
    if "walk_forward_oos_net_micro" in meta:
        print("walk-forward out-of-sample net $", meta["walk_forward_oos_net_micro"] / 1e6)


if __name__ == "__main__":
    main()
