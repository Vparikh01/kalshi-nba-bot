"""In-game NBA win probability (home team wins), trained on past-season play-by-play.

Data: ``knba.data.nba_history`` writes LeagueGameLog per season and one PlayByPlayV3 response per
game under ``paths.external/nba_pbp``.

State rows. One row per (game, period, clock second) that has at least one event; the row is the
state *after* every event at that second. Features:

* ``margin``: home minus away score.
* ``secs_left``: regulation seconds left (``(4 - period) * 720 + clock``); in overtime the seconds
  left in the current 5-minute period (further overtimes are not counted).
* ``poss``: +1 home ball, -1 away ball, 0 unknown. Heuristic from the event stream only: a
  rebound gives the ball to the rebounding side; a made field goal, a made last free throw of a
  trip, or a turnover gives it to the other side; flagrant / clear-path free throws keep it;
  period starts and jump balls reset it to unknown.
* ``pre_margin``: pregame expected home margin (points). Today it comes from team ratings
  (``team_priors``): each team's average point margin in this season's games *strictly before
  the game date*, shrunk toward a carried-over fraction of last season's average margin, plus
  last season's league-wide home-court edge. When recorded sportsbook lines exist, pass
  ``pre_margin = -home_spread`` instead (``pre_margin_from_spread``); retrain or recalibrate
  then, because spreads are sharper than these ratings.

No look-ahead: every state row carries ``src_ms`` (game-clock time of the last event used) and
``decision_ms = src_ms + 1``; every game carries ``prior_src_date`` (the latest game date its
rating used) which is before ``game_date``. ``build_states`` checks both with
``assert_no_lookahead``.

End of game. ``secs_left == 0`` in period >= 4 with a non-zero margin is a finished game and the
prediction is exactly 1 or 0. A tie at 0 seconds becomes the start of the next overtime
(``secs_left = 300``). The model is monotone non-decreasing in ``margin`` (logistic: checked
non-negative coefficients on every margin term; gradient boosting: ``monotonic_cst``).

    uv run python -m knba.models.wp_ingame --config config/settings.yaml
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import logging
import subprocess
import sys
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Literal

import numpy as np
import polars as pl

from knba.config import AppConfig, WpIngameCfg, load_config
from knba.data.lookahead import assert_no_lookahead
from knba.models import evaluate as ev

log = logging.getLogger("knba.wp_ingame")

REG_SECS = 4 * 720
OT_SECS = 300
MODEL_VERSION = 1

# ------------------------------------------------------------------------------------ priors


def _team_games(gamelog: pl.DataFrame) -> pl.DataFrame:
    return gamelog.select(
        game_id=pl.col("GAME_ID").cast(pl.Utf8),
        game_date=pl.col("GAME_DATE").cast(pl.Utf8).str.to_date("%Y-%m-%d"),
        team_id=pl.col("TEAM_ID").cast(pl.Int64),
        is_home=pl.col("MATCHUP").str.contains(" vs. ", literal=True),
        pts=pl.col("PTS").cast(pl.Int64),
        plus_minus=pl.col("PLUS_MINUS").cast(pl.Float64),
        win=pl.col("WL") == "W",
    )


def games_from_gamelog(gamelog: pl.DataFrame) -> pl.DataFrame:
    """One row per game: ids, date, home/away team and points, ``home_win``."""
    tg = _team_games(gamelog)
    h = tg.filter(pl.col("is_home"))
    a = tg.filter(~pl.col("is_home"))
    g = h.join(a, on=["game_id", "game_date"], suffix="_a").select(
        "game_id",
        "game_date",
        home_id=pl.col("team_id"),
        away_id=pl.col("team_id_a"),
        home_pts=pl.col("pts"),
        away_pts=pl.col("pts_a"),
        home_win=pl.col("win").cast(pl.Int8),
    )
    return g.sort("game_date", "game_id")


def team_priors(
    gamelogs: Sequence[tuple[str, pl.DataFrame]],
    *,
    prior_games: float,
    carryover: float,
) -> pl.DataFrame:
    """Pregame expected home margin for every game of every season after the first.

    ``gamelogs`` is ``[(season, LeagueGameLog frame), ...]`` in chronological order. The first
    season only seeds ratings. Uses only games strictly before each game's date."""
    out = []
    prev_rating: dict[int, float] = {}
    prev_hca = 0.0
    prev_end = None
    for i, (season, gl) in enumerate(gamelogs):
        tg = _team_games(gl).sort("team_id", "game_date")
        if i > 0:
            prior = pl.DataFrame(
                {
                    "team_id": list(prev_rating),
                    "base": [carryover * v for v in prev_rating.values()],
                },
                schema={"team_id": pl.Int64, "base": pl.Float64},
            )
            r = (
                tg.join(prior, on="team_id", how="left")
                .with_columns(pl.col("base").fill_null(0.0))
                .with_columns(
                    n_before=pl.int_range(pl.len()).over("team_id").cast(pl.Float64),
                    sum_before=pl.col("plus_minus").cum_sum().over("team_id")
                    - pl.col("plus_minus"),
                    last_date=pl.col("game_date").shift(1).over("team_id"),
                )
                .with_columns(
                    rating=(pl.col("base") * prior_games + pl.col("sum_before"))
                    / (prior_games + pl.col("n_before")),
                    last_date=pl.col("last_date").fill_null(prev_end),
                )
                .select("game_id", "team_id", "rating", "last_date")
            )
            g = games_from_gamelog(gl)
            g = (
                g.join(
                    r.rename({"team_id": "home_id", "rating": "r_home", "last_date": "d_home"}),
                    on=["game_id", "home_id"],
                )
                .join(
                    r.rename({"team_id": "away_id", "rating": "r_away", "last_date": "d_away"}),
                    on=["game_id", "away_id"],
                )
                .with_columns(
                    season=pl.lit(season),
                    hca=pl.lit(prev_hca),
                    pre_margin=pl.col("r_home") - pl.col("r_away") + prev_hca,
                    prior_src_date=pl.max_horizontal("d_home", "d_away"),
                )
                .drop("d_home", "d_away")
            )
            out.append(g)
        # seed the next season from this full season (all of it is before next season starts)
        avg = tg.group_by("team_id").agg(pl.col("plus_minus").mean())
        prev_rating = dict(zip(avg["team_id"].to_list(), avg["plus_minus"].to_list(), strict=True))
        gg = games_from_gamelog(gl)
        prev_hca = float((gg["home_pts"] - gg["away_pts"]).mean())
        prev_end = tg["game_date"].max()
    if not out:
        raise ValueError("need at least two seasons of game logs (one seeds the priors)")
    return pl.concat(out).sort("game_date", "game_id")


def pre_margin_from_spread(home_spread: float) -> float:
    """Sportsbook home spread (e.g. -5.5 = home favoured by 5.5) to expected home margin."""
    return -float(home_spread)


# ------------------------------------------------------------------------------- play-by-play


def _clock_secs(clock: str) -> float:
    # "PT11M42.00S"
    c = clock.removeprefix("PT").removesuffix("S")
    m, s = c.split("M") if "M" in c else ("0", c)
    return int(m) * 60 + float(s)


def secs_left_of(period: int, clock_s: float) -> float:
    return (4 - period) * 720 + clock_s if period <= 4 else clock_s


def elapsed_of(period: int, clock_s: float) -> float:
    if period <= 4:
        return (period - 1) * 720 + (720 - clock_s)
    return REG_SECS + (period - 5) * OT_SECS + (OT_SECS - clock_s)


def _last_of_trip(sub: str) -> bool | None:
    """True if the free throw is the last of its trip; None for technicals (no possession)."""
    s = sub.lower()
    if "technical" in s:
        return None
    parts = s.rsplit(" of ", 1)
    if len(parts) != 2:
        return None
    try:
        return int(parts[0].split()[-1]) == int(parts[1])
    except ValueError:
        return None


def parse_actions(game_id: str, actions: Iterable[dict]) -> pl.DataFrame:
    """State rows (after all events at each game second) from PlayByPlayV3 ``actions``."""
    home = away = 0
    poss = 0
    rows: dict[tuple[int, float], tuple] = {}
    for a in actions:
        period = int(a["period"])
        clock_s = _clock_secs(a["clock"])
        at = a.get("actionType") or ""
        sh, sa = a.get("scoreHome"), a.get("scoreAway")
        # The feed's score fields are sometimes stale or garbage (period markers carrying an old
        # score; a free throw stamped "0-1" late in a game). Ignore period markers and any update
        # that would lower either side's score.
        if at != "period" and sh not in (None, "") and sa not in (None, ""):
            nh, na = int(sh), int(sa)
            if nh >= home and na >= away:
                home, away = nh, na
        side = {"h": 1, "v": -1}.get(a.get("location") or "", 0)
        sub = a.get("subType") or ""
        desc = a.get("description") or ""
        if at == "period" or at == "Jump Ball":
            poss = 0
        elif side:
            if at == "Rebound":
                poss = side
            elif at == "Made Shot" or at == "Turnover":
                poss = -side
            elif at == "Free Throw":
                last = _last_of_trip(sub)
                keeps = "flagrant" in sub.lower() or "clear path" in sub.lower()
                if last and keeps:
                    poss = side
                elif last and not desc.upper().startswith("MISS"):
                    poss = -side
        key = (period, clock_s)
        rows[key] = (period, clock_s, home - away, poss, int(a.get("actionNumber", 0)))
    if not rows:
        return pl.DataFrame(schema=STATE_SCHEMA)
    per, clk, mar, pos, num = zip(*rows.values(), strict=True)
    df = pl.DataFrame(
        {"period": per, "clock_s": clk, "margin": mar, "poss": pos, "action_number": num},
        schema={
            "period": pl.Int16,
            "clock_s": pl.Float64,
            "margin": pl.Int32,
            "poss": pl.Int8,
            "action_number": pl.Int32,
        },
    )
    df = df.with_columns(
        game_id=pl.lit(game_id),
        secs_left=pl.when(pl.col("period") <= 4)
        .then((4 - pl.col("period")).cast(pl.Float64) * 720 + pl.col("clock_s"))
        .otherwise(pl.col("clock_s")),
        src_ms=(
            pl.when(pl.col("period") <= 4)
            .then((pl.col("period") - 1).cast(pl.Float64) * 720 + 720 - pl.col("clock_s"))
            .otherwise(
                REG_SECS
                + (pl.col("period") - 5).cast(pl.Float64) * OT_SECS
                + OT_SECS
                - pl.col("clock_s")
            )
            * 1000
        ).cast(pl.Int64),
    ).sort("src_ms", "action_number")
    return df.with_columns(decision_ms=pl.col("src_ms") + 1).select(list(STATE_SCHEMA))


STATE_SCHEMA = {
    "game_id": pl.Utf8,
    "period": pl.Int16,
    "clock_s": pl.Float64,
    "secs_left": pl.Float64,
    "margin": pl.Int32,
    "poss": pl.Int8,
    "action_number": pl.Int32,
    "src_ms": pl.Int64,
    "decision_ms": pl.Int64,
}


def load_pbp_file(path: Path) -> list[dict]:
    return json.loads(gzip.decompress(path.read_bytes()))["game"]["actions"]


def season_states(pbp_dir: Path, season: str, cache_dir: Path | None = None) -> pl.DataFrame:
    """Parse every game file of ``season`` (cached as parquet when ``cache_dir`` is set)."""
    files = sorted((pbp_dir / "pbp" / season).glob("*.json.gz"))
    cache = cache_dir / f"states_{season}.parquet" if cache_dir else None
    if cache and cache.exists():
        df = pl.read_parquet(cache)
        if df["game_id"].n_unique() == len(files):
            return df
    parts = [parse_actions(f.name.split(".")[0], load_pbp_file(f)) for f in files]
    df = pl.concat(parts) if parts else pl.DataFrame(schema=STATE_SCHEMA)
    if cache:
        cache.parent.mkdir(parents=True, exist_ok=True)
        df.write_parquet(cache)
    return df


def build_states(states: pl.DataFrame, priors: pl.DataFrame) -> pl.DataFrame:
    """Join state rows to game priors and labels; drop games whose final PBP score disagrees with
    the game log. Asserts no look-ahead on both clocks."""
    final = states.sort("src_ms").group_by("game_id").agg(final_margin=pl.col("margin").last())
    df = states.join(priors, on="game_id", how="inner").join(final, on="game_id")
    bad = df.filter(pl.col("final_margin") != pl.col("home_pts") - pl.col("away_pts"))
    if bad.height:
        log.warning(
            "dropping %d games whose PBP final score != game log", bad["game_id"].n_unique()
        )
        df = df.filter(~pl.col("game_id").is_in(bad["game_id"].unique().implode()))
    assert_no_lookahead(df, "decision_ms", ["src_ms"])
    assert_no_lookahead(df, "game_date", ["prior_src_date"])
    return df


# ---------------------------------------------------------------------------------- features


def normalize(df: pl.DataFrame) -> pl.DataFrame:
    """Tie at 0s in period >= 4 becomes the start of the next overtime; adds ``game_over``."""
    tie_end = (pl.col("secs_left") <= 0) & (pl.col("period") >= 4) & (pl.col("margin") == 0)
    df = df.with_columns(
        secs_left=pl.when(tie_end).then(float(OT_SECS)).otherwise(pl.col("secs_left")),
        period=pl.when(tie_end).then(pl.col("period") + 1).otherwise(pl.col("period")),
        poss=pl.when(tie_end).then(0).otherwise(pl.col("poss")).cast(pl.Int8),
    )
    over = (pl.col("secs_left") <= 0) & (pl.col("period") >= 4) & (pl.col("margin") != 0)
    return df.with_columns(game_over=over)


def engineer(df: pl.DataFrame) -> pl.DataFrame:
    s = pl.col("secs_left").clip(lower_bound=0)
    root = (s + 1).sqrt()
    frac = s / REG_SECS
    return df.with_columns(
        z_margin=pl.col("margin").cast(pl.Float64) / root,
        z_pre=pl.col("pre_margin") * frac / root,
        z_poss=pl.col("poss").cast(pl.Float64) / root,
        frac=frac,
        is_ot=(pl.col("period") >= 5).cast(pl.Float64),
    )


LR_FEATURES = ["z_margin", "z_pre", "z_poss", "margin", "pre_margin"]
HGB_FEATURES = ["margin", "secs_left", "poss", "pre_margin", "z_margin", "z_pre", "is_ot"]
HGB_MONOTONE = [1, 0, 1, 1, 1, 1, 0]


def phase(df: pl.DataFrame) -> pl.DataFrame:
    """Q1-Q3, Q4 non-clutch (more than 5 minutes left), final 5 min (incl. overtime)."""
    return df.with_columns(
        phase=pl.when(pl.col("period") <= 3)
        .then(pl.lit("Q1-Q3"))
        .when((pl.col("period") == 4) & (pl.col("secs_left") > 300))
        .then(pl.lit("Q4 >5min"))
        .otherwise(pl.lit("final 5min+OT"))
    )


# ------------------------------------------------------------------------------------- model


class WinProbModel:
    """``kind`` = ``lr`` (logistic on engineered features) or ``hgb`` (monotone boosted trees)."""

    def __init__(self, kind: Literal["lr", "hgb"], cfg: WpIngameCfg) -> None:
        self.kind = kind
        self.seed = cfg.seed
        self.cfg = cfg
        self.est = None

    @property
    def features(self) -> list[str]:
        return LR_FEATURES if self.kind == "lr" else HGB_FEATURES

    def _make(self):
        if self.kind == "lr":
            from sklearn.linear_model import LogisticRegression
            from sklearn.pipeline import make_pipeline
            from sklearn.preprocessing import StandardScaler

            return make_pipeline(
                StandardScaler(), LogisticRegression(C=1.0, max_iter=2000, random_state=self.seed)
            )
        from sklearn.ensemble import HistGradientBoostingClassifier

        return HistGradientBoostingClassifier(
            max_iter=self.cfg.hgb_max_iter,
            learning_rate=self.cfg.hgb_learning_rate,
            max_leaf_nodes=self.cfg.hgb_max_leaf_nodes,
            min_samples_leaf=self.cfg.hgb_min_samples_leaf,
            monotonic_cst=HGB_MONOTONE,
            early_stopping=False,
            random_state=self.seed,
        )

    def fit(self, df: pl.DataFrame, y_col: str = "home_win") -> WinProbModel:
        d = engineer(normalize(df)).filter(~pl.col("game_over"))
        x = d.select(self.features).to_numpy()
        y = d[y_col].to_numpy()
        self.est = self._make().fit(x, y)
        if self.kind == "lr":
            slope = self.lr_margin_slope_min()
            if slope < 0:
                raise ValueError(f"logistic fit is not monotone in margin (slope {slope})")
        return self

    def raw_coefficients(self) -> dict[str, float]:
        """Logistic coefficients in original feature units (undoing the scaler)."""
        scaler, lr = self.est[0], self.est[-1]
        b = lr.coef_[0] / scaler.scale_
        return dict(zip(LR_FEATURES, (float(x) for x in b), strict=True))

    def lr_margin_slope_min(self) -> float:
        """Smallest d logit / d margin over all states: b_z / sqrt(s + 1) + b_m for s in
        [0, 2880] (margin enters only through ``z_margin`` and ``margin``)."""
        b = self.raw_coefficients()
        bz, bm = b["z_margin"], b["margin"]
        return min(bz + bm, bz / np.sqrt(REG_SECS + 1) + bm)

    def coefficients(self) -> dict[str, float]:
        """Logistic coefficients per *standardised* feature (sign = direction)."""
        if self.kind != "lr" or self.est is None:
            return {}
        c = self.est[-1]
        return {"intercept": float(c.intercept_[0])} | {
            k: float(v) for k, v in zip(LR_FEATURES, c.coef_[0], strict=True)
        }

    def predict(self, df: pl.DataFrame) -> np.ndarray:
        """P(home win) per row. Needs ``margin, secs_left, period, poss, pre_margin``."""
        if self.est is None:
            raise RuntimeError("model not fitted")
        d = engineer(normalize(df))
        p = self.est.predict_proba(d.select(self.features).to_numpy())[:, 1]
        over = d["game_over"].to_numpy()
        won = (d["margin"].to_numpy() > 0).astype(float)
        return np.where(over, won, p)

    def predict_state(
        self, margin: int, secs_left: float, period: int, poss: int = 0, pre_margin: float = 0.0
    ) -> float:
        row = pl.DataFrame(
            {
                "margin": [margin],
                "secs_left": [float(secs_left)],
                "period": [period],
                "poss": [poss],
                "pre_margin": [float(pre_margin)],
            },
            schema={
                "margin": pl.Int32,
                "secs_left": pl.Float64,
                "period": pl.Int16,
                "poss": pl.Int8,
                "pre_margin": pl.Float64,
            },
        )
        return float(self.predict(row)[0])


def monotone_violations(model: WinProbModel, *, tol: float = 1e-12) -> int:
    """Count grid points where P(home win) decreases as margin increases by one point."""
    margins = np.arange(-40, 41)
    bad = 0
    for secs in (2880, 2000, 1440, 720, 300, 120, 30, 5, 1):
        period = 4 if secs <= 720 else 4 - int((secs - 1) // 720)
        for pre in (-10.0, 0.0, 10.0):
            for poss in (-1, 0, 1):
                df = pl.DataFrame(
                    {
                        "margin": margins,
                        "secs_left": float(secs),
                        "period": period,
                        "poss": poss,
                        "pre_margin": pre,
                    },
                    schema={
                        "margin": pl.Int32,
                        "secs_left": pl.Float64,
                        "period": pl.Int16,
                        "poss": pl.Int8,
                        "pre_margin": pl.Float64,
                    },
                )
                p = model.predict(df)
                bad += int((np.diff(p) < -tol).sum())
    return bad


# ------------------------------------------------------------------------------------ driver


def git_sha(repo: Path) -> str:
    try:
        sha = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=True
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "status", "--porcelain", "--untracked-files=no"],
            cwd=repo,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        return sha + ("-dirty" if dirty else "")
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def load_gamelogs(pbp_dir: Path, seasons: Sequence[str]) -> list[tuple[str, pl.DataFrame]]:
    return [(s, pl.read_parquet(pbp_dir / "gamelog" / f"{s}.parquet")) for s in seasons]


def _md_table(df: pl.DataFrame, floats: int = 4) -> str:
    cols = df.columns
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    for r in df.iter_rows():
        cells = [f"{v:.{floats}f}" if isinstance(v, float) else str(v) for v in r]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def run(cfg: AppConfig, pbp_dir: Path, model_dir: Path, report_dir: Path) -> dict:
    wcfg = cfg.settings.models.wp_ingame
    if wcfg is None:
        raise ValueError("settings.models.wp_ingame is missing")
    seasons = [*wcfg.train_seasons, wcfg.holdout_season]
    gls = load_gamelogs(pbp_dir, [*wcfg.prior_seasons, *seasons])
    priors = team_priors(gls, prior_games=wcfg.prior_games, carryover=wcfg.prior_carryover)
    cache = model_dir / "cache"
    states = {s: season_states(pbp_dir, s, cache) for s in seasons}
    train = build_states(pl.concat([states[s] for s in wcfg.train_seasons]), priors)
    test = build_states(states[wcfg.holdout_season], priors)
    log.info(
        "train rows %d games %d; holdout rows %d games %d",
        train.height,
        train["game_id"].n_unique(),
        test.height,
        test["game_id"].n_unique(),
    )

    models = {k: WinProbModel(k, wcfg).fit(train) for k in ("lr", "hgb")}
    tt = phase(normalize(test))
    pred = tt.with_columns(
        **{f"p_{k}": pl.Series(m.predict(test)) for k, m in models.items()},
        p_prior=pl.Series(_prior_only(train, test)),
    )
    live = pred.filter(~pl.col("game_over"))
    cols = ["p_lr", "p_hgb", "p_prior"]
    scores = ev.score_table(live, "home_win", cols, by="phase")
    tip = live.filter(pl.col("src_ms") == 0)
    scores_tip = ev.score_table(tip, "home_win", cols) if tip.height else None
    cal = {k: ev.calibration_table(live, "home_win", f"p_{k}", by="phase") for k in ("lr", "hgb")}
    end = pred.filter(pl.col("game_over"))
    end_ok = bool(((end["p_lr"] == end["home_win"]) & (end["p_hgb"] == end["home_win"])).all())

    model_dir.mkdir(parents=True, exist_ok=True)
    report_dir.mkdir(parents=True, exist_ok=True)
    import joblib

    for k, m in models.items():
        joblib.dump(
            {"version": MODEL_VERSION, "kind": k, "features": m.features, "est": m.est},
            model_dir / f"wp_{k}.joblib",
        )
    scores.write_csv(report_dir / "scores_by_phase.csv")
    for k, t in cal.items():
        t.write_csv(report_dir / f"calibration_{k}.csv")

    meta = {
        "model_version": MODEL_VERSION,
        "git_sha": git_sha(cfg.root),
        "config_hash": cfg.config_hash(),
        "wp_config_hash": hashlib.sha256(
            json.dumps(wcfg.model_dump(mode="json"), sort_keys=True).encode()
        ).hexdigest()[:16],
        "seed": wcfg.seed,
        "train_seasons": wcfg.train_seasons,
        "holdout_season": wcfg.holdout_season,
        "prior_seasons": wcfg.prior_seasons,
        "train_games": train["game_id"].n_unique(),
        "train_rows": train.height,
        "holdout_games": test["game_id"].n_unique(),
        "holdout_rows": test.height,
        "holdout_live_rows": live.height,
        "monotone_violations": {k: monotone_violations(m) for k, m in models.items()},
        "end_of_game_exact": end_ok,
        "end_of_game_rows": end.height,
        "lr_coefficients_standardised": models["lr"].coefficients(),
        "holdout_scores": scores.to_dicts(),
        "holdout_scores_tipoff": scores_tip.to_dicts() if scores_tip is not None else [],
        "ece": {k: ev.expected_calibration_error(live, "home_win", f"p_{k}") for k in models},
        "pre_margin_holdout_mean_abs": float(test.unique("game_id")["pre_margin"].abs().mean()),
    }
    (model_dir / "meta.json").write_text(json.dumps(meta, indent=1))
    (report_dir / "meta.json").write_text(json.dumps(meta, indent=1))
    meta["_tables"] = {"scores": scores, "cal": cal, "tip": scores_tip}
    return meta


def _prior_only(train: pl.DataFrame, test: pl.DataFrame) -> np.ndarray:
    """Context baseline: logistic on ``pre_margin`` alone (ignores the score)."""
    from sklearn.linear_model import LogisticRegression

    g = train.unique("game_id")
    lr = LogisticRegression().fit(g.select("pre_margin").to_numpy(), g["home_win"].to_numpy())
    return lr.predict_proba(test.select("pre_margin").to_numpy())[:, 1]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Train and evaluate the in-game WP models")
    ap.add_argument("--config", default="config/settings.yaml")
    ap.add_argument("--pbp-dir", type=Path, default=None, help="default: paths.external/nba_pbp")
    ap.add_argument(
        "--model-dir", type=Path, default=None, help="default: paths.external/models/wp_ingame"
    )
    ap.add_argument("--report-dir", type=Path, default=Path("reports/M3_wp"))
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    cfg = load_config(args.config)
    ext = cfg.path("external")
    meta = run(
        cfg,
        args.pbp_dir or ext / "nba_pbp",
        args.model_dir or ext / "models" / "wp_ingame",
        args.report_dir,
    )
    t = meta.pop("_tables")
    print(json.dumps({k: v for k, v in meta.items() if k != "holdout_scores"}, indent=1))
    print(_md_table(t["scores"]))
    for k, c in t["cal"].items():
        print(f"\n{k}\n" + _md_table(c))
    return 0


if __name__ == "__main__":
    sys.exit(main())
