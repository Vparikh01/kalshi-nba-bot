"""In-game WP model: parsing, priors, no look-ahead, monotonicity, end-of-game behaviour.
All data here is synthetic."""

from datetime import date

import numpy as np
import polars as pl
import pytest

from knba.config import WpIngameCfg
from knba.data.lookahead import LookAheadError, assert_no_lookahead
from knba.models import wp_ingame as wp

CFG = WpIngameCfg(train_seasons=["A"], holdout_season="B", hgb_max_iter=60, hgb_min_samples_leaf=50)


def act(n, period, clock, at="", sub="", loc="", h="", a="", desc=""):
    return {
        "actionNumber": n,
        "period": period,
        "clock": clock,
        "actionType": at,
        "subType": sub,
        "location": loc,
        "scoreHome": h,
        "scoreAway": a,
        "description": desc,
    }


ACTIONS = [
    act(1, 1, "PT12M00.00S", "period", "start", h="0", a="0"),
    act(2, 1, "PT12M00.00S", "Jump Ball", loc="h"),
    act(3, 1, "PT11M40.00S", "Made Shot", loc="h", h="2", a="0"),  # -> away ball
    act(4, 1, "PT11M20.00S", "Missed Shot", loc="v", desc="MISS x"),
    act(5, 1, "PT11M18.00S", "Rebound", loc="h"),  # -> home ball
    act(6, 1, "PT11M00.00S", "Foul", loc="v"),
    act(7, 1, "PT11M00.00S", "Free Throw", "Free Throw 1 of 2", loc="h", h="3", a="0"),
    act(8, 1, "PT11M00.00S", "Free Throw", "Free Throw 2 of 2", loc="h", h="4", a="0"),
    act(9, 1, "PT10M50.00S", "Turnover", "Bad Pass", loc="v"),  # -> home ball
    act(10, 1, "PT10M40.00S", "Free Throw", "Free Throw Technical", loc="v", h="4", a="1"),
    act(11, 1, "PT10M30.00S", "Free Throw", "Free Throw 1 of 1", loc="h", desc="MISS y"),
    act(12, 4, "PT00M00.00S", "Made Shot", loc="v", h="100", a="100"),
    act(13, 4, "PT00M00.00S", "period", "end", h="100", a="98"),  # stale score: ignored
    act(14, 5, "PT05M00.00S", "period", "start"),
    act(15, 5, "PT00M30.50S", "Made Shot", loc="v", h="100", a="103"),
    act(16, 5, "PT00M00.00S", "period", "end"),
]


def test_clock_and_time_helpers():
    assert wp._clock_secs("PT11M42.00S") == 702
    assert wp._clock_secs("PT00M00.50S") == 0.5
    assert wp.secs_left_of(1, 720) == 2880
    assert wp.secs_left_of(4, 30) == 30
    assert wp.secs_left_of(6, 100) == 100
    assert wp.elapsed_of(1, 720) == 0
    assert wp.elapsed_of(5, 0) == 2880 + 300
    assert wp.elapsed_of(6, 300) == 2880 + 300


def test_parse_actions_state_rows():
    df = wp.parse_actions("g", ACTIONS)
    # one row per (period, clock second); the 12:00 jump ball and start collapse
    assert df.height == len({(a["period"], a["clock"]) for a in ACTIONS})
    rows = {(r["period"], r["clock_s"]): r for r in df.iter_rows(named=True)}
    assert rows[(1, 720.0)]["poss"] == 0 and rows[(1, 720.0)]["secs_left"] == 2880
    assert rows[(1, 700.0)]["margin"] == 2 and rows[(1, 700.0)]["poss"] == -1
    assert rows[(1, 680.0)]["poss"] == -1  # missed shot: unchanged
    assert rows[(1, 678.0)]["poss"] == 1
    assert rows[(1, 660.0)]["margin"] == 4 and rows[(1, 660.0)]["poss"] == -1  # made last FT
    assert rows[(1, 650.0)]["poss"] == 1  # turnover by away
    assert rows[(1, 640.0)]["poss"] == 1 and rows[(1, 640.0)]["margin"] == 3  # technical
    assert rows[(1, 630.0)]["poss"] == 1  # missed last FT: unchanged until the rebound
    assert rows[(4, 0.0)]["margin"] == 0 and rows[(4, 0.0)]["secs_left"] == 0
    ot = rows[(5, 30.5)]
    assert ot["secs_left"] == 30.5 and ot["margin"] == -3 and ot["poss"] == 1
    assert ot["src_ms"] == (2880 + 300 - 30.5) * 1000
    assert (df["decision_ms"] > df["src_ms"]).all()
    assert df["src_ms"].is_sorted()


def test_parse_actions_flagrant_keeps_ball():
    acts = [
        act(1, 2, "PT05M00.00S", "Free Throw", "Free Throw Flagrant 2 of 2", loc="v", h="0", a="2")
    ]
    assert wp.parse_actions("g", acts)["poss"].to_list() == [-1]


def test_states_use_only_past_events():
    """Rows at or before time t are identical whether or not later events exist."""
    full = wp.parse_actions("g", ACTIONS)
    for k in range(1, len(ACTIONS)):
        part = wp.parse_actions("g", ACTIONS[:k])
        cut = part["src_ms"].max()
        # the last second of the truncated stream may be incomplete; compare strictly earlier rows
        a = full.filter(pl.col("src_ms") < cut)
        b = part.filter(pl.col("src_ms") < cut)
        assert a.equals(b)
    assert_no_lookahead(full, "decision_ms", ["src_ms"])


# ------------------------------------------------------------------------------------ priors


def _gamelog(games):
    """games: (game_id, date, home_id, away_id, home_pts, away_pts)."""
    rows = []
    for gid, d, h, a, hp, ap in games:
        for team, opp, pts, opts, home in ((h, a, hp, ap, True), (a, h, ap, hp, False)):
            rows.append(
                {
                    "GAME_ID": gid,
                    "GAME_DATE": d,
                    "TEAM_ID": team,
                    "MATCHUP": f"T{team} vs. T{opp}" if home else f"T{team} @ T{opp}",
                    "WL": "W" if pts > opts else "L",
                    "PTS": pts,
                    "PLUS_MINUS": pts - opts,
                }
            )
    return pl.DataFrame(rows)


PREV = _gamelog(
    [
        ("p1", "2020-01-01", 1, 2, 110, 100),  # team1 +10 (home)
        ("p2", "2020-01-03", 2, 1, 104, 100),  # team2 +4 at home
    ]
)
CUR = _gamelog(
    [
        ("c1", "2020-10-20", 1, 2, 100, 90),
        ("c2", "2020-10-22", 2, 1, 95, 101),
        ("c3", "2020-10-24", 1, 2, 99, 100),
    ]
)


def test_team_priors_hand_computed():
    pr = wp.team_priors([("S0", PREV), ("S1", CUR)], prior_games=2, carryover=0.5)
    # prev season avg margins: team1 (10 - 4)/2 = 3, team2 -3; hca = (10 + 4)/2 = 7
    # base = 0.5 * avg -> team1 1.5, team2 -1.5; rating = (base*2 + sum_before)/(2 + n_before)
    by = {r["game_id"]: r for r in pr.iter_rows(named=True)}
    assert by["c1"]["pre_margin"] == pytest.approx(1.5 - (-1.5) + 7)
    # c2: team2 home, after c1 (team2 -10): (-3 - 10)/3; team1: (3 + 10)/3
    assert by["c2"]["pre_margin"] == pytest.approx(-13 / 3 - 13 / 3 + 7)
    # c3: team1 after +10, +6 -> (3 + 16)/4; team2: (-3 - 16)/4
    assert by["c3"]["pre_margin"] == pytest.approx(19 / 4 + 19 / 4 + 7)
    assert by["c1"]["prior_src_date"] == date(2020, 1, 3)  # end of last season
    assert by["c3"]["prior_src_date"] == date(2020, 10, 22)
    assert by["c2"]["home_win"] == 0 and by["c1"]["home_win"] == 1
    assert_no_lookahead(pr, "game_date", ["prior_src_date"])


def test_team_priors_ignore_later_results():
    base = wp.team_priors([("S0", PREV), ("S1", CUR)], prior_games=2, carryover=0.5)
    flipped = CUR.with_columns(
        PLUS_MINUS=pl.when(pl.col("GAME_ID") == "c3")
        .then(-pl.col("PLUS_MINUS") * 9)
        .otherwise(pl.col("PLUS_MINUS"))
    )
    alt = wp.team_priors([("S0", PREV), ("S1", flipped)], prior_games=2, carryover=0.5)
    assert base["pre_margin"].to_list() == alt["pre_margin"].to_list()


def test_team_priors_need_two_seasons():
    with pytest.raises(ValueError):
        wp.team_priors([("S0", PREV)], prior_games=2, carryover=0.5)


def test_team_priors_reject_overlapping_or_unordered_seasons():
    with pytest.raises(ValueError):
        wp.team_priors([("S1", CUR), ("S0", PREV)], prior_games=2, carryover=0.5)
    with pytest.raises(ValueError):
        wp.team_priors([("S0", PREV), ("S0", PREV)], prior_games=2, carryover=0.5)


def test_wp_config_seasons_disjoint_and_ordered():
    with pytest.raises(ValueError):
        WpIngameCfg(train_seasons=["2021-22"], holdout_season="2021-22")
    with pytest.raises(ValueError):
        WpIngameCfg(train_seasons=["2023-24"], holdout_season="2022-23")
    with pytest.raises(ValueError):
        WpIngameCfg(train_seasons=["2021-22"], holdout_season="2022-23", prior_seasons=["2021-22"])


def test_build_states_rejects_lookahead():
    states = wp.parse_actions(
        "c1",
        [
            act(1, 1, "PT12M00.00S", "period", "start", h="0", a="0"),
            act(2, 4, "PT00M00.00S", "Made Shot", loc="h", h="100", a="90"),
        ],
    )
    pr = wp.team_priors([("S0", PREV), ("S1", CUR)], prior_games=2, carryover=0.5)
    ok = wp.build_states(states, pr)
    assert ok.height == 2 and ok["home_win"].to_list() == [1, 1]
    bad = pr.with_columns(prior_src_date=pl.col("game_date"))
    with pytest.raises(LookAheadError):
        wp.build_states(states, bad)
    wrong_score = states.with_columns(margin=pl.lit(-5, pl.Int32))
    assert wp.build_states(wrong_score, pr).height == 0


def test_spread_to_pre_margin():
    assert wp.pre_margin_from_spread(-5.5) == 5.5


# ------------------------------------------------------------------------------------- model


def synthetic_states(n_games: int, seed: int) -> pl.DataFrame:
    rng = np.random.default_rng(seed)
    step = 20
    secs = np.arange(2880, -1, -step, dtype=float)
    out = []
    for g in range(n_games):
        pre = rng.normal(0, 5)
        inc = rng.normal(pre / len(secs), 12 / np.sqrt(len(secs)), size=len(secs) - 1)
        m = np.concatenate([[0.0], np.cumsum(inc)]).round().astype(int)
        if m[-1] == 0:
            m[-1] = 1
        period = np.where(secs > 0, 4 - ((secs - 1) // 720).astype(int), 4)
        out.append(
            pl.DataFrame(
                {
                    "game_id": f"g{g}",
                    "margin": m,
                    "secs_left": secs,
                    "period": period,
                    "poss": rng.integers(-1, 2, size=len(secs)),
                    "pre_margin": pre,
                    "home_win": int(m[-1] > 0),
                },
                schema_overrides={"margin": pl.Int32, "period": pl.Int16, "poss": pl.Int8},
            )
        )
    return pl.concat(out)


@pytest.fixture(scope="module")
def fitted():
    train = synthetic_states(500, seed=1)
    return {k: wp.WinProbModel(k, CFG).fit(train) for k in ("lr", "hgb")}, train


@pytest.mark.parametrize("kind", ["lr", "hgb"])
def test_monotone_in_margin(fitted, kind):
    models, _ = fitted
    assert wp.monotone_violations(models[kind]) == 0


@pytest.mark.parametrize("kind", ["lr", "hgb"])
def test_end_of_game_is_exact(fitted, kind):
    m = fitted[0][kind]
    assert m.predict_state(1, 0, 4) == 1.0
    assert m.predict_state(-1, 0, 4, pre_margin=10) == 0.0
    assert m.predict_state(2, 0, 6) == 1.0
    # tie at the buzzer is overtime, not a result
    assert 0.05 < m.predict_state(0, 0, 4) < 0.95
    # still in play at 0s of Q1-Q3 boundaries
    assert 0 < m.predict_state(3, 0, 2) < 1


def test_lr_approaches_certainty_late(fitted):
    m = fitted[0]["lr"]
    assert m.predict_state(6, 3, 4) > 0.99
    assert m.predict_state(-6, 3, 4) < 0.01
    assert abs(m.predict_state(0, 2880, 1) - 0.5) < 0.1
    assert m.lr_margin_slope_min() >= 0


def test_predictions_valid_and_deterministic(fitted):
    models, train = fitted
    test = synthetic_states(50, seed=2)
    again = wp.WinProbModel("hgb", CFG).fit(train)
    p1, p2 = models["hgb"].predict(test), again.predict(test)
    assert np.array_equal(p1, p2)
    for m in models.values():
        p = m.predict(test)
        assert ((p >= 0) & (p <= 1)).all()


def test_beats_prior_on_synthetic_holdout(fitted):
    from knba.models import evaluate as ev

    models, _ = fitted
    test = synthetic_states(200, seed=3).filter(pl.col("secs_left") > 0)
    y = test["home_win"].to_numpy()
    for m in models.values():
        assert ev.brier(y, m.predict(test)) < ev.brier(y, np.full(len(y), y.mean()))


def test_phase_labels():
    df = pl.DataFrame({"period": [1, 3, 4, 4, 5], "secs_left": [2000.0, 900, 301, 300, 100]})
    assert wp.phase(df)["phase"].to_list() == [
        "Q1-Q3",
        "Q1-Q3",
        "Q4 >5min",
        "final 5min+OT",
        "final 5min+OT",
    ]


def test_unfitted_model_raises():
    with pytest.raises(RuntimeError):
        wp.WinProbModel("lr", CFG).predict_state(0, 100, 4)


def test_parse_actions_ignores_score_glitches():
    acts = [
        act(1, 4, "PT01M00.00S", "Made Shot", loc="h", h="110", a="108"),
        act(2, 4, "PT00M30.00S", "Free Throw", "Free Throw 1 of 2", loc="h", h="0", a="1"),
        act(3, 4, "PT00M20.00S", "Made Shot", loc="v", h="111", a="110"),
        act(4, 4, "PT00M00.00S", "period", "end", h="109", a="110"),
    ]
    assert wp.parse_actions("g", acts)["margin"].to_list() == [2, 2, 1, 1]


def test_grid_states_strictly_before_and_clock_advanced():
    st = wp.parse_actions("g", ACTIONS)  # ends at 2880 + 300 s (one overtime)
    g = wp.grid_states(st, step_s=60)
    assert g["decision_ms"].to_list() == [i * 60_000 for i in range(53)]  # 0 .. 3120 s
    later = g.filter(pl.col("decision_ms") > 0)
    assert (later["src_ms"] < later["decision_ms"]).all()
    r = {x["decision_ms"] // 1000: x for x in g.iter_rows(named=True)}
    assert r[0]["margin"] == 0 and r[0]["secs_left"] == 2880 and r[0]["period"] == 1
    assert r[60]["margin"] == 2 and r[60]["secs_left"] == 2820 and r[60]["period"] == 1
    assert r[2880]["period"] == 5 and r[2880]["secs_left"] == 300 and r[2880]["margin"] == 3
    assert r[3120]["period"] == 5 and r[3120]["secs_left"] == 60 and r[3120]["margin"] == 0
    st2 = wp.parse_actions(
        "g",
        [
            act(1, 1, "PT12M00.00S", "period", "start"),
            act(2, 1, "PT11M00.00S", "Made Shot", loc="h", h="2", a="0"),
            act(3, 1, "PT10M00.00S", "Made Shot", loc="h", h="4", a="0"),
        ],
    )
    # the basket at exactly 60 s is not known "before" 60 s
    assert wp.grid_states(st2, step_s=60)["margin"].to_list() == [0, 0]


def test_save_load_round_trip(fitted, tmp_path):
    models, _ = fitted
    test = synthetic_states(20, seed=4)
    for k, m in models.items():
        m.save(tmp_path / f"{k}.joblib")
        back = wp.WinProbModel.load(tmp_path / f"{k}.joblib")
        assert back.kind == k
        assert np.array_equal(back.predict(test), m.predict(test))
        assert back.predict_state(3, 0, 4) == 1.0
