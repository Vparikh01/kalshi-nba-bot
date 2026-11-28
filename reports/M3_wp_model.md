# M3: in-game win-probability model (no Kalshi data)

Date: 2026-11-27. Git SHA `16d89b04ff85cf60e39981dfbd82d6c3484de89e`, config hash `6ae33e590f26682c` (wp section `35ad5330b84ca9be`), seed 20261127, scikit-learn 1.9.1. Full numbers are in `reports/M3_wp/` (CSVs and `meta.json`). Regenerate with `make train-wp`. Two runs gave identical metrics, up to float noise at 1e-17.

## What was built
- `knba.data.nba_history`: a resumable, throttled pull (≤1 req/s) of `LeagueGameLog` and `PlayByPlayV3` through `nba_api` 1.12.0. One gzipped file per game goes under `data/external/nba_pbp/`.
- `knba.models.wp_ingame`:
  - Builds state rows: margin, seconds left (overtime handled), heuristic possession, and a pregame team-rating prior.
  - Fits two models: a logistic regression on engineered features and a monotone `HistGradientBoostingClassifier`.
  - Returns exactly 0/1 at the final buzzer.
  - Evaluates on a held-out season.
  - Artifacts: `data/external/models/wp_ingame/{wp_lr,wp_hgb}.joblib` and `meta.json`. Load them with `WinProbModel.load`.
- `knba.models.evaluate`: Brier score, log loss, calibration tables and per-group score tables, reusable for the later comparison against the Kalshi mid.
- `knba.models.devig`: multiplicative, additive, power and Shin de-vig methods, plus a weighted consensus across books using `settings.models.devig` (D13).
- Design decisions are in `docs/decisions.md` D13 and D14.

## Data
| | seasons | games | state rows |
|---|---|---|---|
| pulled | 2021-22, 2022-23, 2023-24, 2024-25 regular seasons (+ 2020-21 game log for priors) | 4,920 PBP files, 0 failed | |
| train | 2021-22 .. 2023-24 | 3,690 | 1,202,450 |
| holdout | 2024-25 (never used for fitting or tuning) | 1,225 | 405,857 |

- Disk use: 87 MB raw gzip JSON plus a 14 MB parsed-state cache.
- 5 games were dropped (across all seasons) because their final play-by-play score still disagreed with the game log.
- The pull took about 85 minutes. stats.nba.com did not block it; there were 4 transient timeouts or dropped connections, and the retries recovered all of them.

## Held-out results (2024-25)
Primary scoring is time-uniform: each game is sampled once per game-clock minute (59,120 samples). Each sample uses only events strictly before the sample time. `p_prior` is a context baseline: a logistic regression on the pregame prior alone, ignoring the score.

| phase | n | LR Brier | HGB Brier | prior Brier | LR log loss | HGB log loss | prior log loss |
|---|---|---|---|---|---|---|---|
| all | 59,120 | **0.1545** | 0.1558 | 0.2113 | **0.4611** | 0.4792 | 0.6095 |
| Q1-Q3 | 44,100 | **0.1760** | 0.1773 | 0.2112 | **0.5206** | 0.5388 | 0.6093 |
| Q4, >5 min left | 8,575 | **0.1046** | 0.1057 | 0.2112 | **0.3281** | 0.3476 | 0.6093 |
| final 5 min + OT | 6,445 | **0.0739** | 0.0753 | 0.2118 | **0.2304** | 0.2468 | 0.6106 |
| tip-off only | 1,225 | 0.2112 | 0.2127 | 0.2112 | 0.6092 | 0.6269 | 0.6093 |

Event-weighted scoring (one row per game second with an event, 404,632 rows) gives the same ranking: LR 0.1519 / 0.4537 and HGB 0.1531 / 0.4722 (Brier / log loss). Expected calibration error on the minute grid: LR 0.0155, HGB 0.0176.

### Calibration, logistic model (minute grid)
| phase | bucket | n | mean pred | observed | gap |
|---|---|---|---|---|---|
| Q1-Q3 | 0.0-0.1 | 2361 | 0.051 | 0.020 | -0.032 |
| Q1-Q3 | 0.1-0.2 | 3039 | 0.152 | 0.138 | -0.015 |
| Q1-Q3 | 0.2-0.3 | 3769 | 0.251 | 0.264 | +0.013 |
| Q1-Q3 | 0.3-0.4 | 4366 | 0.351 | 0.354 | +0.003 |
| Q1-Q3 | 0.4-0.5 | 4605 | 0.451 | 0.435 | -0.016 |
| Q1-Q3 | 0.5-0.6 | 5050 | 0.551 | 0.520 | -0.031 |
| Q1-Q3 | 0.6-0.7 | 5151 | 0.650 | 0.639 | -0.011 |
| Q1-Q3 | 0.7-0.8 | 5451 | 0.750 | 0.715 | -0.035 |
| Q1-Q3 | 0.8-0.9 | 5512 | 0.850 | 0.834 | -0.015 |
| Q1-Q3 | 0.9-1.0 | 4796 | 0.947 | 0.958 | +0.011 |
| Q4 >5min | 0.0-0.1 | 1749 | 0.031 | 0.029 | -0.002 |
| Q4 >5min | 0.1-0.2 | 692 | 0.148 | 0.143 | -0.005 |
| Q4 >5min | 0.2-0.3 | 494 | 0.249 | 0.237 | -0.012 |
| Q4 >5min | 0.3-0.4 | 432 | 0.348 | 0.347 | -0.001 |
| Q4 >5min | 0.4-0.5 | 416 | 0.449 | 0.416 | -0.034 |
| Q4 >5min | 0.5-0.6 | 457 | 0.552 | 0.530 | -0.022 |
| Q4 >5min | 0.6-0.7 | 466 | 0.650 | 0.618 | -0.032 |
| Q4 >5min | 0.7-0.8 | 515 | 0.753 | 0.711 | -0.043 |
| Q4 >5min | 0.8-0.9 | 743 | 0.855 | 0.844 | -0.011 |
| Q4 >5min | 0.9-1.0 | 2611 | 0.971 | 0.979 | +0.009 |
| final 5+OT | 0.0-0.1 | 1924 | 0.017 | 0.017 | -0.000 |
| final 5+OT | 0.1-0.2 | 313 | 0.148 | 0.169 | +0.022 |
| final 5+OT | 0.2-0.3 | 263 | 0.248 | 0.300 | +0.053 |
| final 5+OT | 0.3-0.4 | 201 | 0.347 | 0.333 | -0.013 |
| final 5+OT | 0.4-0.5 | 225 | 0.448 | 0.484 | +0.037 |
| final 5+OT | 0.5-0.6 | 236 | 0.551 | 0.534 | -0.017 |
| final 5+OT | 0.6-0.7 | 229 | 0.649 | 0.598 | -0.051 |
| final 5+OT | 0.7-0.8 | 245 | 0.751 | 0.718 | -0.033 |
| final 5+OT | 0.8-0.9 | 346 | 0.854 | 0.847 | -0.007 |
| final 5+OT | 0.9-1.0 | 2463 | 0.985 | 0.985 | +0.001 |

The gradient-boosted model's table is in `reports/M3_wp/calibration_hgb.csv`. Its largest gaps are in the final 5 minutes around 0.4-0.5, which is a thin bucket (n=157, +0.13).

## Requirement checks
| check | result |
|---|---|
| monotone in margin (81 margins × 9 times × 3 priors × 3 possession states) | 0 violations for both models; LR min d logit/d margin = 0.076 > 0 |
| 0/1 at the end of the game | all 1,225 holdout final states predicted exactly 1 or 0, matching the result; a tie at 0 s is treated as overtime (tested) |
| no look-ahead | `assert_no_lookahead` runs on every state table (`src_ms < decision_ms`), on the priors (`prior_src_date < game_date`) and on the evaluation grid; tests also check that truncating the event stream or changing later results does not change earlier rows |
| holdout untouched | 2024-25 is used only for scoring; hyperparameters are fixed in config, not tuned |

## Findings and caveats
- **The logistic model beats the gradient-boosted model in every phase**, most clearly on log loss (0.461 vs 0.479). The boosted model is overconfident at the extremes. Use LR as the default WP input for `blend.py`. Retuning HGB would need a validation season carved out of the training seasons, not the holdout.
- **The pregame prior is weak.** At tip-off both models are no better than the prior-only baseline (Brier 0.211, against roughly 0.248 for a constant 54.4% home rate). The ratings are team average margins, with no injuries, rest or lineups. This is the main limitation in Q1-Q3, where the prior matters most. Recorded sportsbook spreads (`pre_margin = -home_spread`) should replace it, followed by a refit.
- **Slight home over-confidence in 2024-25.** Most Q1-Q3 and Q4 buckets above 0.5 have a negative gap of 1-4 points. The holdout home-win rate was 54.4%, lower than in the training seasons. The home-court constant comes from the previous season, so it lags.
- **Possession is a heuristic** (rebounds, makes, turnovers, last free throws). It is unknown (0) after jump balls and at period starts, there is no shot clock, and there are no bonus or foul features.
- Overtime is modelled as the seconds left in the current 5-minute period, and multiple overtimes share that feature. The sample is small: about 6% of games go to overtime.
- Event clock times are game clock, not wall clock. Comparing against the Kalshi mid will need a mapping from wall-clock receive time to game state, via the recorder's play-by-play feeds (D6).
- The play-by-play score fields contain glitches: stale scores on period markers, and free throws stamped "0-1". The parser ignores score updates that would lower either side's score. 5 games still mismatched the game log and were dropped.
- Regular season only; no playoff games.

## Gate status
G3 (blend vs Kalshi mid) cannot be evaluated yet. It needs recorded Kalshi mids and sportsbook lines; `pregame.py` and `blend.py` are not built. This report covers only the WP-model and de-vig parts of M3.
