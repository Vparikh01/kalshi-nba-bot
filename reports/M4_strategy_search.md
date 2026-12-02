# Strategy search: what is left to test, what we built, and what the data says

Date: 2026-12-02. Code: `strategy/pregame_favorite.py`, `strategy/postgame_winner.py`, `research/postgame_hist.py`, `research/recorded_eval.py`. Tests: `tests/test_event_strategies.py`, plus an end-to-end engine test in `tests/test_sim.py`. Recorded data: KXNBAGAME order books 2026-11-29 to 2026-12-01 (59 games appear, 26 with a recorded pregame window, 22 with a recorded post-game window). This is a precursor to M4, not Gate G4.

## Result

- **Two candidates were left after ruling out ideas others have already shown to fail. Both are built and tested.**
- **The post-game winner bid is ruled out**, by two independent tests.
- **The pregame favorite strategy (the real S2) works mechanically**, but none of the 26 recorded games had a favorite priced high enough to trade (92c or more). It needs months of recording before the order-book replay can judge it.

## 1. What was already known to fail

| idea | evidence | status |
|---|---|---|
| Two-sided market making, in-game or general | M2: makers −0.28c after fees, no in-game edge; [kalshi_alpha_search](https://github.com/geniuswang05/kalshi_alpha_search): realized spread 0.02–0.14c, below the maker fee, over 27 sports series | not built (S1 stays as a baseline) |
| A model that beats the NBA closing price | kalshi_alpha_search: market log loss 0.569 against the model's 0.610 over 7 seasons | not built |
| Arbitrage between a game's two team contracts | kalshi_alpha_search: 62 of 82k snapshots profitable after both fees | not built |
| End-game longshot bias | kalshi_alpha_search: disappears at fixed-clock snapshots | not built |
| Lead-lag between venues or against sportsbook odds | kalshi_alpha_search (Kalshi leads Polymarket); our ESPN odds poll is far too slow | not built |
| One-cent-inside quoting on game-winner markets | [sports-market-maker](https://github.com/akilatrades/sports-market-maker): "flat to negative across sports" | not built |
| Kalshi liquidity incentive program (the one positive in kalshi_alpha_search) | public `/incentive_programs`, 2026-12-02: 8,033 active programs, none on KXNBAGAME or any NBA game market | not applicable |

The two leads left are M2's: the pregame favorite pocket and post-game liquidity.

## 2. Post-game winner bid: ruled out

**Historical test (time rule, `reports/M4_postgame_hist/`).** History has no buzzer time, so this quotes from tip-off + 135/150/165 minutes until the market closes, on whichever side is bid at 95c or 97c or more. It uses the cautious trade-through fill rule (a fill only when a trade prints below our bid).
- On training data (1,442 games), all 12 grid points lose money: −$186 to −$1,495.
- The best point, start 165 min / 97c / join, makes −1.7c per contract (95% CI −7.7 to +2.0).
- Two games that looked decided turned around, each costing about $196. That wipes out many 1–2c wins.

**Recorded-book test (ESPN final, the live design).**
- Kalshi stops trading ("deactivated") a median of **98 s** after ESPN shows the game final.
- Every post-final trade was at 99c on the winner: 525k contracts over 20 of 22 games.
- But when the game ended, **65k to 1.5M contracts were already queued at 99c on the winner's side**, placed during the game.
- In **0 of 22 games** did post-final selling get past that queue, so the replay correctly produces no fills. Only the pro-rata stress variant, which shares every trade across all bids at a price, fills anything: +$0.56 in total. Kalshi matches in price-time (FIFO) order, so that number isn't reachable.
- The profit M2 measured goes to bids that were resting at 99c while the game was still undecided, which is the late-game bet the historical test shows loses.

**Decision:** the strategy stays in the repo, tested and documented, but is dropped from M4.

## 3. Pregame favorite (S2): built, waiting for qualifying games

Design: [pregame_favorite.py](../src/knba/strategy/pregame_favorite.py).
- **Window:** from 24h to 1h before tip-off.
- **When it bids:** only where the favorite's best bid is 92c or more, on YES in the favorite's market or NO in the underdog's.
- **Price:** one tick above the best bid, inside the spread, never against its own order.
- **Size:** 100 contracts per market and **100 contracts per game**, which works as a loss limit.
- **Exit:** none; positions are held to settlement.
- **Parameters:** fixed from the historical trade-through study (+5.2c, CI +1.5 to +7.0, on training seasons), not tuned on recorded books.

On the recorded books, 26 games have a pregame window, 21 of them at least 90% covered.
- **The highest favorite bid in any of them was 86c**, so the strategy correctly never quoted.
- Historically, about 3% of games reach 92c (48 of 1,445). With roughly 50 games a week, that is about **1–2 qualifying games a week**.
- By the planned G4 run (around Dec 25) there would be about 5. Thirty would take until about March.

The end-to-end engine test confirms the strategy improves the bid, gets filled ahead of the queue, and settles.

## 4. Infrastructure changes made along the way

- **The NBA live feed (cdn.nba.com) blocks the recorder VM for hours at a time.** HTTP 403: 4,829 play-by-play and 526 scoreboard denials on 2026-11-30, and final status was seen up to 2 hours late.
- **Kalshi's `/live_data` returns `null` for these games.**
- **Game state now comes from the ESPN scoreboard,** which the recorder already polls about every 90 s and which is never blocked. It's processed into a new `espn_games` table and replayed as `SideEvent(kind="game")`. This also gives the existing S1 kill rules (scoring runs, final minutes) game state for the first time.
- **Tip-off times come from the recorded Kalshi milestones,** processed into a new `milestones` table and exposed as `MarketMeta.tip_ns`. It's the scheduled time, known days in advance.
- **The "negative level" anomaly** (10k on 2026-11-29) only appears on days processed without the previous day's books. Days seeded from the prior day have none.

## 5. What this means for M4

1. **M4 now centers on S2 alone.** G4 can be run in December only on a handful of qualifying games. Either accept a low-power G4 (on the order of 5 games) or extend the recording window before G4. **Recommendation:** keep recording, run G4 on schedule as a plumbing and sanity check, and treat its PnL as provisional until about 30 qualifying games exist.
2. **M5 shadow mode is the same bet:** it also needs qualifying games, so starting it early on the VM gains the most time.
3. **No other NBA game-market idea is left that isn't already documented as failing.**

## 6. Follow-up: PLAN.md's original S2 and tweaked S2 settings (2026-12-02)

Code: [s2_sweep.py](../src/knba/research/s2_sweep.py). Outputs: `reports/M4_s2_sweep/` (`grid.csv`, `buckets.csv`, `periods.csv`). Same trade-through fill rule and fees as section 3. **Only training games** (1,445, before 2026-10-01) are used. The 2026-27 season was already scored once, and this sweep takes 48 more looks, so the test season is not used again.

Differences from the strategy:
- The sweep quotes YES on the favorite's market and NO on the underdog's, each capped at 100 contracts, so up to 200 per game. The strategy caps the game at 100.
- Read the dollar columns as relative, not as the strategy's dollars.

**The original S2 (any favorite at 50c or more) loses.** Window 24h to 1h, return per dollar staked:

| floor | games filled | return, c/contract | 95% CI | net $ | return on stake | games lost |
|---|---|---|---|---|---|---|
| 50c (PLAN.md S2) | 1,443 | −1.7 | −3.8 to +0.3 | −4,839 | −2.5% | 529 |
| 70c | 743 | −0.6 | −3.8 to +2.2 | −837 | −0.8% | 160 |
| 80c | 379 | −0.1 | −3.9 to +3.5 | −36 | −0.1% | 58 |
| 85c | 230 | +1.6 | −2.5 to +5.3 | +624 | +1.8% | 24 |
| 90c | 93 | +3.8 | −1.0 to +7.2 | +535 | +4.1% | 5 |
| **92c (current)** | **50** | **+5.6** | **+3.2 to +6.9** | **+407** | **+6.0%** | **1** |

**The edge is only in the 90–94c fills.** Every fill bucket below 90c loses; the floor-85 row is positive only because it contains the 90c+ fills:

| fill price | games | return on stake | 95% CI, c/contract | games lost |
|---|---|---|---|---|
| 50–80c | 419–525 per band | −1.6% to −4.5% | all include or sit below 0 | 110–255 per band |
| 80–85c | 178 | −3.3% | −9.4 to +3.4 | 38 |
| 85–90c | 161 | −0.3% | −5.9 to +5.3 | 20 |
| 90–92c | 50 | +6.0% | −0.3 to +9.4 | 3 |
| 92–94c | 30 | +8.1% | +7.3 to +7.6 | 0 |
| 94c+ | 21 | +2.3% | −4.7 to +5.5 | 1 |

So lowering the floor to get more qualifying games adds games without adding edge.

**Window.** At the 92c floor every window earns about +6% on stake:

| window before tip | games filled | net $ | return on stake | games lost |
|---|---|---|---|---|
| 24h–1h (current) | 50 | +407 | +6.0% | 1 |
| 24h–6h | 48 | +366 | +5.9% | 1 |
| 6h–1h | 39 | +264 | +6.2% | 0 |
| 1h–0h (last hour) | 24 | +146 | +6.0% | 0 |
| 48h–1h | 60 | +542 | +6.1% | 2 |
| **48h–0h** | **61** | **+544** | **+6.1%** | **2** |

The only setting that helps the binding constraint (too few qualifying games) without diluting the return is the wider window: 48h to tip-off gives about 20% more filled games (61 against 50) at the same return. The extra loss is the $67 game already in the 24h window plus one small one.

**Stability.** Every 92c fill in training is from 2025-26 (the 2025 playoffs, 86 games, had no favorite at 92c+). The S2 evidence is therefore one regular season plus the 11 test games in section 3.

**Simulator fix found here.** Trades that share a timestamp were sorted in arbitrary order, so the 100-contract cap and the "latest bid" estimate could differ between runs (85c floor: $616 on one run, $624 on the next). Ties now break on `trade_id`, with a test that shuffles same-time trades. Rerunning section 3's study moved its numbers by at most 0.1c per contract; the chosen points and conclusions are unchanged. The post-game study (section 2) moved by under 0.01c; its conclusion is unchanged.

## 7. S1 (`maker_fv`) on recorded books, with game state (2026-12-02)

`research/recorded_eval.py`, default parameters, all 59 recorded games (`reports/M4_recorded/maker_fv/`). For the first time, ESPN game state drives S1's kill rules (scoring runs, final minutes).

| queue / latency | net $ |
|---|---|
| FIFO | −522 |
| pro-rata | −640 |
| +100 ms | −555 |

- 57 games filled, 52k contracts, −1.0c per contract after $180 of fees.
- Only 4 games were profitable. Mean 60s markout is −3.3c: the quotes are picked off.
- **Decision (D20):** S1 is kept only as the baseline in backtests and is not run in shadow.
