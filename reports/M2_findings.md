# M2 findings: is there a post-fee maker edge in Kalshi NBA markets?

Date: 2026-11-27. Git SHA `d93200e` (analysis run), seed 20261127, 2,000 game-cluster bootstrap draws, settings hash `6ae33e590f26682c`. All tables are in `reports/M2/`. Regenerate them with:

```
uv run python -m knba.research.m2
uv run python -m knba.research.m2_windows
```

## Gate G2: narrow pass

- **No broad maker edge.** After current fees, makers lost 0.28 cents per contract overall (95% CI −0.81 to +0.17).
- **No in-game edge** in any series, measured in the first 120 minutes after tip-off.
- **One pocket survives** a multiple-comparisons screen and holds up in every season: **resting bids on heavy favorites (90c or more) in game-winner markets, between 24 hours and 1 hour before tip-off: +6.7c per contract after fees** (CI 4.0 to 8.0, 104 games).
- **The other strong signal is mostly after the final buzzer:** buying the favorite at 90c or more in the 10 minutes before the market closes. It is a post-game liquidity effect, not an in-game edge (section 4).

PLAN says to continue to M3/M4 if a bucket survives. One does, but it is specific. M4 should test that pocket and the post-game effect, not general two-sided market making.

## 1. Data

| | |
|---|---|
| Source | Kalshi public API: `/historical/markets` and `/historical/trades`, plus `/markets?status=settled` and `/markets/trades` for recent markets (D9) |
| Series | KXNBAGAME (game winner), KXNBASPREAD, KXNBATOTAL |
| Markets | 56,153 settled: 3,566 game, 27,839 spread, 24,748 total. 0 failed after a resumed pass. |
| Trades | 80,972,175, block trades excluded |
| Games | 1,788, from 2025-04-16 (2024-25 playoffs, 86 games) to 2026-11-27. 2025-26: 1,365 games; 2026-27: 337 games so far. |
| Tip-off times | Kalshi milestones (`games.parquet`) |
| Fees | Current schedule from `config/fees.yaml` via `sim/fees.py`: taker 0.07, maker 0.0175 for these `quadratic_with_maker_fees` series. Applied to all history, because the question is whether an edge exists now. `fees.yaml` is marked `verified: false`. |

A return is the payout minus the price paid minus the fee, divided by the number of contracts, in cents.
- **Maker side:** the side the resting order bought. For example, a taker buying NO at 4c means a maker bought YES at 96c.
- **Gross returns:** maker and taker gross returns sum to exactly zero, which checks the accounting.
- **Confidence intervals (CIs):** 95%, from resampling whole games, so trades within the same game are not treated as independent.

## 2. Calibration

![calibration](M2/calibration.png)

Prices are well calibrated overall. There is a mild favorite–longshot pattern: contracts priced 5–40c settle YES slightly more often than their price implies. The biggest miscalibration is in the window just before market close (`calibration_by_tte_price.csv`), which section 4 explains.

## 3. Maker vs taker

| | maker | taker |
|---|---|---|
| gross | +0.02c (−0.50, +0.47) | −0.02c |
| after current fees | **−0.28c (−0.81, +0.17)** | **−1.22c (−1.67, −0.70)** |

![returns after fees](M2/returns_by_price_fees.png)

- **By series, after fees:**
  - Game: maker −0.38c (−1.01, +0.18).
  - Spread: maker +0.01c (−0.64, +0.58).
  - Total: maker +0.18c (−0.40, +0.76).
  - Takers lose 1.0–1.9c in every series.
- **By side, after fees:**
  - Makers who bought YES earned +0.87c (0.26, 1.45).
  - Makers who bought NO lost −0.77c (−1.62, −0.04).
  - The mirror image: takers who buy NO lose the most, −2.27c (−2.86, −1.67).
- **Fee sensitivity:**
  - The current maker fee costs makers about 0.30c per contract on average.
  - With zero maker fees, makers overall would be about break-even (+0.02c). So the fee alone isn't what removes a broad edge; there wasn't one gross either.
  - FCM rounding to $0.01 changes the price tables by at most 0.01c.

## 4. Where the "final 10 minutes" signal comes from

The time buckets use the market's `close_time`. **NBA game markets close a median 164 minutes after tip-off**: 5–95% range 145–189 minutes, which is usually after the final buzzer. So the bucket "final 10 minutes before close" is mostly post-game.

For favorites priced 90c or more in that bucket, the win rate is 99.86–100.00% in every one of the last 10 minutes, at average prices of 96.7–98.8c. Live basketball isn't that predictable.

Splitting trades by time since tip-off instead (`maker_window_fee.csv`), maker return after fees in cents:

| window | game winner | spread | total |
|---|---|---|---|
| pregame | −0.86 (−2.92, +0.98) | −0.19 (−2.04, +1.50) | +0.59 (−1.55, +2.73) |
| **in-game, first 120 min** | **−0.66 (−1.56, +0.08)** | **+0.02 (−0.50, +0.53)** | **+0.40 (−0.15, +0.91)** |
| 120 min until 10 min before close (late game plus post-game) | +0.17 (−0.22, +0.54) | +0.06 (−0.29, +0.41) | +0.34 (+0.02, +0.66) |
| last 10 min before close | **+1.08 (+0.54, +1.58)** | **+0.82 (+0.41, +1.24)** | −0.21 (−0.59, +0.19) |

Inside the game itself there is no maker edge in any series. The positive late numbers come from people selling contracts on outcomes that are already decided, at 96–99c.

A maker can capture this by resting bids on the winning side after the result is final. It is a real but different strategy, with different risks:
- the queue at 97–99c is long;
- results can occasionally be corrected;
- the money is tied up until Kalshi settles.

## 5. Which groups survive

The cell table covers series × side × 10c price bucket × time bucket: 267 cells with at least 30 games each.
- **At 95% confidence:** 21 cells have their entire CI above zero. About 7 would by chance alone.
- **Bonferroni screen** (|z| > 3.73, a family-wise 5% error rate across all 267): 6 positive and 5 negative cells survive.

| cell (maker side, price paid, time) | games | return after fees, c | 95% CI | reading |
|---|---|---|---|---|
| Game, NO ≥90c, 24h to 1h before tip-off | 104 | **+6.66** | 3.99 to 8.00 | Heavy favorite the day before the game. **Stable by season:** 2025-26 +6.4c (90 games), 2026-27 +8.6c (12 games). |
| Game, NO ≥90c, last 10 min before close | 865 | +2.66 | 2.40 to 2.90 | Post-game (section 4) |
| Game, YES ≥90c, last 10 min before close | 971 | +2.37 | 2.11 to 2.62 | Post-game |
| Spread, NO ≥90c, last 10 min before close | 703 | +1.18 | 0.77 to 1.53 | Post-game |
| Game, YES 30–40c, more than 24h before | — | +36.5 | 12.8 to 48.9 | Low volume, and a −41.6c neighbor at NO 60–70c. Treated as noise. |
| Spread, YES 80–90c, 24h to 1h | — | +8.9 | 3.5 to 12.7 | 256k contracts only. Weak. |
| Game, YES/NO <10c, last 10 min before close | ~970 | −3.0 / −3.1 | negative | The other side of the post-game effect: buying losers |

## 6. Leads to test in M4

1. **S2 `no_favorite`, restricted to game-winner markets, 24h to 1h before tip-off, resting bids at 90c or more on the heavy favorite.**
   - It's the only pre-outcome pocket that survives.
   - Historical volume is large (about 300k contracts per game in this cell).
   - What history can't show is our own queue position. M4's FIFO simulation on recorded books answers that.
2. **Post-game liquidity:** resting bids at 96–99c on the decided winner between the final buzzer and market close.
   - It needs the final-buzzer time from the recorder's play-by-play or Kalshi live data, so the strategy never bids before the result is official.
   - It's a separate, small, low-risk strategy idea, not part of S1/S2. It would need its own decision before any work.
3. **No general two-sided in-game market making.** S1 has no historical support after fees in any series. It stays in M4 as a baseline.

**Effect on what we record (D10):** both leads are in **game-winner markets**. Spreads and totals show nothing robust after fees. Narrowing the recorder to KXNBAGAME would cut disk use by about 88% (per-series byte counts, D10) without losing either lead.

## 7. Caveats

- **Selection:** these are the returns of makers whose orders actually filled, so they include those makers' own skill at when and where to quote. A new maker sits behind them in the queue and may get worse fills (adverse selection). Only the M4 FIFO simulation on recorded books can estimate that.
- **Fees are applied after the fact.** History is re-priced at today's fees, so these returns are not what traders actually earned. `fees.yaml` (0.07/0.0175) is unverified against an official statement (`verified: false`, D3).
- **Time buckets** rely on Kalshi milestone tip-off times and market `close_time`. The true end of each game isn't in this data, which is why section 4 uses a conservative 120-minute in-game window.
- **Multiple comparisons:** only the Bonferroni survivors in section 5 should be treated as findings. The 95% CIs on single cells are not.
- **The lead-lag analysis is deferred.** It needs historical sportsbook odds, and no free source exists (D8). It will use the odds the recorder collects from 2026-11-27.
- **Most of the data is from 2025-26** (1,365 of 1,788 games). 2024-25 has only playoff games.
