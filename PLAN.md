# Kalshi NBA Market-Making Bot: Implementation Plan

Audience: Claude Code. Read `CLAUDE.md` first; its guardrails override anything here.

## 0. Goal and scope

Build a system that (1) records Kalshi NBA markets, sportsbook odds and live game state, (2) estimates a fair probability for each NBA contract, (3) backtests a fee-aware **maker** strategy (resting limit orders around fair value) with realistic fills, then (4) paper trades the same strategy code on live data.

Order of work: **backtest first, then paper money.** Live trading is out of scope for Claude Code (see M6).

Strategy hypothesis being tested (from published research on Kalshi):
- Kalshi prices are informative but show a favorite-longshot bias. Takers lose more than makers, and makers buying at 50c or above earned small positive returns (Burgi, Deng, Whelan 2025/2026).
- Takers overpay for YES outcomes, most strongly in sports (Becker, 72.1M trades).
- Calibration varies with time to expiry and distorts in the final minutes (Moshrefi 2026, arXiv 2607.14430).
- Maker quoting in NBA in-game markets pays only when queue clearing is frequent relative to adverse-selection risk (Jain 2026, Harvard thesis).
- Those results mostly predate maker fees. **The core question is whether any maker edge survives current maker fees.**

## 1. What we reuse instead of building

| Need | Reuse | License | How we use it | Watch out for |
|---|---|---|---|---|
| Kalshi REST + WebSocket client | `pykalshi` 2.x (PyPI) | MIT | Dependency. Use its async `Feed`, `OrderbookManager`, order methods and retry/backoff. | Demo support is not documented; confirm the base URL is configurable, otherwise subclass or patch. Fallback: official `kalshi-python` SDK, or vendor `src/clients/kalshi_client.py` from `ryanfrigo/kalshi-ai-trading-bot` (MIT, RSA signing + retries). |
| Bulk historical Kalshi trades | `jon-becker/prediction-market-analysis` | MIT (code) | `make setup` downloads the ~36 GiB Parquet dataset (markets + trades). Write Phase 1 analyses as subclasses of its `Analysis` base class. | Confirm dataset coverage dates, whether taker side is included, and the dataset license. Do not commit data. |
| Recent historical trades and candles | Kalshi `/historical/trades`, `/historical/markets/{ticker}/candlesticks` | n/a | Thin backfill script to extend the Becker data to today. | Live vs historical cutoff (`/historical/cutoff`). |
| Backtest simulator | `Oddpool/PredictionMarketBench` | MIT | Vendor into `src/knba/sim/pmb/` (keep LICENSE). It already has event-driven replay, maker-taker mode, queue position from displayed size, Kalshi fee formulas, and PnL, drawdown, Sharpe and maker/taker fill metrics. We add an episode builder, FIFO queue option, latency model and current fees. | Its queue model is pro-rata; Kalshi priority must be verified (expected price-time FIFO). Fee constants are from Oct 2025, so they must be configurable. |
| De-vig sportsbook odds | `shin` (PyPI) and `penaltyblog.implied` | MIT | Dependency. Shin and power methods for two-way markets. | With two outcomes, Shin equals the additive method; prefer power, and report both. |
| Sportsbook odds (live + historical) | The Odds API v4 | paid for history | Live polling for the recorder. Historical NBA featured-market snapshots (h2h, spreads, totals) at 5-min intervals since Sept 2022 for backtests. | Credit budget. Historical calls are paid-only. |
| NBA game state | `nba_api` (`nba_api.live.nba.endpoints` scoreboard + playbyplay; `stats` endpoints for past seasons) | MIT | Live play-by-play for the recorder; past-season play-by-play to train the in-game win-probability model. | `stats.nba.com` often blocks cloud IPs. The live CDN endpoints usually work. Verify from the server early (M1). |
| Production live engine (later, optional) | NautilusTrader Kalshi adapter | LGPL-3.0 | Not used in M0-M5. Evaluate in M6 only. It supports demo/prod, L2 book deltas, post-only limit orders and quadratic maker-fee metadata. | No historical books; backtest/sandbox cannot open NO exposure; risk engine must be bypassed for order writes; no auto WebSocket reconnect. |
| Reference only (read, do not depend) | `ryanfrigo/kalshi-ai-trading-bot` (paper trader, risk guardrails), `evan-kolberg/prediction-market-backtesting` (Nautilus-based, Polymarket-first) | MIT / mixed | Borrow patterns, not code paths. | |

Key constraint driving the design: **Kalshi does not serve historical order books.** Trade-level history exists, but realistic maker backtests need L2 data that we record ourselves. The recorder is therefore the critical path and starts on day 1.

## 2. Architecture

```
            +-------------------+     +------------------+     +-----------------+
 Kalshi WS->| kalshi recorder   |     | odds poller      |     | nba pbp poller  |
            +---------+---------+     +--------+---------+     +--------+--------+
                      |  raw JSONL (immutable, receive-timestamped)     |
                      v                        v                        v
                 data/raw/kalshi/        data/raw/odds/           data/raw/nba/
                      \________________________|_______________________/
                                               v
                             curate -> data/curated/*.parquet (DuckDB views)
                                               |
               +-------------------------------+------------------------------+
               v                               v                              v
      research analyses               fair-value models               episode builder
      (Becker framework)             (devig, pregame, WP)           -> data/episodes/ (PMB format)
                                               |                              |
                                               v                              v
                                     Strategy (one codebase)  <---->  Broker interface
                                                                 |        |        |        |
                                                              SimBroker ShadowBroker DemoBroker LiveBroker(disabled)
```

One strategy implementation runs against every broker. The only thing that changes between backtest, shadow and demo is the broker and the event source.

## 3. Repo layout

```
kalshi-nba/
  CLAUDE.md  PLAN.md  README.md  pyproject.toml  .env.example  Makefile
  config/
    settings.yaml          # env, paths, polling intervals, market filters
    fees.yaml              # taker/maker multipliers, rounding; per-series overrides
    risk.yaml              # position, exposure, loss limits
  src/knba/
    config.py              # pydantic settings; reads env + yaml
    clients/
      kalshi.py            # thin wrapper over pykalshi; env switch demo/prod; read-only by default
      odds.py              # The Odds API client + credit accounting
      nba.py               # nba_api live scoreboard/pbp wrapper
    recorder/
      kalshi_ws.py         # subscribe orderbook_delta, trade, ticker, lifecycle for NBA markets
      discovery.py         # find NBA series/events/markets via REST; refresh every N min
      odds_poller.py
      pbp_poller.py
      writer.py            # rotating JSONL, fsync, hourly roll; never mutates old files
      health.py            # heartbeat, gap detection, disk, alerts
    data/
      schemas.py           # pydantic/polars schemas for curated tables
      curate.py            # raw -> curated parquet; book reconstruction; dedupe
      catalog.py           # DuckDB views over curated parquet
      episodes.py          # curated -> PredictionMarketBench episode dirs
      backfill.py          # Kalshi historical trades/candles; Odds API history
    research/              # Becker-framework Analysis subclasses + notebooks
      calibration.py  maker_taker.py  leadlag.py  fee_sensitivity.py
    models/
      devig.py             # shin/power wrappers, consensus across books
      pregame.py           # consensus prob + calibration correction (price, TTE)
      wp_ingame.py         # in-game win probability model
      blend.py             # combine market, sportsbook and WP model into fair value
      evaluate.py          # Brier, log loss, calibration curves vs Kalshi mid
    sim/
      pmb/                 # vendored PredictionMarketBench (keep LICENSE + attribution)
      fees.py              # current Kalshi fee formulas, loaded from fees.yaml
      queue.py             # FIFO price-time queue model (+ pro-rata for comparison)
      latency.py           # order/cancel/feed latency model
      markouts.py
    strategy/
      base.py              # Strategy protocol: on_book, on_trade, on_odds, on_game, on_timer -> intents
      taker_baseline.py    # S0: cross spread when |fair - price| > fees + buffer
      maker_fv.py          # S1: quote around fair value with inventory skew + kill rules
      no_favorite.py       # S2: rest NO/favorite-side orders only
      risk.py              # pre-trade checks shared by all brokers
    broker/
      base.py  sim.py  shadow.py  demo.py  live.py   # live.py raises unless gates pass (CLAUDE.md)
    run/
      record.py  backtest.py  shadow.py  demo.py  report.py
  tests/
  notebooks/
  data/  (gitignored: raw/, curated/, episodes/, external/)
  deploy/
    systemd/ or docker-compose.yml for the recorder
```

Tooling: Python 3.12, `uv`, `ruff`, `pytest`, `pydantic`, `polars`, `duckdb`, `pyarrow`, `scikit-learn`, `lightgbm`, optional `pymc`.

## 4. Milestones

Each milestone lists tasks, deliverables and an acceptance check. Do not start a milestone's strategy work until the previous gate passes; data and infra tasks may overlap.

### M0. Scaffold (day 1)
- Create the repo layout, `pyproject.toml`, Makefile targets (`setup`, `record`, `curate`, `backtest`, `shadow`, `test`, `lint`).
- `config.py` with pydantic settings. `.env.example` lists `KALSHI_ENV`, `KALSHI_DEMO_API_KEY_ID`, `KALSHI_DEMO_PRIVATE_KEY_PATH`, `KALSHI_PROD_API_KEY_ID`, `KALSHI_PROD_PRIVATE_KEY_PATH`, `ODDS_API_KEY`, `ENABLE_LIVE` (default 0).
- `clients/kalshi.py`: read-only market data works in prod without keys; authenticated calls default to demo.
- CI: ruff + pytest on push.
- **Accept:** `make test` passes; a script lists open NBA markets from prod (public data) and from demo.

### M1. Recorder (days 1-4, then runs continuously)
Critical path. Deploy to a small always-on cloud VM as soon as it works.
- `discovery.py`: find NBA series/events/markets via REST (filter by category/tags/title; do not hardcode tickers). Refresh every 10 min; add new markets to the WS subscription.
- `kalshi_ws.py`: subscribe to order book deltas, trades, ticker and lifecycle channels for all NBA markets. Log every message raw with local receive timestamp (ns) and connection id. On sequence gap or reconnect, fetch a REST book snapshot and log it as a resync marker.
- `odds_poller.py`: The Odds API `basketball_nba`, markets `h2h,spreads,totals`, US region. Poll every 60s pregame and every 20-30s for in-progress games only. Track credits used per call in a ledger; stop at a configured daily budget.
- `pbp_poller.py`: nba_api live scoreboard every 30s; for in-progress games, play-by-play every 5-10s. Store raw JSON.
- `writer.py`: append-only JSONL, rolled hourly, compressed on roll. Raw files are never edited.
- `health.py`: heartbeat file, gap counters, disk usage, and a daily summary (messages per channel, gaps, odds credits). Optional alert to a webhook.
- `curate.py`: raw to curated Parquet. Reconstruct L2 books from snapshots + deltas; validate that reconstructed best bid/ask matches ticker messages.
- **Accept:** 48h of unattended recording; reconstructed book matches ticker top-of-book in more than 99.5% of checks; recorder survives a forced disconnect and resyncs; daily summary produced.

### M2. Historical bootstrap and research replication (weeks 1-3)
Runs while the recorder accumulates L2 data.
- Run `make setup` in a sibling checkout of `prediction-market-analysis`; point `catalog.py` at its Parquet files. Extend to today with `backfill.py` (Kalshi historical endpoints).
- Odds history: backfill NBA featured-market snapshots for the same date range with The Odds API historical endpoint (budget the credits first and log the estimate).
- Implement analyses (NBA markets only; also split game winner vs spread vs total):
  - `calibration.py`: realized win rate vs price bucket; repeat by time-to-expiry bucket (>24h, 24h-1h, pregame <1h, in-game, final 10 min).
  - `maker_taker.py`: returns by role, by side (YES/NO), by price bucket, pre-fee and post-fee.
  - `fee_sensitivity.py`: recompute maker returns under current maker fees and under zero maker fees.
  - `leadlag.py`: cross-correlation of Kalshi mid changes vs de-vigged sportsbook consensus changes; report median lag in seconds.
- Write `reports/M2_findings.md` with charts and sample sizes.
- **Gate G2:** Is there a post-fee maker edge in NBA in any price/side/time bucket with enough samples (state the confidence interval)? If no bucket survives current fees, record the finding, keep the recorder running, and continue to M3 only for research value.

### M3. Fair value models (weeks 2-5)
- `devig.py`: per-book de-vig (power and Shin), then a consensus weighted toward sharper books; config-driven book weights.
- `pregame.py`: consensus probability, then a calibration correction learned in M2 (isotonic or Platt on price and TTE features).
- `wp_ingame.py`: win probability from score margin, seconds remaining, possession, pregame spread/total, bonus/fouls if available. Start with logistic regression on engineered features and a LightGBM model; train on 3+ past seasons of play-by-play; evaluate on a held-out season. Must be monotone in margin and approach 0/1 at the end.
- `blend.py`: fair value = weighted combination of live sportsbook consensus (when fresh), WP model and Kalshi mid, with weights fit on validation data. Every input carries a staleness timestamp; stale inputs get zero weight.
- `evaluate.py`: Brier, log loss and calibration plots vs the Kalshi mid at identical timestamps, split by game phase.
- **No look-ahead:** all features at decision time t use data with receive timestamp < t. Add a test that fails if any feature row has a source timestamp >= its decision timestamp.
- **Gate G3:** Report whether the blend beats the Kalshi mid on held-out data. A maker strategy does not require beating the mid, but quotes must be centered on something at least as good as the mid; if the blend is worse, use the mid (micro-price) as fair value and rely on the M2 bias edge only.

### M4. Simulator and backtests (weeks 3-7; L2 backtests need at least 3 weeks of recorded data)
- Vendor PredictionMarketBench into `sim/pmb/`. Read its source and document its episode schemas in `docs/sim.md` before changing anything.
- `episodes.py`: convert curated data into PMB episodes (one episode per NBA game event; include all markets for that game, odds and game-state side channels).
- Extensions (each with unit tests):
  - `fees.py`: taker and maker formulas from `fees.yaml`, including rounding, per-series overrides and fee accumulation per order. Golden tests against hand-computed examples.
  - `queue.py`: FIFO price-time queue: our order joins behind displayed size at that price; queue ahead shrinks only on trades at that price and on cancels (estimate cancels from size decreases not explained by trades, assigned pro rata to the queue). Keep PMB's pro-rata model as an option and report both.
  - `latency.py`: configurable order-entry, cancel and feed latency (start 150-300 ms and test sensitivity).
  - Settlement and NO exposure handled explicitly (buying NO at p is a position paying 1 if NO).
  - `markouts.py`: mid-price change at +10s, +60s, +300s after each fill, signed from our side.
- Strategies:
  - S0 `taker_baseline`: take when |fair - executable price| > taker fee + buffer. Expected to lose; serves as a sanity check.
  - S1 `maker_fv`: post-only bid/ask around fair value; half-spread from a parameter grid; inventory skew (reservation price shifted against inventory); size limits per market and per game.
  - S2 `no_favorite`: rest only on the side the M2 analysis favored (expected NO/favorite at 50c+).
  - Kill rules shared by S1/S2: cancel all quotes when sportsbook consensus moves more than X since the last quote, during the first N seconds after a scoring run or timeout, inside the final M minutes of a game, when book or odds data is stale, and on any feed gap.
- `run/backtest.py`: walk-forward evaluation. Reserve the most recent 2 weeks of recorded games as an untouched holdout; tune only on earlier data. Parameter grids small and logged.
- `run/report.py`: per strategy and per game: net PnL, fees, fill count and rate, maker share, markouts, inventory path, max drawdown, PnL by game phase and price bucket. Also a "fees zero" counterfactual line.
- **Gate G4 (all must hold on holdout):** net PnL > 0 after fees; mean 60s markout >= 0; results hold under FIFO queue and +100 ms latency; no single game contributes more than 25% of PnL. If G4 fails, stop strategy work and write up results.

### M5. Paper trading (weeks 7-11)
Two separate tracks:
- **Shadow (realism track):** `broker/shadow.py` runs S1/S2 on live recorder events, places no orders, and simulates fills with the same `sim` fill and queue model in real time. Run for at least 4 weeks or 150 games.
  - Daily drift check: re-run the backtest engine on the same day's recorded data and compare to shadow results; differences indicate sim/live inconsistencies to fix.
- **Demo (plumbing track):** `broker/demo.py` sends real orders to Kalshi's demo environment to test order lifecycle (post-only rejects, amend, cancel-all, partial fills), reconnect handling, rate-limit backoff and position reconciliation. Demo fills are not evidence of profitability.
- Ops: cancel-all on startup and shutdown; a heartbeat watchdog that cancels all if the strategy loop stalls; reconciliation of local vs exchange positions every 60s.
- **Gate G5:** shadow net PnL > 0 with mean 60s markout >= 0 over the full period; backtest-vs-shadow PnL drift within a stated tolerance; zero unreconciled position incidents in demo over 2 weeks.

### M6. Live (out of scope for Claude Code)
Requires a human decision, a Kalshi production account held by an eligible (18+) account holder, and explicit sign-off. Claude Code does not implement or enable `broker/live.py` beyond the disabled stub, and never sets `ENABLE_LIVE`. When the time comes, evaluate porting execution to the NautilusTrader Kalshi adapter vs keeping the custom broker.

## 5. Metrics that decide everything
- Post-fee net PnL per contract and per game.
- Markouts at 10s/60s/300s (adverse selection). Negative 60s markouts mean we are being picked off.
- Fill rate and maker share.
- Calibration of the fair-value model vs the Kalshi mid (Brier, log loss).
- Backtest-to-shadow drift.

## 6. Open questions to verify early (log answers in `docs/decisions.md`)
1. Kalshi matching priority (price-time FIFO?) and whether queue position is observable.
2. Current fee schedule for NBA series, including maker fees and rounding (`fees.yaml` must cite the source and date).
3. NBA market types and ticker structure (game winner, spread, total, player props) and settlement rules.
4. pykalshi demo support and WebSocket channel names in the current API version.
5. Odds API credit cost for the planned polling rate and the historical backfill.
6. Whether `nba_api` live endpoints work from the recorder VM.
7. Becker dataset coverage window and whether taker side is present.

## 7. Timeline summary

| Week | Work | Gate |
|---|---|---|
| 0 | M0 scaffold, M1 recorder deployed | 48h clean recording |
| 1-3 | M2 research on historical data | G2: post-fee maker edge? |
| 2-5 | M3 fair value | G3: blend vs mid |
| 3-7 | M4 simulator + backtests on recorded L2 | G4: holdout PnL and markouts |
| 7-11 | M5 shadow + demo | G5: shadow PnL, drift, ops |
| later | M6 live (human decision) | n/a |
