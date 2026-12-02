# Decisions and verified facts

Each entry has a date and the source it was checked against. "Verified" means checked against the live API, the official docs, or the upstream source on that date. Re-check anything older than a few months before relying on it.

---

## D1. Recorder uses a read-only production API key (2026-11-27)

**Finding.** The Kalshi WebSocket rejects unauthenticated handshakes on production and demo (`HTTP 401 {"code":"token_authentication_failure"}`), including connections that only want public channels. Docs: *"Authentication is required to establish the connection… Some channels carry only public market data, but the connection itself still requires authentication."*
Sources: live handshake to `wss://external-api-ws.kalshi.com/trade-api/ws/v2` and `wss://external-api-ws.demo.kalshi.co/trade-api/ws/v2` on 2026-11-27; https://docs.kalshi.com/asyncapi.yaml (`channels.root`).

**Decision (approved by the project owner on 2026-11-27).** The recorder authenticates the WebSocket with a production key created with `scopes: ["read"]` only.
- Placing, amending or cancelling orders requires `write::trade`; a `read`-only key gets `403 insufficient_scope` from the exchange (https://docs.kalshi.com/getting_started/api_keys.md, "Scopes"). The exchange itself enforces read-only access.
- At startup the recorder calls `GET /api_keys` and **refuses to run if the key holds any `write` scope** (`knba.clients.kalshi.assert_read_only_key`).
- Env vars: `KALSHI_PROD_READ_API_KEY_ID`, `KALSHI_PROD_READ_PRIVATE_KEY_PATH`. There is no variable for a production trading key.
- CLAUDE.md still says "no keys needed" for production market data. The tool permissions blocked an automated edit to that guardrail line, so a human has to update it. Suggested text is in `reports/M0_M1.md`.

Rejected alternative: public REST polling of order books. It has no deltas and is limited by per-IP rate limits, so it can't produce the L2 data M4 needs.

## D2. Kalshi client stack (2026-11-27)

| Use | Implementation | Why |
|---|---|---|
| Public REST (prod and demo) | thin `httpx` client in `knba.clients.kalshi` | pykalshi's constructor raises without a key and private key, so it cannot do keyless reads. |
| WebSocket recording | own loop on `websockets` + RSA-PSS signing | Raw frames must be logged verbatim with ns receive time. pykalshi's `Feed` parses frames into models and has no `seq` gap detection. |
| Authenticated demo REST | `pykalshi` 2.0.0 with `demo=True` | Supported upstream (`DEMO_API_BASE = https://external-api.demo.kalshi.co/trade-api/v2`). Not used in M0/M1 apart from wiring. |

Official SDK fallback in PLAN.md is no longer viable. `kalshi-python` is stale (2.1.4, 2025-09) and was replaced by `kalshi_python_sync`/`kalshi_python_async` (3.38.0, 2026-11-26), which are `LicenseRef-Proprietary` and need Python ≥3.13.
Sources: PyPI JSON API; https://github.com/ArshKA/pykalshi (`pykalshi/_base.py`, `pykalshi/feed.py`, commit at 2026-07-29).

## D3. Dependency check (2026-11-27)

| Dependency | Version / install | License | Plan assumption | Verified result |
|---|---|---|---|---|
| pykalshi | 2.0.0, PyPI | MIT | demo support undocumented | `demo=True` and `api_base=` both supported. Feed reconnects with backoff (0.5s→30s) and replays subscriptions, but does not check `seq`. Prices are fixed-point dollar strings. |
| PredictionMarketBench (Oddpool) | git, head `611d669` (2026-01-26) | **MIT declared in `pyproject.toml` and README, but no LICENSE file in the repo** | MIT, keep LICENSE | Plan for M4: record the license declaration and commit in `VENDORED.md` and ask upstream to add a LICENSE file before vendoring. Its `maker_queue.py` is FIFO behind displayed size (`env_ahead`), not pro-rata as its README says. Fees are hardcoded to Oct 2025 (taker 0.07, maker 0.0175). |
| jon-becker/prediction-market-analysis | git | MIT (code); **no data license stated** | ~36 GiB dataset, `Analysis` base class | `data.tar.zst` is 36,020,641,508 bytes, `Last-Modified: 2026-02-05`. Trades schema includes `taker_side`. `src/common/analysis.py` defines `Analysis(ABC)`. Backfill must cover 2026-02 onward. |
| shin | 0.2.2, PyPI | MIT (GitHub; PyPI metadata empty) | Shin for 2-way markets | `shin.calculate_implied_probabilities(odds, full_output=...)`. README confirms Shin equals additive with two outcomes. |
| penaltyblog | 1.13.2, PyPI | MIT | `penaltyblog.implied` | Module exists, but the package pulls plotly, kaleido, cython, statsbombpy and more. **Decision (approved):** drop it; implement the power method in `models/devig.py` (M3) with tests. |
| nba_api | 1.12.0, PyPI | MIT | live CDN usually works | `cdn.nba.com` returned an Akamai 403 to this dev Mac on 2026-11-27. v1.11.6 (2026-10-22, PR #716) changed the browser headers it sends. **Decision (approved):** record a second source too (Kalshi live data, see D6) and measure both from the VM. |
| The Odds API v4 | HTTP | commercial | paid for history | Confirmed costs, see Q5. |

Sources: PyPI JSON for each package; GitHub API (`repos/<owner>/<repo>`, trees, contents) on 2026-11-27; `curl -I https://s3.jbecker.dev/data.tar.zst`.

## D4. Internal units (2026-11-27)

The API uses fixed-point strings: prices are 4-decimal dollars (`"0.4000"`), sizes are 2-decimal **fractional** contracts (`"26315.24"`). Internally:
- price: `int` in 1/10,000 dollar (`PRICE_SCALE = 10_000`), so 40c = `4000`;
- size: `int` in 1/100 contract (`SIZE_SCALE = 100`).
Parsing goes through `knba.money` with `Decimal` and rejects values with more precision than the scale. No floats.
Source: https://docs.kalshi.com/getting_started/fixed_point_migration.md; live `/markets/{ticker}/orderbook` response.

## D5. NBA market discovery rule (2026-11-27)

No hardcoded tickers. Two stages:
1. `GET /series?category=Sports&tags=Basketball`, then a configurable title regex prefilter (`discovery.series_title_include` / `series_title_exclude`). This narrowed 767 series to 285 on 2026-11-27.
2. For each candidate series, `GET /events?series_ticker=…&status=open&with_nested_markets=true`. Keep events whose `product_metadata.competition == "Pro Basketball (M)"`. This field is the authoritative filter and separates the NBA from WNBA ("Pro Basketball (W)") and college.

Result on 2026-11-27: 120 series, ~10,200 open markets (game, spread, total, quarter/half lines, team totals, player props, futures). **Decision (approved):** record all of them; `discovery.scopes_include` can narrow later. One WS connection holds up to 500,000 markets per `orderbook_delta` subscription. Markets are added in chunks because of error 27 ("sent too fast").
Series records don't carry `competition` (`include_product_metadata=true` returns only `scope`), so the event-level check is required.

## D6. Game-state sources (2026-11-27)

- `nba_api.live.nba.endpoints` (`scoreboard.ScoreBoard`, `playbyplay.PlayByPlay`) → `data/raw/nba/`.
- Kalshi public live data (no key): `GET /milestones?category=Sports&competition=Pro Basketball (M)&minimum_start_date=…` (type `basketball_game`, links `related_event_tickers`), then `GET /live_data/batch?milestone_ids=…`. This returns score, period, clock, possession, `status`. Provider reported as `statsperform`. Also `GET /live_data/milestone/{id}/game_stats` (play-by-play) → `data/raw/kalshi_live/`.

## D7. WebSocket resync uses in-band `get_snapshot` (2026-11-27)

PLAN.md says to fetch a REST snapshot on a gap. The WS API offers `update_subscription` with `action: get_snapshot`, which returns `orderbook_snapshot` messages on the same stream. Each snapshot replaces the local book and carries the exchange `clock`. That is strictly better ordered than a REST snapshot fetched on a different connection. On a `seq` gap the recorder writes a `gap` event and a `resync_request` event, then requests snapshots for all subscribed markets. On reconnect, a fresh subscription sends initial snapshots. `update_interval_ms` stays `0` (real-time, unconflated).
Source: https://docs.kalshi.com/asyncapi.yaml, `channels.orderbook_delta`.

## D8. Budget: free, or under $5 total (2026-11-27)

**Owner constraint (2026-11-27):** the whole project must be free, or cost under $5 in total. Every paid tier below is rejected unless that changes.

### Odds sources
| Source | Cost | Coverage | Role |
|---|---|---|---|
| ESPN public scoreboard JSON `site.api.espn.com/apis/site/v2/sports/basketball/nba/scoreboard` | free, no key | one book (DraftKings on 2026-11-27): moneyline, spread, total, open/close; all games in one request | **primary** live poller, every 60s (25s while games are live) |
| The Odds API v4, free "Starter" plan | free, 500 credits/month | many US books | **sparse multi-book check**: `markets=h2h`, `regions=us` (1 credit/call), `odds.daily_credit_budget: 16` |
| The Odds API paid plans | $30–$249/month | | rejected (budget) |
| SharpAPI / SportsGameOdds / GetOdds free tiers | free | vendor-reported limits: pre-match only, 60s delay or small monthly caps | not used; vendor claims unverified |

Caveats:
- ESPN's endpoint is unofficial and undocumented: no SLA, and it can change without notice. The poller stores raw JSON and records failures in the health summary. It sends a plain, honest client User-Agent and does not imitate a browser.
- One book is weaker than a consensus. M3 must report this. Kalshi's own mid stays the fallback fair value (PLAN G3).
- Odds API costs, for the record (https://the-odds-api.com/liveapi/guides/v4/): live = markets × regions credits; historical = 10 × markets × regions, paid plans only; plans on 2026-11-27 were 500 free, 20K $30, 100K $59, 5M $119, 15M $249 per month.
- **Historical odds for M2 have no free equivalent** of the Odds API history. Options to evaluate in M2: ESPN past-game summaries (closing lines), and our own recorded ESPN plus free-tier snapshots going forward.

### Hosting for the 24/7 recorder
| Option | Cost | Notes |
|---|---|---|
| Oracle Cloud Always Free, Ampere A1 | free | Allowance reportedly cut to 2 OCPU / 12 GB total (InfoQ, 2026-07); A1 capacity is often unavailable. Always Free AMD E2.1.Micro (1 GB) is the fallback inside Oracle. |
| Google Cloud free tier e2-micro | free | 1 shared vCPU, 1 GB RAM, 30 GB standard disk, US regions only. Re-check current terms before creating it. |
| Paid VM | ~$4–6/month | over budget after the first month |

The recorder is sized for a 1 GB / 30 GB machine: streaming writes, hourly gzip roll, a disk-free health check, and `discovery.scopes_include` to narrow which series are recorded if disk fills too fast. Measured disk use per day will be reported after the first day of recording.

Other costs: Kalshi API, nba_api, Kalshi live data, the Becker dataset (download it on the dev Mac, not the VM) and GitHub Actions on a private repo within free minutes are all $0.

## D9. M2 data source and method (2026-11-27)

**Kalshi's free API replaces the Becker bulk dataset for NBA history.**
- The Becker archive is 36 GB compressed (snapshot 2026-02-05) and the dev Mac has about 46 GB free, so a full download plus extraction doesn't fit. It is also about 10 months stale.
- Kalshi serves NBA history for free: `/historical/markets?series_ticker=` and `/historical/trades?ticker=` for markets settled before `/historical/cutoff`, and `/markets?status=settled` with `/markets/trades` after it.
- Coverage on 2026-11-27: `KXNBAGAME` from 2025-04-16 (2025 playoffs) to today. That is 3,566 game, 27,839 spread and 24,748 total settled markets, an estimated ~60M trades, ~2 GB as Parquet and ~5–7 h at 5 req/s.
- Earlier NBA seasons are not covered; the Becker data may contain older series. **Open:** whether to stream-extract only Becker's Kalshi NBA rows later.
- Every trade carries `taker_outcome_side` and `taker_book_side`.

**Becker's `Analysis` framework is not used.** It would need the 36 GB checkout. The M2 analyses live in `src/knba/research/m2.py`, use polars plus a game-cluster bootstrap (fixed seed, 2000 draws), and write CSVs, charts and a `meta.json` containing the git SHA and config hash.

**Exact accounting.** Per-trade PnL and fees are integers in micro-dollars, summed in Int128. Fees come from `sim/fees.py` (`fee_expr`, tested equal to the Decimal path). Floats appear only in the final statistics.

**Fees applied to history are today's production schedule.** Those are the series' current `fee_type` from `GET /series/{ticker}`, saved as `series.parquet`. This answers PLAN's core question: does any maker edge survive *current* fees? `GET /series/fee_changes` lists no history for these series, so when NBA maker fees began is unknown and the data cannot tell which trades actually paid maker fees. Three scenarios are reported:
- `direct`: rounded up to $0.0001;
- `fcm`: rounded up to $0.01, an upper bound;
- `nomaker`: zero maker fee, the PLAN `fee_sensitivity` counterfactual.

**Time-to-expiry buckets use the real tip-off time**, the milestone `start_date` (`/milestones?related_event_ticker=`). Buckets are >24h, 24h–1h, pregame <1h, in-game, and final 10 minutes before market close (game markets close when the winner is declared).

**`leadlag.py` is deferred.** It needs historical sportsbook odds, which have no free source (D8). It will run on recorded ESPN plus Odds-API-free snapshots once several weeks exist.

**`sim/fees.py` was pulled forward from M4,** because CLAUDE.md requires every fee to go through it.

**Block trades are excluded** from returns and calibration; they are negotiated off-book.

---

# PLAN.md section 6 answers

### Q1. Matching priority and queue visibility (2026-11-27)
**Price-time priority.** Your own orders' queue position is observable via `GET /portfolio/orders/{order_id}/queue_position` and `GET /portfolio/orders/queue_positions` ("determined using a price-time priority"). Other participants' queue positions are not observable; the public book shows aggregate size per price level only.
Sources: https://docs.kalshi.com/api-reference/orders/get-order-queue-position.md, …/get-queue-positions-for-orders.md.
Impact: M4 `queue.py` FIFO is the right default model.

### Q2. Fee schedule for NBA series (2026-11-27)
- The API exposes `fee_type` and `fee_multiplier` per series (`GET /series/{ticker}`), plus scheduled changes via `GET /series/fee_changes` (none listed for `KXNBAGAME` today).
- On production, `KXNBAGAME`, `KXNBASPREAD` and `KXNBATOTAL` are `quadratic_with_maker_fees`, multiplier 1. Other NBA series checked (quarter/half spreads and totals, team totals, `KXNBASERIESSPREAD`, …) are `quadratic`, which means **no maker fee**.
- **Demo differs:** demo `KXNBAGAME` is `quadratic`. Fees must always be taken from production metadata.
- Formula per the OpenAPI `fee_type` description, which points to https://kalshi.com/docs/kalshi-fee-schedule.pdf. The schedule's "General Trading Fees Table" is taker `ceil(0.07 × C × P × (1−P))`. `quadratic_with_maker_fees` adds a maker fee at **0.25×** the taker coefficient (0.0175).
- Rounding (https://docs.kalshi.com/getting_started/fee_rounding.md): trade fee rounded up to $0.000001; balance aligned to $0.0001 (direct members) or $0.01 (FCM / non-direct); per-order fee accumulator with rebates; net fee ≥ 0.
- **Not yet verified first-hand:** the 0.07 and 0.0175 coefficients. kalshi.com returned HTTP 429 to the PDF download; the coefficients match several third-party summaries (e.g. https://www.oddsshopper.com/articles/prediction-markets/kalshi-fee-schedule-by-market, https://sailgp.com/prediction-markets/kalshi/fees). `config/fees.yaml` marks them `verified: false` until someone reads the PDF.

### Q3. NBA market types, tickers, settlement (2026-11-27)
- Ticker pattern: `{SERIES}-{YYMONDD}{AWAY}{HOME}-{OUTCOME}`, e.g. event `KXNBAGAME-26NOV27MIANYK`, markets `…-MIA`, `…-NYK`. Spread `KXNBASPREAD-26NOV27MIANYK-NYK31` = "New York wins by over 30.5 points" (`strike_type: greater`, `floor_strike: 30.5`). Tickers are parsed for display only; discovery never depends on them.
- Types seen: game winner, spread, total, 1Q/2Q/3Q/4Q/1H/2H spread and total, team totals, player props (points, rebounds, …), series and futures.
- Settlement sources: ESPN and the NBA ("the Governing League"). Game markets `can_close_early: true` ("close and expire after a winner is declared"); `settlement_timer_seconds: 45`. Contract terms: https://assets.kalshi.com/regulatory/product-certifications/BASKETBALLGAMEWIN.pdf.
- Market structure: `price_level_structure: linear_cent`, `price_ranges` step 0.01. Fractional contract sizes.

### Q4. pykalshi demo support and WS channels (2026-11-27)
- pykalshi: demo supported (`demo=True`), see D2.
- WS channels (AsyncAPI v2.0.0): public market data uses `orderbook_delta` (snapshot then deltas, `seq` per subscription, exchange `clock` per market), `ticker`, `trade`, `market_lifecycle_v2`, `multivariate_market_lifecycle`. Private channels: `fill`, `market_positions`, `user_orders`, `order_group_updates`, `communications`.
- Notable rules: one subscription per channel per connection; a determined market gets an empty snapshot and is dropped; the server closes slow readers after 15s (code 1008); handshake 429 if too many connections.

### Q5. Odds API credit cost (2026-11-27)
Live: 3 credits per call for `h2h,spreads,totals`/`us` (markets × regions). Historical: 30 per snapshot (10×). Under the free plan (500/month) that is 166 full calls a month, so the project uses h2h-only free-tier calls (1 credit) as a sparse check and ESPN as the primary feed. See D8.

### Q6. nba_api live endpoints from the VM
**Open.** Blocked (Akamai 403) from the dev Mac on 2026-11-27. The recorder logs per-source success and failure counts in the health summary, so the VM answer will come from the first day of recording. Fallback source: D6.

### Q7. Becker dataset coverage and taker side (2026-11-27)
Taker side: **present** (`taker_side` in `docs/SCHEMAS.md`). Archive dated 2026-02-05, so it ends at or before then. Start date: **open** (not downloaded; see D9: M2 uses Kalshi's own free history, which starts at the 2025 playoffs for `KXNBAGAME`). Kalshi `/historical/cutoff` on 2026-11-27: `trades_created_ts = 2026-09-28`, so the backfill for 2026-02 to 2026-09-28 uses `/historical/trades` and later data uses `/markets/trades`.

## D10. Record only game, spread and total markets (2026-11-27)

The free VM disk (9.7 GB, ~4 GB free) cannot hold every NBA market. With all 23,582 open markets subscribed, the recorder wrote ~340 MB of uncompressed WebSocket frames in its first ~10 minutes (pregame, including the initial snapshots), on the order of 4-6 GB/day after gzip. A per-series byte count of that spool file showed player props (3PT, REB, PTS, AST, PRA and their "PROT" variants), 2nd-half and team-total markets dominating; KXNBASPREAD + KXNBATOTAL + KXNBAGAME were under ~10% of identified bytes.

Decision: `discovery.scopes_include: [Game, Spread, Point Total]`, the same scopes as the M2 backfill (`backfill.scopes`) and the markets the strategy would trade first. This reverses the earlier "record every Pro Basketball (M) series" choice for budget reasons (D8). Props can be re-enabled by emptying the list if disk allows; the next measurement on the narrowed set decides whether a free 30 GB disk resize or off-box archiving is also needed for the 3 weeks M4 requires.

## D11. Own simulator instead of vendoring PredictionMarketBench (2026-11-27)

PLAN M4 says to vendor PredictionMarketBench into `sim/pmb/`. I built `knba.sim` on our curated tables instead, for four reasons:
1. **License:** PMB declares MIT in `pyproject.toml` and its README but has no LICENSE file (D3). Vendoring code without one is what CLAUDE.md's vendoring rule is meant to prevent.
2. **Replacements:** PMB's fee constants (Oct 2025) and its episode format would both have to be replaced. CLAUDE.md requires fees to come only from `sim/fees.py`, and we already have `book_events`/`trades` in our own units.
3. **Our own needs:** the parts we need beyond PMB are ours anyway: trade/cancel pairing for FIFO, explicit NO exposure, seeded latency, and a separate strategy-side book for no look-ahead.
4. **PMB's queue model:** it is FIFO behind displayed size (`env_ahead`), which `sim/queue.py` reproduces. Pro-rata is kept as the comparison mode PLAN asks for.

PMB was used as a design reference only; no code was copied. Design notes are in `docs/sim.md`.

Backtest risk limits come from each strategy config's `risk` block. `config/risk.yaml` stays all zero for demo/live until set deliberately.

## D12. Oddpool historical order books: not used (2026-11-27)

Oddpool's free tier includes historical Kalshi order books ([docs](https://docs.oddpool.com/kalshi/overview.md), [pricing](https://oddpool.com/pricing), [terms](https://oddpool.com/terms), read 2026-11-27). It doesn't fit:
1. **Granularity:** the data is full-depth snapshots at 1-minute or 5-minute intervals only, from 2026-03-19, with no deltas. FIFO queue simulation needs every book change, which only our recorder captures.
2. **Volume:** the free plan allows 1,000 requests a month at up to 200 rows each, with no bulk download (S3 dumps are Enterprise only).
3. **Terms:** they forbid using the service for "trading automation" and limit the data to "personal, internal use".
4. **Availability:** "Oddpool is no longer accepting new subscriptions."
5. **Coverage:** NBA markets aren't confirmed.

M4's L2 backtests therefore wait for our own recordings, about 3 weeks from 2026-11-27.

## D13. De-vig methods and book weights (2026-11-27)

`src/knba/models/devig.py` implements four per-book methods: `multiplicative` (proportional normalisation), `additive` (equal margin subtraction), `power` (solve `sum q_i^k = 1` by bisection, our own implementation per D3) and `shin` (the `shin` 0.2.2 package, MIT, free). Odds are parsed through `Decimal` (American `-110` is exactly `21/11` decimal). The consensus is a weighted arithmetic mean of per-book de-vigged probabilities, renormalised.

- Default method: `power`. It corrects favourite-longshot bias more than proportional normalisation and needs no extra dependency. For two-way markets Shin equals additive (tested), so Shin only differs on 3+ outcome markets.
- Book weights live in `config/settings.yaml` under `models.devig.book_weights` (lower-case Odds API bookmaker keys); unlisted books get `default_weight`, a weight of 0 drops a book. The initial weights (Pinnacle 3, Circa 2, BetOnline 1.5, DraftKings/FanDuel 1, BetMGM/Caesars 0.75) are priors from the common view that Pinnacle/Circa are the sharpest markets. They are not fitted: the free odds feeds (D8) mostly have one book, and fitting weights needs weeks of recorded multi-book snapshots. **Open:** refit once the recorder has them.
- New dependencies: `shin==0.2.2` and `scikit-learn` (BSD-3, free; pulls `scipy`, `joblib`, `threadpoolctl`, `narwhals`). No paid services.

## D14. In-game win-probability model: data, prior, features (2026-11-27)

**Data.** `nba_api` 1.12.0 stats endpoints, free: `LeagueGameLog` (one call per season) and `PlayByPlayV3` (one call per game). Pulled with nba_api's default headers at ≤1 request/s, with backoff retries. The pull is resumable, with one gzipped JSON file per game under `data/external/nba_pbp/` (gitignored; `make pull-pbp`). stats.nba.com answered from the dev Mac on 2026-11-27; only occasional dropped connections were seen, and the retry handled them. Seasons: 2021-22, 2022-23 and 2023-24 for training; 2024-25 held out; the 2020-21 game log only seeds team ratings.

**Pregame prior (no free historical odds, D8).** For each game, `pre_margin` is the home team's rating minus the away team's rating, plus the home-court edge. Each team's rating is `(0.6 × last season's average margin × 10 + sum of this season's margins before the game date) / (10 + games played before the game date)`. The home-court edge is last season's league-average home margin. Only games strictly before the game date are used, and this is asserted (`prior_src_date < game_date`). Later, `pre_margin = -home_spread` from recorded sportsbook lines can replace it through the same input. The model should then be refit, because spreads are much sharper than these ratings.

**Features and checks.** The features are margin, regulation seconds left (overtime counts the current 5-minute period), heuristic possession from the event stream, and `pre_margin`. Two models are fit: a logistic regression on `margin/sqrt(s+1)`, `pre_margin·(s/2880)/sqrt(s+1)`, `poss/sqrt(s+1)`, raw margin and raw `pre_margin`, and a `HistGradientBoostingClassifier` with `monotonic_cst` (+1 on every margin term, possession and `pre_margin`). Monotonicity in margin is enforced as follows:
- Gradient boosting: by construction.
- Logistic regression: the fit is checked so that the smallest d logit/d margin over all states is ≥ 0. A negative raw-margin coefficient is allowed only while the `z_margin` term dominates.

A finished game (0 s, period ≥ 4, non-zero margin) returns exactly 1 or 0; a tie at 0 s becomes overtime. Feed score fields are sometimes stale or garbage, so period markers and any score update that would lower either side's score are ignored. Games whose final PBP score still disagrees with the game log are dropped. Hyperparameters are fixed in `settings.models.wp_ingame`, and the holdout season was not used for tuning.

## D15. Record game-winner markets only (2026-11-27)

`discovery.scopes_include` is narrowed from `[Game, Spread, Point Total]` to `[Game]` (KXNBAGAME only). This supersedes the recording scope in D10.

- **Why:** the M2 findings (`reports/M2_findings.md`) found both leads in game-winner markets: the pregame heavy-favorite pocket and the post-game liquidity effect. Spreads and totals showed no robust post-fee maker edge.
- **Disk:** KXNBAGAME was about 12% of recorded order-book bytes (spreads about 48%, totals about 39%). Recording it alone cuts game-hour volume from about 140 MB/h compressed to about 20 MB/h, or roughly 150 MB a day. That keeps the free 30 GB Standard disk well within budget.
- **Check:** a dry-run discovery against public REST on 2026-11-27 returned 62 open markets, all KXNBAGAME.
- **Cost:** spread and total order books from 2026-11-27 onward are not recorded. Their settled trades stay available from the historical API, if M4 or later work needs them. Reverting is a one-line config change.

## D16. Recorder disk: measured growth and 30 GB resize (2026-12-01)

The D15 estimate of about 150 MB a day was too low. The recorder VM's boot disk grew from 10 GB to 30 GB.

- **Measured** (`du` of `data/raw/kalshi_ws/<date>` on the VM, game-winner only after the 2026-11-28 06:47 UTC restart): 522 MB on 2026-11-29, 349 MB on 2026-11-30, 312 MB part-day on 2026-12-01. Other sources add about 40 MB a day. Most of the 1.7 GB on 2026-11-28 is from before the restart, when every NBA series was recorded. Discovery keeps settled markets subscribed (118 markets on 2026-12-01, against 62 at the restart), which accounts for part of the gap. The `market_lifecycle_v2` channel also delivers messages for non-NBA markets (184k in 13 h). Filtering those is deferred so the recorder isn't touched during the M4 data window.
- **Change:** with 1.1 GB free (89% used) on 2026-12-01, the disk was resized online to 30 GB in Cloud Shell (`gcloud compute disks resize`), then `growpart` and `resize2fs`. The recorder ran throughout, with no restart. Result: 20 GB free, about 50 days at 400 MB a day.
- **Cost:** the VM is in `us-west2-c` with a `pd-balanced` disk. Neither is in GCP's Always Free tier (the e2-micro is free only in us-west1, us-central1 and us-east1; the free disk is 30 GB `pd-standard`). The estimate is about $10–13 a month (VM about $7, disk about $3, external IPv4 possibly about $3.65), paid from the $300 trial credit. Out-of-pocket cost during the trial is $0.
- **Follow-up (before the trial ends, about 2027-02-20):** move the VM to us-west1 on a 30 GB `pd-standard` disk via a snapshot, then delete the snapshot. Otherwise the D8 budget is exceeded.

## D17. Game state from ESPN; tip-off from recorded milestones (2026-12-02)

- **Problem:** cdn.nba.com returns HTTP 403 to the GCP recorder VM for hours at a time (2026-11-30: 4,829 play-by-play and 526 scoreboard denials; final status seen up to 2 h late). Kalshi `/live_data/batch` returns `{"live_datas": null}` for NBA games.
- **Change:** curation writes `espn_games` (ESPN scoreboard state per poll: state, completed, period, clock, scores) and `milestones` (Kalshi scheduled tip-off per event). `Catalog` replays ESPN changes as `SideEvent(kind="game")` and sets `MarketMeta.tip_ns` from the first-recorded milestone. ESPN team codes are mapped to Kalshi's (`GS`→`GSW`, `NY`→`NYK`, `SA`→`SAS`, `NO`→`NOP`, `UTAH`→`UTA`, `WSH`→`WAS`).
- **No look-ahead:** ESPN rows carry their receive time. The tip-off is the schedule, known days ahead.
- **Not changed:** the recorder still polls cdn.nba.com; its data is kept but not used for decisions.

## D18. Post-game winner bid dropped; M4 centers on S2 pregame favorite (2026-12-02)

Details: `reports/M4_strategy_search.md`.
- **Dropped:** post-game bids on the decided winner (M2 lead 2).
  - Historically, the time-based version loses on all 12 training grid points.
  - On recorded books, Kalshi halts trading a median of 98 s after the ESPN final, and the 99c queue (65k to 1.5M contracts, placed during the game) is never cleared by post-final selling (0 of 22 games).
- **Kept:** `pregame_favorite`, with parameters fixed from the trade-through study (92c minimum, one tick improve, 24h to 1h, 100 contracts per game).
  - It qualifies in about 3% of games, so only a handful of games before the planned G4 date.
  - G4 in December is therefore low-power; S2's PnL stays provisional until about 30 qualifying games.
- **Not built:** ideas already documented as failing (table in the report). Kalshi's liquidity incentive program has no NBA game markets (checked 2026-12-02 via the public `/incentive_programs`).

## D19. PLAN.md's original S2 rejected; S2 floor stays at 92c (2026-12-02)

Details: `reports/M4_strategy_search.md` section 6, `reports/M4_s2_sweep/`. Training games only (before 2026-10-01), trade-through fill rule.
- **Rejected:** PLAN.md's S2 as written (rest on the favorite at 50c+): −1.7c per contract (CI −3.8 to +0.3), −2.5% on stake, over 1,443 games. Floors of 70c and 80c are about break-even.
- **Floor stays at 92c:** every fill-price bucket below 90c loses or is flat. Lowering the floor adds games, not edge.
- **Window widened to 48h before tip-off until tip-off** (user approved 2026-12-02): about 20% more qualifying games (61 against 50 in training) at the same +6% on stake. Default in `PregameParams` and `config/strategies/pregame_favorite.yaml`.
- **Fix:** the trade-through simulator now breaks same-timestamp ties on `trade_id`. Before, results could differ between runs by under 1%. Reruns changed no conclusion.

## D20. Shadow broker on the recorder VM runs S2 only; S1 is an offline baseline (2026-12-02)

- **Design:** `broker/shadow.py` follows the recorder's raw and spool files (`data/live.py`), converts records with the curation code, and steps the backtest engine built by the same constructor as backtests (`run/backtest.make_backtest`). It runs in event time, so results don't depend on VM speed. It places no orders and needs no keys.
- **Drift check (PLAN M5):** 2026-12-01 00:00–02:00 UTC, S1 run through the live path and through the curated backtest path from the same seeded books, one engine and seed: identical fills (6 of 6) over 3.8M rows, 0 out-of-order records.
- **S1 stays offline:** on recorded books S1 (`maker_fv`, defaults, ESPN game state driving its kill rules) lost $522 over 57 games (−1.0c per contract, mean 60s markout −3.3c, 4 profitable games; pro-rata −$640, +100 ms −$555). It is kept as the baseline in backtests. Running it all day would not fit an e2-micro's sustained CPU share; S2 costs about 30 s of Mac CPU for the busiest recorded hour.
- **Resources:** about 180 MB steady and 330 MB peak in the busiest hour (Mac measurement). The unit runs at low CPU and IO priority, with `MemoryHigh=350M` and `MemoryMax=500M`.
- **First start:** seeded with the curated 2026-12-01 end-of-day books, starting at 2026-12-02 00:00 UTC.
