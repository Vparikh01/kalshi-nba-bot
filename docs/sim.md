# Simulator (M4)

How `knba.sim` replays recorded Kalshi order books and simulates our orders. Decision record: `docs/decisions.md` D11.

## Data flow

```
curated/kalshi/book_events + trades  (data/curate.py)
        -> data/episodes.py  Catalog.rows(game)      one episode = every market of one NBA game
        -> sim/engine.py     Backtest.run(rows)       event loop, latency, risk checks
              SimExchange (broker/sim.py)            replayed books + our virtual orders, fills, fees
              strategy (strategy/*.py)               events -> intents, same code for every broker
        -> sim/metrics.py    per-fill PnL, markouts, per-game summary
        -> run/backtest.py   walk-forward on training games, or --holdout
```

## Inputs

`book_events` rows, in receive-time order:

| kind | meaning |
|---|---|
| `snapshot` | Replaces the market's book; the `level` rows with the same receive time follow it |
| `level` | One price level of a snapshot (`side`, `price`, `size_after`) |
| `delta` | One level changes by `delta`; the level becomes `size_after` |
| `invalid` | The book became unknown (gap, reconnect, negative level) until the next snapshot |

`trades` rows give `yes_price`, `count`, `taker_outcome_side`. Block trades are ignored.

Units are integers throughout:
- **Price:** 1/10,000 $.
- **Size:** 1/100 contract.
- **Money:** micro-dollars, since price × size = 1e-6 $.

## No look-ahead

There are two copies of every book:
- **The exchange copy** applies each row at its receive time and decides fills.
- **The strategy copy** applies the same row only when it is delivered, at receive time + `feed_ms`.

A snapshot is announced to the strategy only after all of its levels have been applied. A strategy's own orders, fills and positions (`broker/base.py` `LocalState`) also change only when the corresponding update is delivered. Markouts use future mids, but only after the run, for evaluation.

## Orders

All Kalshi orders are bids:
- `side="yes"` bids for YES at `price`.
- `side="no"` bids for NO, which is a YES offer at $1 − price.

| Step | Rule |
|---|---|
| Latency | An order reaches the exchange after `order_ms` + jitter; a cancel takes effect after `cancel_ms` + jitter. The order can fill while a cancel is in flight. The jitter RNG is seeded per game. |
| Risk | Before sending, `strategy/risk.py` checks size, the price range, open-order count, per-market and per-game worst-case exposure, and the loss limit. Zero limits reject everything, which is the `config/risk.yaml` default. |
| Arrival | If the book is unknown, the order is rejected. A post-only order that would cross is rejected (`post_only_cross`). A taking order walks the opposite side's displayed depth at each level's price. IOC remainders are canceled. |
| Resting | The order joins **behind** the displayed size at its price. |

## Fills and queue position

A trade where the taker bought NO at `yes_price = P` hits YES bids at P. A trade where the taker bought YES hits NO bids at $1 − P.
- **Our bid is better than P:** we are ahead of the whole displayed queue, so we fill up to the trade size.
- **Our bid equals P (FIFO, the default):** the trade first consumes the size ahead of us, then fills us.
  - Kalshi sends a trade and its book decrease as separate messages, in either order. `LevelFlow` pairs them within `match_window_ms`.
  - A decrease still unexplained when the window closes is a cancel. A cancel of `d` from a level of size `L` removes `d * ahead / L` from the size ahead of us.
  - A new snapshot caps the size ahead of us at the newly displayed size.
- **Pro-rata (comparison):** a trade at our price fills `trade * ours / (level + ours)`.

**Optimistic assumptions**, recorded in every report:
- Our orders never change the replayed book.
- A trade at a better price than ours fills us without removing liquidity elsewhere.

## Money

Fees come only from `sim/fees.py`, using each series' `fee_type` and `fee_multiplier` (from `external/kalshi_hist/series.parquet`). Every fill also records a zero-maker-fee counterfactual.

| Case | Value |
|---|---|
| Settled market | $1 per contract on the winning side |
| Market with no result yet | Marked to its last valid mid and flagged `marked` |
| Per-fill PnL | Payout − price × count − fee. These sum exactly to the settlement net. |

## Outputs (`reports/backtests/<strategy>/<stamp>-<mode>-<hash>/`)

- **`summary.json`:**
  - The seed, git SHA, settings hash, strategy-config hash and the full strategy config.
  - Game counts, the walk-forward folds and their chosen parameters, and the out-of-sample net.
  - In holdout mode, the G4 checks.
- **`per_game.csv`:**
  - Net, gross and fee totals, plus net with zero maker fees.
  - Fills, contracts and maker share.
  - Markouts at 10, 60 and 300 seconds.
  - Max drawdown and max inventory.
- **`fills.parquet`:** one row per fill, with PnL, markouts, game phase and price bucket.

## Not modeled yet

- **Side channels:** odds and game state, sent as `SideEvent`. The strategies already implement the kill rules (odds move, final minutes, scoring run), but the episode loader doesn't feed these events yet. That needs curated ESPN/Odds API probabilities (M3 `devig.py`) and curated play-by-play.
- **Fair value:** this is the book micro-price until the M3 blend beats it (Gate G3).
- **Per-order fee accumulation** across partial fills is approximated per fill. `fee_rounding: direct|fcm` bounds it from above.
