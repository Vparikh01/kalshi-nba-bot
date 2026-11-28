# Pregame favorite pocket under a pessimistic fill rule

Date: 2026-11-27. Code: `src/knba/research/tradethrough.py` (tests: `tests/test_tradethrough.py`). Outputs: `reports/M4_tradethrough/` (`train_grid.csv`, `summary.json`). Regenerate with:

```
uv run python -m knba.research.tradethrough
```

This is a precursor to M4, not Gate G4. G4 needs the replay on recorded order books.

## Result

The M2 pocket **stays positive when only guaranteed fills are counted**. The sample is small, and the risk is one large loss for many small wins.

- **Training: 2025-04 to 2026-09, 1,445 games.** A bid on the heavy favorite's NO side from 24h to 1h before tip-off, at 92c or more, one tick above the best bid:
  - **+5.2c per contract after fees** (95% CI +1.5 to +7.0).
  - 48 games filled, 1 game lost.
- **Training, the point with the highest dollar total** (90c minimum, NO side): +3.8c (−1.0 to +7.4) over 88 games, 4 of them lost. Each loss cost about $91 at the 100-contract cap. A win made $5–10.
- **Test: the 2026-27 season, 337 games, scored once with that point:** +8.6c, 11 games filled, all won. Eleven games with no losses can't show the risk: one loss would erase the season's +$95.
- **The YES side of the favorite's own market** (the same bet in a different order book) gives very similar numbers: +3.7c at 90c, +6.3c at 92c, test +8.7c over 8 games.

## The fill rule

Kalshi publishes no historical order books, so the trade tape is replayed like this:

- Every 60 s the strategy looks only at trades printed before that moment. It estimates the best bid and ask on its side from the latest trades that hit or lifted that side, and ignores estimates older than 30 minutes.
- It bids at the best bid (`join`) or one tick above it (`improve`), never at or through the ask, capped at `max_price`. The quote goes live 2 s after the decision.
- **A fill counts only when a later trade hits that side's bids at a strictly lower price.** Price priority means every bid at our price, ours included, was filled first, so no queue model is needed.
- Fills are held to settlement. Fees: the current maker fee via `sim/fees.py`, direct rounding. Cap: 100 contracts per market.

The rule is pessimistic in two ways:
- It misses every fill a real queue position would give.
- It fills only when the price moves through us, which is the worst adverse selection.

M2's +6.7c measured makers who were actually filled, which is optimistic. The truth should lie between the two.

## Grid (training only, `max_price` 99c)

| side | min price | mode | games filled | contracts | avg price | return, c | 95% CI | games lost |
|---|---|---|---|---|---|---|---|---|
| NO | 90c | improve | 88 | 8,564 | 91.8 | +3.80 | −1.03 to +7.35 | 4 |
| NO | 90c | join | 77 | 7,243 | 91.4 | +3.35 | −2.45 to +7.54 | 4 |
| NO | 92c | improve | 48 | 4,648 | 93.2 | **+5.23** | **+1.53 to +7.00** | 1 |
| NO | 92c | join | 40 | 3,637 | 92.9 | +5.09 | +0.48 to +7.31 | 1 |
| NO | 94c | improve | 21 | 2,068 | 94.8 | +1.82 | −6.84 to +5.43 | 1 |
| NO | 96c | improve | 5 | 468 | 97.2 | −11.7 | −55 to +3.0 | 1 |
| YES | 90c | improve | 72 | 5,592 | 91.9 | +3.73 | −2.06 to +7.86 | 3 |
| YES | 92c | improve | 35 | 2,588 | 93.6 | +6.33 | +5.70 to +6.86 | 0 |
| YES | 94c | improve | 17 | 1,082 | 95.1 | +4.81 | +4.01 to +5.54 | 0 |

The full 32-point grid is in `train_grid.csv`. A 97c `max_price` changes nothing material.

How to read the table:
- Every point at 90–92c is positive.
- Above 94c, very few games fill, and a single loss decides the result.
- A CI over a sample with no losses (the YES 92c row) understates the risk, because nothing in the sample shows what a loss costs.

## Capacity (training, 99c max, `improve`)

| side, min | cap per market | contracts | return, c | 95% CI | net $ | worst game $ |
|---|---|---|---|---|---|---|
| NO, 90c | 100 | 8,564 | +3.80 | −1.07 to +7.36 | 325 | −92 |
| NO, 90c | 1,000 | 82,473 | +5.30 | +1.33 to +7.98 | 4,372 | −921 |
| NO, 90c | 10,000 | 758,032 | +5.82 | +2.53 to +7.75 | 44,100 | −9,135 |
| NO, 92c | 1,000 | 43,306 | +6.49 | +6.00 to +6.88 | 2,813 | −67 |

The return rises with size because most of the volume that trades through these bids comes in games the favorite then wins: big pregame sell sweeps. At large sizes the replay is unrealistic, because our own bids would absorb those sweeps and change the prints.

## What this means for M4

1. **Keep the pocket as the main M4 lead.** It survives the cautious rule at the 92c minimum, with a CI above zero, and stays positive (CI including zero) at 90c.
2. **Risk sizing matters more than quoting.** A 90c fill risks 90c to make about 9c, so the strategy breaks even at a win rate of about 91–92%; filled favorites won 95.7% at the 90c minimum. M4 and M5 need a per-game loss limit, which the existing `max_position` and risk limits provide.
3. **Prefer a minimum of about 92c over 90c,** and keep the 2026-27 numbers as an indication only: 11 test games is too few.
4. **The order-book replay will decide** the real fill rate inside the queue, which this rule can't see. It's the only way to know whether the realistic number sits closer to this rule (+4–5c) or to M2 (+6.7c).

## Caveats

- **Few games:** 88 games over a season and a half have a heavy favorite whose price fell through 90c+ pregame. Losses are rare (4) but each is 10–20 times a win.
- **The test season isn't fully independent:** M2 found the pocket using all seasons, including 12 games of 2026-27.
- **Bid and ask are estimated from trades,** not from the book. Kalshi's per-minute candles could check them; that wasn't done here.
- **Fees** are the current, unverified schedule (`verified: false`), applied to all history.
