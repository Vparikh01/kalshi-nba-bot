"""Curated table schemas (polars dtypes).

Units (docs/decisions.md D4): prices are int64 in 1/10,000 dollar; sizes are int64 in
1/100 contract. ``recv_ns`` is our local receive time and is the only timestamp that may be
used for decisions (no look-ahead); exchange timestamps are kept for analysis only.
"""

from __future__ import annotations

import polars as pl

I64 = pl.Int64
STR = pl.Utf8
BOOL = pl.Boolean

BOOK_EVENTS = {
    "recv_ns": I64,
    "conn": STR,
    "n": I64,
    "market": STR,
    "kind": STR,  # snapshot | delta
    "side": STR,
    "price": I64,
    "delta": I64,
    "size_after": I64,
    "seq": I64,
    "clock": I64,
    "exch_ts_ms": I64,
}
TOP_OF_BOOK = {
    "recv_ns": I64,
    "market": STR,
    "yes_bid": I64,
    "yes_bid_size": I64,
    "yes_ask": I64,
    "yes_ask_size": I64,
    "valid": BOOL,
}
TRADES = {
    "recv_ns": I64,
    "trade_id": STR,
    "market": STR,
    "yes_price": I64,
    "no_price": I64,
    "count": I64,
    "taker_outcome_side": STR,
    "taker_book_side": STR,
    "is_block_trade": BOOL,
    "exch_ts_ms": I64,
}
TICKERS = {
    "recv_ns": I64,
    "market": STR,
    "last_price": I64,
    "yes_bid": I64,
    "yes_ask": I64,
    "yes_bid_size": I64,
    "yes_ask_size": I64,
    "volume": I64,
    "open_interest": I64,
    "exch_ts_ms": I64,
}
LIFECYCLE = {"recv_ns": I64, "market": STR, "event_type": STR, "msg": STR}
# match_window looks up to tob_window_ms into the future: validation only, never a feature.
TOB_CHECKS = {
    "recv_ns": I64,
    "market": STR,
    "ticker_bid": I64,
    "ticker_ask": I64,
    "book_bid": I64,
    "book_ask": I64,
    "book_valid": BOOL,
    "match_exact": BOOL,
    "match_window": BOOL,
}
ESPN_ODDS = {
    "recv_ns": I64,
    "game_id": STR,
    "state": STR,
    "home": STR,
    "away": STR,
    "provider": STR,
    "spread": STR,
    "over_under": STR,
    "ml_home": STR,
    "ml_away": STR,
}

# ESPN scoreboard game state, one row per game per successful poll (receive time recv_ns).
# Team codes are ESPN's (GS, NY, SA, NO, UTAH, WSH...); episodes.py maps them to Kalshi's.
ESPN_GAMES = {
    "recv_ns": I64,
    "game_id": STR,
    "start_ns": I64,  # scheduled tip-off (ESPN event date)
    "state": STR,  # pre | in | post
    "completed": BOOL,
    "period": I64,
    "clock_s": pl.Float64,
    "home": STR,
    "away": STR,
    "home_score": I64,
    "away_score": I64,
}

# Kalshi milestones (scheduled tip-off per game event), as first recorded by the recorder.
MILESTONES = {"recv_ns": I64, "event_ticker": STR, "start_ns": I64, "status": STR}

TABLES = {
    "book_events": BOOK_EVENTS,
    "top_of_book": TOP_OF_BOOK,
    "trades": TRADES,
    "tickers": TICKERS,
    "lifecycle": LIFECYCLE,
    "tob_checks": TOB_CHECKS,
    "espn_odds": ESPN_ODDS,
    "espn_games": ESPN_GAMES,
    "milestones": MILESTONES,
}


def frame(rows: list[dict], schema: dict) -> pl.DataFrame:
    if not rows:
        return pl.DataFrame(schema=schema)
    return pl.DataFrame(rows, schema=schema, orient="row")
