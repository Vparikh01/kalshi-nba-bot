"""Curated Parquet -> one replay episode per NBA game (PLAN M4 ``episodes.py``).

An episode is every recorded ``book_events`` and ``trades`` row of one game's markets (all
series: game winner, spread, total), over every curated day on which they appear, in receive
time order. Book rows sort before trades at equal receive time, keeping file order otherwise.

Game key: the second ticker segment, e.g. ``KXNBASPREAD-26NOV28MIANYK-MIA5`` -> ``26NOV28MIANYK``;
its date (2026-11-28, US date of the game) orders games for walk-forward splits and the holdout.

Market metadata comes from local files only (no API calls during a backtest):
* fee type / multiplier per series: ``external/kalshi_hist/series.parquet`` (backfill)
* results: ``determined``/``settled`` lifecycle messages in curated ``lifecycle``, else
  ``external/kalshi_hist/markets/*.parquet`` (backfill of settled markets)
* game start: curated ``milestones`` (recorded Kalshi milestones), else
  ``external/kalshi_hist/games.parquet`` (backfill), if present. It is the *scheduled* tip-off,
  known days ahead, so strategies may use it at any time (``MarketMeta.tip_ns``).

Side channel: curated ``espn_games`` (ESPN scoreboard polls) become ``SideEvent(kind="game")``
rows at their receive time, emitted only when the game's state changes. Payload: ``state``
(pre/in/post), ``completed``, ``period``, ``clock_s``, ``home``/``away`` scores and
``home_team``/``away_team`` in Kalshi codes.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import polars as pl

from knba.config import AppConfig
from knba.sim.engine import MarketRow
from knba.strategy.base import MarketMeta, SideEvent

ET = ZoneInfo("America/New_York")
# ESPN team abbreviations that differ from Kalshi's ticker codes
ESPN_TO_KALSHI = {"GS": "GSW", "NY": "NYK", "SA": "SAS", "NO": "NOP", "UTAH": "UTA", "WSH": "WAS"}

_MONTH_NAMES = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
_MONTHS = {m: i for i, m in enumerate(_MONTH_NAMES, 1)}


def game_key(ticker: str) -> str:
    return ticker.split("-")[1]


def series_of(ticker: str) -> str:
    return ticker.split("-")[0]


def game_date(key: str) -> date:
    """``26NOV28MIANYK`` -> 2026-11-28."""
    return date(2000 + int(key[:2]), _MONTHS[key[2:5]], int(key[5:7]))


def kalshi_team(espn: str) -> str:
    return ESPN_TO_KALSHI.get(espn, espn)


def espn_game_key(start_ns: int, away: str, home: str) -> str:
    """Kalshi game key for an ESPN game: US Eastern date of tip-off + away + home codes,
    e.g. LAC at GSW tipping 2026-11-30 01:30 UTC -> ``26NOV29LACGSW``."""
    d = datetime.fromtimestamp(start_ns / 1e9, UTC).astimezone(ET).date()
    return f"{d:%y}{_MONTH_NAMES[d.month - 1]}{d:%d}{kalshi_team(away)}{kalshi_team(home)}"


@dataclass
class Catalog:
    cfg: AppConfig

    @property
    def curated(self) -> Path:
        return self.cfg.path("curated") / "kalshi"

    @property
    def hist(self) -> Path:
        return self.cfg.path("external") / "kalshi_hist"

    def _scan(self, table: str) -> pl.LazyFrame | None:
        files = sorted((self.curated / table).glob("date=*.parquet"))
        if not files:
            return None
        return pl.scan_parquet(files)

    def games(self, series: list[str]) -> list[str]:
        """Games with recorded book data in the given series, ordered by game date."""
        lf = self._scan("book_events")
        if lf is None:
            return []
        markets = lf.select(pl.col("market").unique()).collect()["market"].drop_nulls().to_list()
        keys = {game_key(m) for m in markets if "-" in m and series_of(m) in series}
        return sorted(keys, key=lambda k: (game_date(k), k))

    def rows(self, game: str, series: list[str]) -> Iterator[MarketRow]:
        pat = rf"^({'|'.join(series)})-{game}-"
        frames = []
        be = self._scan("book_events")
        if be is not None:
            b = (
                be.filter(pl.col("market").str.contains(pat))
                .select("recv_ns", "market", "kind", "side", "price", "delta", "size_after")
                .with_row_index("_i")
                .with_columns(pl.lit(0).alias("_src"))
                .collect()
            )
            frames.append(("book", b))
        tr = self._scan("trades")
        if tr is not None:
            t = (
                tr.filter(pl.col("market").str.contains(pat))
                .select(
                    "recv_ns",
                    "market",
                    "yes_price",
                    "count",
                    "taker_outcome_side",
                    "is_block_trade",
                )
                .with_row_index("_i")
                .with_columns(pl.lit(1).alias("_src"))
                .collect()
            )
            frames.append(("trade", t))
        merged = []
        for i, ev in enumerate(self.side_events(game)):
            merged.append((ev.t, 2, i, "side", ev))
        for kind, df in frames:
            for d in df.iter_rows(named=True):
                merged.append((d["recv_ns"], d["_src"], d["_i"], kind, d))
        merged.sort(key=lambda x: x[:3])
        for t, _, _, kind, d in merged:
            yield MarketRow(t, kind, d)

    def side_events(self, game: str) -> list[SideEvent]:
        """ESPN game-state changes for ``game``, in receive order."""
        lf = self._scan("espn_games")
        if lf is None:
            return []
        df = lf.filter(pl.col("start_ns").is_not_null()).collect()
        if df.is_empty():
            return []
        ids = df.select("game_id", "start_ns", "away", "home").unique("game_id")
        keys = {
            r["game_id"]: espn_game_key(r["start_ns"], r["away"], r["home"])
            for r in ids.iter_rows(named=True)
        }
        mine = [g for g, k in keys.items() if k == game]
        df = df.filter(pl.col("game_id").is_in(mine)).sort("recv_ns")
        out, last = [], None
        for r in df.iter_rows(named=True):
            payload = {
                "state": r["state"],
                "completed": r["completed"],
                "period": r["period"],
                "clock_s": r["clock_s"],
                "home": r["home_score"],
                "away": r["away_score"],
                "home_team": kalshi_team(r["home"]),
                "away_team": kalshi_team(r["away"]),
            }
            if payload != last:
                out.append(SideEvent(r["recv_ns"], "game", game, payload))
                last = payload
        return out

    # ------------------------------------------------------------------ metadata
    def fee_types(self) -> dict[str, tuple[str, str]]:
        p = self.hist / "series.parquet"
        if not p.exists():
            return {}
        df = pl.read_parquet(p)
        return {
            r["series_ticker"]: (r["fee_type"], str(r["fee_multiplier"]))
            for r in df.iter_rows(named=True)
        }

    def results(self, game: str) -> dict[str, str | None]:
        out: dict[str, str | None] = {}
        lf = self._scan("lifecycle")
        if lf is not None:
            df = lf.filter(pl.col("market").str.contains(f"-{game}-")).collect()
            for r in df.iter_rows(named=True):
                try:
                    body = json.loads(r["msg"] or "{}")
                except json.JSONDecodeError:
                    continue
                res = body.get("result")
                if res in ("yes", "no"):
                    out[r["market"]] = res
        mdir = self.hist / "markets"
        if mdir.exists():
            for f in sorted(mdir.glob("*.parquet")):
                df = pl.read_parquet(f, columns=["ticker", "result"])
                df = df.filter(pl.col("ticker").str.contains(f"-{game}-"))
                for tk, res in df.iter_rows():
                    if res in ("yes", "no"):
                        out.setdefault(tk, res)
        return out

    def start_ns(self, game: str) -> int | None:
        lf = self._scan("milestones")
        if lf is not None:
            df = (
                lf.filter(pl.col("event_ticker").str.ends_with(f"-{game}"))
                .sort("recv_ns")
                .collect()
            )
            if not df.is_empty():
                return int(df["start_ns"][0])  # first recorded schedule
        p = self.hist / "games.parquet"
        if not p.exists():
            return None
        df = pl.read_parquet(p).filter(pl.col("event_ticker").str.ends_with(f"-{game}"))
        if df.is_empty():
            return None
        s = df["start_date"][0]
        dt = datetime.fromisoformat(str(s).replace("Z", "+00:00")).astimezone(UTC)
        return int(dt.timestamp()) * 1_000_000_000

    def meta_fn(self, fee_types: dict[str, tuple[str, str]]):
        cache: dict[str, MarketMeta] = {}
        tips: dict[str, int | None] = {}

        def meta(m: str) -> MarketMeta:
            v = cache.get(m)
            if v is None:
                s = series_of(m)
                if s not in fee_types:
                    raise KeyError(
                        f"no fee_type for series {s}: run `python -m knba.data.backfill "
                        "--series-meta-only` to fetch series metadata"
                    )
                ft, mult = fee_types[s]
                g = game_key(m)
                if g not in tips:
                    tips[g] = self.start_ns(g)
                v = cache[m] = MarketMeta(m, s, g, ft, mult, tip_ns=tips[g])
            return v

        return meta
