"""Backfill settled NBA markets and their trades from Kalshi's free public API.

    uv run python -m knba.data.backfill                    # all configured scopes
    uv run python -m knba.data.backfill --max-markets 50   # quick sample

Sources (docs/decisions.md D9):
* settled before ``GET /historical/cutoff``: ``/historical/markets`` + ``/historical/trades``
* settled after it (still live): ``/markets?status=settled`` + ``/markets/trades``
* tip-off times -> ``/milestones?related_event_ticker=`` (one call per game event)

Series are selected the same way as discovery (category/tags/title regex), then by series
``product_metadata.scope`` in ``backfill.scopes``, then confirmed by one event's
``product_metadata.competition``. No tickers are hardcoded.

Output (gitignored) under ``paths.external``/kalshi_hist/:
* ``trades/<series>/<ticker>.parquet``: written once per market (atomic), skipped if present,
  so the job is resumable and the files are immutable.
* ``markets/<series>.parquet``: market metadata, rebuilt each run.
* ``games.parquet``: event_ticker -> milestone id and tip-off time.
* ``series.parquet``: production fee_type / fee_multiplier / scope per series.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import time
from pathlib import Path

import polars as pl

from knba.clients.kalshi import KalshiError, KalshiRest
from knba.config import AppConfig, load_config
from knba.money import parse_price, parse_size
from knba.recorder.discovery import filter_series

log = logging.getLogger(__name__)

TRADE_SCHEMA = {
    "trade_id": pl.Utf8,
    "ticker": pl.Utf8,
    "created_time": pl.Utf8,
    "yes_price": pl.Int64,
    "no_price": pl.Int64,
    "count": pl.Int64,
    "taker_outcome_side": pl.Utf8,
    "taker_book_side": pl.Utf8,
    "is_block_trade": pl.Boolean,
    "source": pl.Utf8,
}
MARKET_FIELDS = (
    "ticker",
    "event_ticker",
    "title",
    "yes_sub_title",
    "status",
    "result",
    "open_time",
    "close_time",
    "occurrence_datetime",
    "expected_expiration_time",
    "strike_type",
    "floor_strike",
    "cap_strike",
    "volume_fp",
    "settlement_value_dollars",
)
GAME_SCHEMA = {
    "event_ticker": pl.Utf8,
    "milestone_id": pl.Utf8,
    "start_date": pl.Utf8,
    "series_ticker": pl.Utf8,
}


def trade_row(t: dict, source: str) -> dict:
    return {
        "trade_id": t["trade_id"],
        "ticker": t["ticker"],
        "created_time": t["created_time"],
        "yes_price": parse_price(t["yes_price_dollars"]),
        "no_price": parse_price(t["no_price_dollars"]),
        "count": parse_size(t["count_fp"]),
        "taker_outcome_side": t.get("taker_outcome_side") or t.get("taker_side"),
        "taker_book_side": t.get("taker_book_side"),
        "is_block_trade": bool(t.get("is_block_trade", False)),
        "source": source,
    }


def _atomic_parquet(df: pl.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    df.write_parquet(tmp)
    os.replace(tmp, path)


class Backfill:
    def __init__(self, cfg: AppConfig, rest: KalshiRest, *, concurrency: int = 3) -> None:
        self.cfg = cfg
        self.rest = rest
        self.root = cfg.path("external") / "kalshi_hist"
        self.concurrency = concurrency
        self.stats = {"markets": 0, "markets_skipped": 0, "trades": 0, "errors": 0}

    async def select_series(self) -> list[str]:
        d = self.cfg.settings.discovery
        scopes = set(self.cfg.settings.backfill.scopes)
        cands = filter_series(await self.rest.series(category=d.category, tags=d.tags), d)
        chosen = []
        for s in cands:
            if (s.get("product_metadata") or {}).get("scope") not in scopes:
                continue
            ev = await self.rest.get("/events", {"series_ticker": s["ticker"], "limit": 1})
            evs = ev.get("events") or []
            comp = (evs[0].get("product_metadata") or {}).get("competition") if evs else None
            if comp == d.competition:
                chosen.append(s["ticker"])
            else:
                log.info("skip series %s (competition=%r)", s["ticker"], comp)
        return sorted(chosen)

    async def write_series_meta(self, series: list[str]) -> Path:
        """Production fee type, multiplier and scope per series (fees come from prod only)."""
        rows = []
        for s in series:
            m = await self.rest.series_one(s)
            rows.append(
                {
                    "series_ticker": s,
                    "title": m.get("title"),
                    "scope": (m.get("product_metadata") or {}).get("scope"),
                    "fee_type": m.get("fee_type"),
                    "fee_multiplier": str(m.get("fee_multiplier")),
                    "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                }
            )
        path = self.root / "series.parquet"
        _atomic_parquet(pl.DataFrame(rows), path)
        return path

    async def settled_markets(self, series: str) -> list[tuple[dict, str]]:
        """(market, source) for settled markets; source is 'historical' or 'live'."""
        out: dict[str, tuple[dict, str]] = {}
        async for m in self.rest.paginate(
            "/historical/markets", "markets", {"series_ticker": series}, limit=1000
        ):
            out[m["ticker"]] = (m, "historical")
        async for m in self.rest.paginate(
            "/markets", "markets", {"series_ticker": series, "status": "settled"}, limit=1000
        ):
            out.setdefault(m["ticker"], (m, "live"))
        return [v for v in out.values() if v[0].get("result") in ("yes", "no")]

    async def market_trades(self, ticker: str, source: str) -> list[dict]:
        path = "/historical/trades" if source == "historical" else "/markets/trades"
        return [
            trade_row(t, source)
            async for t in self.rest.paginate(path, "trades", {"ticker": ticker}, limit=1000)
        ]

    async def run_series(self, series: str, max_markets: int | None = None) -> None:
        markets = await self.settled_markets(series)
        meta = pl.DataFrame(
            [
                {k: (None if m.get(k) is None else str(m.get(k))) for k in MARKET_FIELDS}
                | {"source": src, "series_ticker": series}
                for m, src in markets
            ]
        )
        _atomic_parquet(meta, self.root / "markets" / f"{series}.parquet")
        todo = markets[:max_markets] if max_markets else markets
        sem = asyncio.Semaphore(self.concurrency)

        async def one(m: dict, src: str) -> None:
            dest = self.root / "trades" / series / f"{m['ticker']}.parquet"
            if dest.exists():
                self.stats["markets_skipped"] += 1
                return
            async with sem:
                try:
                    rows = await self.market_trades(m["ticker"], src)
                except KalshiError as e:
                    self.stats["errors"] += 1
                    log.warning("trades for %s failed: %s", m["ticker"], e)
                    return
            _atomic_parquet(
                pl.DataFrame(rows, schema=TRADE_SCHEMA, orient="row")
                if rows
                else pl.DataFrame(schema=TRADE_SCHEMA),
                dest,
            )
            self.stats["markets"] += 1
            self.stats["trades"] += len(rows)
            if self.stats["markets"] % 200 == 0:
                log.info("progress %s", self.stats)

        await asyncio.gather(*(one(m, s) for m, s in todo))
        log.info("series %s done: %d settled markets; totals %s", series, len(markets), self.stats)

    async def run_games(self, game_series: list[str]) -> None:
        """Tip-off times for every game event (milestone start_date)."""
        path = self.root / "games.parquet"
        have = set(pl.read_parquet(path)["event_ticker"].to_list()) if path.exists() else set()
        rows = pl.read_parquet(path).to_dicts() if path.exists() else []
        events = set()
        for s in game_series:
            mp = self.root / "markets" / f"{s}.parquet"
            if mp.exists():
                events |= set(pl.read_parquet(mp)["event_ticker"].to_list())
        for et in sorted(events - have):
            try:
                found = [m async for m in self.rest.milestones(related_event_ticker=et)]
            except KalshiError as e:
                log.warning("milestone for %s failed: %s", et, e)
                continue
            games = [m for m in found if m.get("type") == "basketball_game"]
            for m in games[:1]:
                for rel in m.get("related_event_tickers") or [et]:
                    if rel not in have:
                        have.add(rel)
                        rows.append(
                            {
                                "event_ticker": rel,
                                "milestone_id": m["id"],
                                "start_date": m.get("start_date"),
                                "series_ticker": rel.split("-")[0],
                            }
                        )
        _atomic_parquet(
            pl.DataFrame(rows, schema=GAME_SCHEMA, orient="row")
            if rows
            else pl.DataFrame(schema=GAME_SCHEMA),
            path,
        )


async def main_async(
    cfg: AppConfig, max_markets: int | None, series_only: list[str], meta_only: bool = False
) -> dict:
    t0 = time.monotonic()
    async with KalshiRest.from_config(cfg, "prod") as rest:
        bf = Backfill(cfg, rest)
        series = series_only or await bf.select_series()
        log.info("backfill series: %s", series)
        await bf.write_series_meta(series)
        if meta_only:
            return {"series": series, "series_meta": True}
        for s in series:
            await bf.run_series(s, max_markets)
        game_scope = {"Game"}
        meta = await rest.series(
            category=cfg.settings.discovery.category, tags=cfg.settings.discovery.tags
        )
        games = [
            m["ticker"]
            for m in meta
            if m["ticker"] in series
            and (m.get("product_metadata") or {}).get("scope") in game_scope
        ]
        await bf.run_games(games)
    return bf.stats | {"series": series, "elapsed_s": round(time.monotonic() - t0, 1)}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config/settings.yaml")
    ap.add_argument("--max-markets", type=int, default=None, help="per series (sampling)")
    ap.add_argument("--series", nargs="*", default=[], help="override series selection")
    ap.add_argument("--series-meta-only", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    print(
        asyncio.run(
            main_async(
                load_config(args.config), args.max_markets, args.series, args.series_meta_only
            )
        )
    )


if __name__ == "__main__":
    main()
