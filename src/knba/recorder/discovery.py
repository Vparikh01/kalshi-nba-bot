"""Discover open NBA markets via the public REST API. No tickers are hardcoded.

Stage 1: series in ``category`` with ``tags``; prefilter titles by regex (cheap).
Stage 2: open events of each candidate series; keep events whose
``product_metadata.competition`` equals the configured competition (authoritative).
See docs/decisions.md D5.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import re
import time
from dataclasses import dataclass, field

from knba.clients.kalshi import KalshiError, KalshiRest
from knba.config import DiscoveryCfg

log = logging.getLogger(__name__)

# Fields that describe a market's identity/contract, not its live state. Used to detect
# metadata changes worth recording (prices/volumes change constantly and are not included).
MARKET_STATIC_FIELDS = (
    "ticker",
    "event_ticker",
    "title",
    "yes_sub_title",
    "no_sub_title",
    "market_type",
    "status",
    "result",
    "open_time",
    "close_time",
    "expected_expiration_time",
    "latest_expiration_time",
    "occurrence_datetime",
    "can_close_early",
    "strike_type",
    "floor_strike",
    "cap_strike",
    "custom_strike",
    "rules_primary",
    "price_level_structure",
    "price_ranges",
    "settlement_timer_seconds",
)
EVENT_STATIC_FIELDS = (
    "event_ticker",
    "series_ticker",
    "title",
    "sub_title",
    "product_metadata",
    "strike_date",
    "mutually_exclusive",
)
SERIES_STATIC_FIELDS = (
    "ticker",
    "title",
    "category",
    "tags",
    "frequency",
    "fee_type",
    "fee_multiplier",
    "settlement_sources",
    "product_metadata",
    "contract_url",
)
CLOSED_STATUSES = {"closed", "settled", "finalized", "determined"}


@dataclass(frozen=True)
class NbaMarket:
    ticker: str
    event_ticker: str
    series_ticker: str
    status: str
    close_time: str | None


@dataclass
class DiscoveryResult:
    markets: dict[str, NbaMarket] = field(default_factory=dict)
    events: dict[str, dict] = field(default_factory=dict)  # event_ticker -> static event fields
    market_meta: dict[str, dict] = field(default_factory=dict)  # ticker -> static market fields
    series_meta: dict[str, dict] = field(default_factory=dict)
    candidate_series: int = 0
    calls: int = 0
    errors: int = 0
    elapsed_s: float = 0.0

    def series_counts(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for m in self.markets.values():
            out[m.series_ticker] = out.get(m.series_ticker, 0) + 1
        return dict(sorted(out.items(), key=lambda kv: -kv[1]))


def filter_series(series: list[dict], cfg: DiscoveryCfg) -> list[dict]:
    inc = re.compile(cfg.series_title_include, re.I)
    exc = re.compile(cfg.series_title_exclude, re.I) if cfg.series_title_exclude else None
    out = []
    for s in series:
        title = s.get("title") or ""
        if not inc.search(title):
            continue
        if exc and exc.search(title):
            continue
        out.append(s)
    return out


def _scope(event: dict, series: dict) -> str | None:
    pm = event.get("product_metadata") or {}
    return pm.get("competition_scope") or (series.get("product_metadata") or {}).get("scope")


def event_matches(event: dict, series: dict, cfg: DiscoveryCfg) -> bool:
    pm = event.get("product_metadata") or {}
    if pm.get("competition") != cfg.competition:
        return False
    return not (cfg.scopes_include and _scope(event, series) not in cfg.scopes_include)


def _pick(d: dict, keys: tuple[str, ...]) -> dict:
    return {k: d[k] for k in keys if k in d}


async def discover(rest: KalshiRest, cfg: DiscoveryCfg, *, concurrency: int = 4) -> DiscoveryResult:
    t0 = time.monotonic()
    res = DiscoveryResult()
    all_series = await rest.series(category=cfg.category, tags=cfg.tags)
    res.calls += 1
    cands = filter_series(all_series, cfg)
    res.candidate_series = len(cands)
    sem = asyncio.Semaphore(concurrency)

    async def one(series: dict) -> None:
        st = series["ticker"]
        async with sem:
            try:
                events = [e async for e in rest.events(series_ticker=st, status="open")]
            except KalshiError as e:
                res.errors += 1
                log.warning("discovery: events for %s failed: %s", st, e)
                return
            finally:
                res.calls += 1
        for ev in events:
            if not event_matches(ev, series, cfg):
                continue
            et = ev["event_ticker"]
            res.events[et] = _pick(ev, EVENT_STATIC_FIELDS) | {"series_ticker": st}
            res.series_meta[st] = _pick(series, SERIES_STATIC_FIELDS)
            for m in ev.get("markets") or []:
                if m.get("status") in CLOSED_STATUSES:
                    continue
                res.markets[m["ticker"]] = NbaMarket(
                    ticker=m["ticker"],
                    event_ticker=et,
                    series_ticker=st,
                    status=m.get("status", ""),
                    close_time=m.get("close_time"),
                )
                res.market_meta[m["ticker"]] = _pick(m, MARKET_STATIC_FIELDS)

    await asyncio.gather(*(one(s) for s in cands))
    res.elapsed_s = time.monotonic() - t0
    return res


def _h(obj: dict) -> str:
    return hashlib.sha1(json.dumps(obj, sort_keys=True).encode()).hexdigest()


class MetadataDiff:
    """Emits raw records only for series/events/markets that are new or whose static fields
    changed since the last sweep, plus one summary record per sweep."""

    def __init__(self) -> None:
        self._hashes: dict[tuple[str, str], str] = {}

    def records(self, res: DiscoveryResult, recv_ns: int, env: str) -> list[dict]:
        out: list[dict] = []
        for kind, items in (
            ("series", res.series_meta),
            ("event", res.events),
            ("market", res.market_meta),
        ):
            for key, meta in items.items():
                h = _h(meta)
                if self._hashes.get((kind, key)) != h:
                    self._hashes[(kind, key)] = h
                    out.append({"recv_ns": recv_ns, "env": env, "kind": kind, "data": meta})
        out.append(
            {
                "recv_ns": recv_ns,
                "env": env,
                "kind": "sweep",
                "data": {
                    "markets": len(res.markets),
                    "events": len(res.events),
                    "series": len(res.series_meta),
                    "candidate_series": res.candidate_series,
                    "calls": res.calls,
                    "errors": res.errors,
                    "elapsed_s": round(res.elapsed_s, 2),
                },
            }
        )
        return out
