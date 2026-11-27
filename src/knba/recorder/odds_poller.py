"""Odds poller: ESPN scoreboard (primary, free) + The Odds API free plan (budgeted).

Cadence (config ``odds.espn``): ``interval_live_s`` while any game is in progress,
``interval_near_s`` when a game starts within ``near_window_hours``, else ``interval_idle_s``.
The Odds API is called at most every ``min_interval_s``, only when games are near/live, and
never past ``daily_credit_budget`` (UTC day), tracked in an append-only ledger in data/state/.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx

from knba.clients.odds import Game, OddsHttp, odds_api_cost, parse_espn_games
from knba.config import AppConfig
from knba.recorder.common import ChangeRecorder
from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter

log = logging.getLogger(__name__)


class CreditLedger:
    """Append-only JSONL of Odds API spend: one line per call."""

    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)

    def used_on(self, day: str) -> int:
        if not self.path.exists():
            return 0
        total = 0
        with open(self.path) as f:
            for line in f:
                try:
                    e = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if e.get("day") == day:
                    total += int(e.get("cost", 0))
        return total

    def add(self, *, day: str, cost: int, used: str | None, remaining: str | None, url: str):
        with open(self.path, "a") as f:
            f.write(
                json.dumps(
                    {
                        "ts": datetime.now(UTC).isoformat(),
                        "day": day,
                        "cost": cost,
                        "used": used,
                        "remaining": remaining,
                        "url": url,
                    }
                )
                + "\n"
            )


def espn_interval(games: list[Game], now: datetime, cfg) -> float:
    if any(g.state == "in" for g in games):
        return cfg.interval_live_s
    horizon = now + timedelta(hours=cfg.near_window_hours)
    if any(g.state == "pre" and g.commence <= horizon for g in games):
        return cfg.interval_near_s
    return cfg.interval_idle_s


def games_near(games: list[Game], now: datetime, hours: float) -> bool:
    horizon = now + timedelta(hours=hours)
    return any(g.state == "in" or (g.state == "pre" and g.commence <= horizon) for g in games)


class OddsPoller:
    def __init__(
        self,
        cfg: AppConfig,
        writer: RawWriter,
        stats: Stats,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        now=lambda: datetime.now(UTC),
    ) -> None:
        self.cfg = cfg
        self.espn_cfg = cfg.settings.odds.espn
        self.oa_cfg = cfg.settings.odds.odds_api
        self.http = OddsHttp(transport=transport)
        self.rec = ChangeRecorder(writer, stats, "odds")
        self.stats = stats
        self.ledger = CreditLedger(cfg.path("state") / "odds_ledger.jsonl")
        self.games: list[Game] = []
        self._now = now
        self._last_oa = 0.0
        self._stop = asyncio.Event()

    def stop(self) -> None:
        self._stop.set()

    async def poll_espn(self) -> list[Game]:
        try:
            r = await self.http.fetch(self.espn_cfg.url)
        except httpx.HTTPError as e:
            self.rec.error("espn_scoreboard", e)
            return self.games
        self.rec.record("espn_scoreboard", url=r.url, status=r.status, text=r.text, src="espn")
        if r.status == 200:
            try:
                self.games = parse_espn_games(json.loads(r.text))
            except json.JSONDecodeError as e:
                self.rec.error("espn_scoreboard", e)
        return self.games

    def odds_api_allowed(self) -> tuple[bool, str]:
        oa = self.oa_cfg
        if not oa.enabled or self.cfg.env.odds_api_key is None:
            return False, "disabled"
        now = self._now()
        if not games_near(self.games, now, oa.only_when_games_within_hours):
            return False, "no games near"
        if time.monotonic() - self._last_oa < oa.min_interval_s and self._last_oa:
            return False, "min interval"
        cost = odds_api_cost(oa.markets, oa.regions)
        used = self.ledger.used_on(now.strftime("%Y-%m-%d"))
        if used + cost > oa.daily_credit_budget:
            self.stats.flags["odds_api.budget_exhausted"] = True
            return False, f"budget {used}+{cost}>{oa.daily_credit_budget}"
        return True, "ok"

    async def poll_odds_api(self) -> bool:
        ok, why = self.odds_api_allowed()
        if not ok:
            log.debug("odds api skipped: %s", why)
            return False
        oa = self.oa_cfg
        url = f"{oa.base_url}/sports/{oa.sport}/odds"
        params = {
            "apiKey": self.cfg.env.odds_api_key.get_secret_value(),
            "regions": oa.regions,
            "markets": oa.markets,
            "oddsFormat": "american",
            "dateFormat": "iso",
        }
        self._last_oa = time.monotonic()
        day = self._now().strftime("%Y-%m-%d")
        try:
            r = await self.http.fetch(url, params)
        except httpx.HTTPError as e:
            self.rec.error("odds_api", e)
            return False
        cost = int(r.headers.get("x-requests-last") or odds_api_cost(oa.markets, oa.regions))
        self.ledger.add(
            day=day,
            cost=cost,
            used=r.headers.get("x-requests-used"),
            remaining=r.headers.get("x-requests-remaining"),
            url=r.url,
        )
        self.stats.inc("odds_api.credits", cost)
        self.rec.record(
            "odds_api_h2h",
            url=r.url,
            status=r.status,
            text=r.text,
            headers=r.headers,
            src="odds_api",
        )
        return r.status == 200

    async def run(self) -> None:
        try:
            while not self._stop.is_set():
                await self.poll_espn()
                await self.poll_odds_api()
                delay = espn_interval(self.games, self._now(), self.espn_cfg)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop.wait(), delay)
        finally:
            await self.http.aclose()
