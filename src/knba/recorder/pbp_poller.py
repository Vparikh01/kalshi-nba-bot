"""Game-state pollers (docs/decisions.md D6).

* ``NbaApiPoller``: nba_api live scoreboard every ``scoreboard_interval_s``; play-by-play for
  in-progress games every ``pbp_interval_s``. Raw JSON -> data/raw/nba/.
* ``KalshiLivePoller``: Kalshi public milestones linked to the discovered NBA events, then
  ``/live_data/batch`` (score, clock, possession, status) and, for live games,
  ``/live_data/milestone/{id}/game_stats``. Raw JSON -> data/raw/kalshi_live/.

Real-API note: ``GET /milestones?competition=Pro Basketball (M)`` returns no results even
though the parameter is documented (tests/test_api_behavior.py), so milestones are found per
event with ``related_event_ticker`` and cached.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from knba.clients import nba
from knba.clients.kalshi import KalshiError, KalshiRest
from knba.config import KalshiLiveCfg, NbaApiCfg
from knba.recorder.common import ChangeRecorder
from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter

log = logging.getLogger(__name__)

NOT_LIVE_STATUSES = {
    "scheduled",
    "final",
    "closed",
    "postponed",
    "canceled",
    "cancelled",
    "delayed",
    "suspended",
    "",
}


async def _sleep_or_stop(stop: asyncio.Event, seconds: float) -> None:
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(stop.wait(), seconds)


class NbaApiPoller:
    def __init__(
        self,
        cfg: NbaApiCfg,
        writer: RawWriter,
        stats: Stats,
        *,
        fetch_scoreboard: Callable = nba.fetch_scoreboard,
        fetch_pbp: Callable = nba.fetch_playbyplay,
    ) -> None:
        self.cfg = cfg
        self.rec = ChangeRecorder(writer, stats, "nba")
        self._fetch_sb = fetch_scoreboard
        self._fetch_pbp = fetch_pbp
        self.live_games: list[str] = []
        self._stop = asyncio.Event()

    def stop(self) -> None:
        self._stop.set()

    async def poll_scoreboard(self) -> list[str]:
        try:
            r = await asyncio.to_thread(self._fetch_sb, self.cfg.timeout_s)
        except Exception as e:  # network, TLS, anything from requests
            self.rec.error("scoreboard", e)
            return self.live_games
        self.rec.record("scoreboard", url=r.url, status=r.status, text=r.text, src="nba_api")
        if r.status == 200:
            try:
                self.live_games = nba.live_game_ids(json.loads(r.text))
            except (json.JSONDecodeError, AttributeError) as e:
                self.rec.error("scoreboard", e)
        return self.live_games

    async def poll_pbp(self, game_id: str) -> None:
        try:
            r = await asyncio.to_thread(self._fetch_pbp, game_id, self.cfg.timeout_s)
        except Exception as e:
            self.rec.error(f"pbp:{game_id}", e, game_id=game_id)
            return
        self.rec.record(
            f"pbp:{game_id}",
            url=r.url,
            status=r.status,
            text=r.text,
            src="nba_api",
            game_id=game_id,
        )

    async def run(self) -> None:
        next_sb = 0.0
        while not self._stop.is_set():
            now = time.monotonic()
            if now >= next_sb:
                await self.poll_scoreboard()
                next_sb = now + self.cfg.scoreboard_interval_s
            for gid in self.live_games:
                await self.poll_pbp(gid)
            wait = self.cfg.pbp_interval_s if self.live_games else max(0.0, next_sb - now)
            await _sleep_or_stop(self._stop, max(wait, 1.0))


class KalshiLivePoller:
    def __init__(
        self,
        cfg: KalshiLiveCfg,
        rest: KalshiRest,
        writer: RawWriter,
        stats: Stats,
        *,
        nba_events: Callable[[], set[str]],
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
        negative_ttl_s: float = 6 * 3600,
    ) -> None:
        self.cfg = cfg
        self.rest = rest
        self.rec = ChangeRecorder(writer, stats, "kalshi_live")
        self.stats = stats
        self._nba_events = nba_events
        self._now = now
        self._negative_ttl_s = negative_ttl_s
        self.milestones: dict[str, dict] = {}  # id -> milestone
        self._event_to_ms: dict[str, str | None] = {}
        self._negative_at: dict[str, float] = {}
        self._stop = asyncio.Event()

    def stop(self) -> None:
        self._stop.set()

    async def refresh_milestones(self) -> None:
        for et in sorted(self._nba_events()):
            if et in self._event_to_ms and self._event_to_ms[et] is not None:
                continue
            if time.monotonic() - self._negative_at.get(et, -1e18) < self._negative_ttl_s:
                continue
            try:
                found = [m async for m in self.rest.milestones(related_event_ticker=et)]
            except KalshiError as e:
                self.rec.error("milestones", e, event_ticker=et)
                continue
            games = [m for m in found if m.get("type") == "basketball_game"]
            if not games:
                self._event_to_ms[et] = None
                self._negative_at[et] = time.monotonic()
                continue
            for m in games:
                self.milestones[m["id"]] = m
                for rel in m.get("related_event_tickers") or []:
                    self._event_to_ms[rel] = m["id"]
            self.rec.record(
                f"milestone:{et}",
                url="/milestones",
                status=200,
                text=json.dumps(games, sort_keys=True),
                src="kalshi_live",
                event_ticker=et,
            )

    def _in_window(self, m: dict) -> bool:
        try:
            start = datetime.fromisoformat(m["start_date"].replace("Z", "+00:00"))
        except (KeyError, ValueError):
            return False
        now = self._now()
        return (
            now - timedelta(hours=self.cfg.lookback_hours)
            <= start
            <= now + timedelta(hours=self.cfg.lookahead_hours)
        )

    async def poll_live(self) -> list[str]:
        ids = sorted(i for i, m in self.milestones.items() if self._in_window(m))
        live: list[str] = []
        for i in range(0, len(ids), 50):
            part = ids[i : i + 50]
            try:
                data = await self.rest.live_data_batch(part)
            except KalshiError as e:
                self.rec.error("live_data", e)
                continue
            self.rec.record(
                f"live_data:{','.join(part)}",
                url="/live_data/batch",
                status=200,
                text=json.dumps(data, sort_keys=True),
                src="kalshi_live",
                milestone_ids=part,
            )
            for ld in data.get("live_datas") or []:
                st = str((ld.get("details") or {}).get("status", "")).lower()
                if st not in NOT_LIVE_STATUSES and ld.get("milestone_id"):
                    live.append(ld["milestone_id"])
        if self.cfg.game_stats:
            for mid in live:
                try:
                    gs = await self.rest.game_stats(mid)
                except KalshiError as e:
                    self.rec.error(f"game_stats:{mid}", e)
                    continue
                self.rec.record(
                    f"game_stats:{mid}",
                    url=f"/live_data/milestone/{mid}/game_stats",
                    status=200,
                    text=json.dumps(gs, sort_keys=True),
                    src="kalshi_live",
                    milestone_id=mid,
                )
        self.stats.flags["kalshi_live.live_games"] = len(live)
        self.stats.touch("kalshi_live")
        return live

    async def run(self) -> None:
        last_refresh = 0.0
        last_events: set[str] = set()
        while not self._stop.is_set():
            events = set(self._nba_events())
            if events != last_events or time.monotonic() - last_refresh > 300:
                await self.refresh_milestones()
                last_refresh = time.monotonic()
                last_events = events
            live = await self.poll_live()
            interval = self.cfg.interval_live_s if live else self.cfg.interval_idle_s
            if not last_events:
                interval = min(interval, 15.0)  # discovery has not delivered events yet
            await _sleep_or_stop(self._stop, interval)
