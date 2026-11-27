"""Run the recorder: discovery + Kalshi WebSocket + odds + game state + health.

    uv run python -m knba.run.record                 # production market data (read-only key)
    uv run python -m knba.run.record --no-ws         # everything except the WebSocket
    uv run python -m knba.run.record --ws-env demo   # plumbing check with a demo key

Production WebSocket needs KALSHI_PROD_READ_API_KEY_ID / _PRIVATE_KEY_PATH for a key with the
``read`` scope only; the recorder verifies the scope with the exchange and exits otherwise.
No orders are placed anywhere.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import signal
import sys
import time
from datetime import UTC, datetime, timedelta

from knba.clients.kalshi import (
    KalshiError,
    KalshiRest,
    Signer,
    UnsafeKeyError,
    assert_read_only_key,
    prod_read_signer,
)
from knba.config import AppConfig, load_config
from knba.recorder.discovery import MetadataDiff, discover
from knba.recorder.health import HealthMonitor, disk_free_gb, write_summary
from knba.recorder.kalshi_ws import KalshiWsRecorder
from knba.recorder.odds_poller import OddsPoller
from knba.recorder.pbp_poller import KalshiLivePoller, NbaApiPoller
from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter, finalize_spool

log = logging.getLogger("knba.record")
SOURCES = ("kalshi_ws", "discovery", "odds", "nba", "kalshi_live", "health")
EXIT_UNSAFE_KEY = 2
EXIT_NO_KEY = 3
EXIT_DISK_FULL = 4


class Recorder:
    def __init__(self, cfg: AppConfig, *, ws_env: str = "prod", use_ws: bool = True) -> None:
        self.cfg = cfg
        self.ws_env = ws_env
        self.use_ws = use_ws
        self.stats = Stats()
        self.writers: dict[str, RawWriter] = {}
        self.nba_events: set[str] = set()
        self.ws: KalshiWsRecorder | None = None
        self._stop = asyncio.Event()
        self._components: list = []
        self.exit_code = 0

    def stop(self) -> None:
        self._stop.set()
        for c in self._components:
            c.stop()

    async def _signer(self) -> Signer | None:
        if not self.use_ws:
            return None
        env = self.cfg.env
        if self.ws_env == "demo":
            if not env.kalshi_demo_api_key_id or not env.kalshi_demo_private_key_path:
                log.error("--ws-env demo needs KALSHI_DEMO_API_KEY_ID/_PRIVATE_KEY_PATH")
                sys.exit(EXIT_NO_KEY)
            return Signer(env.kalshi_demo_api_key_id, env.kalshi_demo_private_key_path)
        signer = prod_read_signer(self.cfg)
        if signer is None:
            log.error(
                "Kalshi WebSocket needs auth. Set KALSHI_PROD_READ_API_KEY_ID and "
                "KALSHI_PROD_READ_PRIVATE_KEY_PATH (key with scopes ['read'] only), "
                "or run with --no-ws."
            )
            sys.exit(EXIT_NO_KEY)
        async with KalshiRest.from_config(self.cfg, "prod", signer=signer) as authed:
            try:
                scopes = await assert_read_only_key(authed)
            except UnsafeKeyError as e:
                log.error("refusing to start: %s", e)
                sys.exit(EXIT_UNSAFE_KEY)
        log.info("production key verified read-only (scopes=%s)", scopes)
        self.stats.flags["kalshi_ws.key_scopes"] = scopes
        return signer

    async def discovery_loop(self, rest: KalshiRest) -> None:
        diff = MetadataDiff()
        dcfg = self.cfg.settings.discovery
        while not self._stop.is_set():
            try:
                res = await discover(rest, dcfg)
            except KalshiError as e:
                log.warning("discovery failed: %s", e)
                self.stats.inc("discovery.errors")
            else:
                now = time.time_ns()
                for rec in diff.records(res, now, self.ws_env):
                    self.writers["discovery"].write(rec)
                self.nba_events = set(res.events)
                self.stats.touch("discovery", now)
                self.stats.flags["discovery.markets"] = len(res.markets)
                self.stats.flags["discovery.events"] = len(res.events)
                if self.ws is not None:
                    added = await self.ws.update_markets(res.markets)
                    if added:
                        log.info(
                            "subscribed %d new markets (%d total)", added, len(self.ws.markets)
                        )
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), dcfg.refresh_seconds)

    def disk_guard(self) -> bool:
        """Stop the recorder (exit 4, no restart) before the disk fills. True if stopping."""
        free = disk_free_gb(self.cfg.path("raw"))
        floor = self.cfg.settings.health.stop_below_free_gb
        if free >= floor:
            return False
        log.critical("disk nearly full: %.2f GB free < %.2f GB; stopping recorder", free, floor)
        self.exit_code = EXIT_DISK_FULL
        self.stop()
        return True

    async def housekeeping(self) -> None:
        """Flush idle writers, publish finished hours, write yesterday's summary once."""
        done_summary: set[str] = set()
        interval = self.cfg.settings.recorder.fsync_interval_s
        while not self._stop.is_set():
            if self.disk_guard():
                break
            for w in self.writers.values():
                w.sync()
                w.maybe_roll()
            now = datetime.now(UTC)
            yday = (now - timedelta(days=1)).strftime("%Y-%m-%d")
            if now.hour == 0 and now.minute >= 15 and yday not in done_summary:
                done_summary.add(yday)
                try:
                    path = await asyncio.to_thread(write_summary, self.cfg, yday)
                    log.info("daily summary written: %s", path)
                except Exception:
                    log.exception("daily summary failed")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), interval)

    def _ws_checks(self) -> list[str]:
        if self.ws is not None and not self.ws.connected:
            return ["kalshi_ws disconnected"]
        return []

    async def run(self) -> None:
        cfg = self.cfg
        published = finalize_spool(cfg.path("spool"), cfg.path("raw"))
        if published:
            log.info("finalized %d leftover spool files", len(published))
        signer = await self._signer()
        rec_cfg = cfg.settings.recorder
        for s in SOURCES:
            self.writers[s] = RawWriter(
                s, cfg.path("raw"), cfg.path("spool"), fsync_interval_s=rec_cfg.fsync_interval_s
            )
        rest_env = self.ws_env if self.use_ws else "prod"
        rest = KalshiRest.from_config(cfg, rest_env)  # public, unauthenticated
        if signer is not None:
            url = (
                cfg.settings.kalshi.prod_ws
                if self.ws_env == "prod"
                else cfg.settings.kalshi.demo_ws
            )
            self.ws = KalshiWsRecorder(
                url=url,
                channels=rec_cfg.channels,
                writer=self.writers["kalshi_ws"],
                stats=self.stats,
                signer=signer,
                chunk=rec_cfg.subscribe_chunk,
                chunk_delay_s=rec_cfg.subscribe_chunk_delay_s,
                ping_interval_s=rec_cfg.ping_interval_s,
                backoff_initial_s=rec_cfg.reconnect_backoff_initial_s,
                backoff_max_s=rec_cfg.reconnect_backoff_max_s,
            )
            self._components.append(self.ws)
        odds = OddsPoller(cfg, self.writers["odds"], self.stats)
        nba = NbaApiPoller(cfg.settings.pbp.nba_api, self.writers["nba"], self.stats)
        klive = KalshiLivePoller(
            cfg.settings.pbp.kalshi_live,
            rest,
            self.writers["kalshi_live"],
            self.stats,
            nba_events=lambda: self.nba_events,
        )
        expected = {"odds"} if cfg.settings.odds.espn.enabled else set()
        if self.ws is not None:
            expected.add("kalshi_ws")
        if cfg.settings.pbp.nba_api.enabled:
            expected.add("nba")
        if cfg.settings.pbp.kalshi_live.enabled:
            expected.add("kalshi_live")
        health = HealthMonitor(
            cfg,
            self.stats,
            self.writers["health"],
            extra_checks=self._ws_checks,
            expected_sources=expected,
        )
        self._components += [odds, nba, klive, health]

        tasks = [
            asyncio.create_task(self.discovery_loop(rest), name="discovery"),
            asyncio.create_task(self.housekeeping(), name="housekeeping"),
            asyncio.create_task(health.run(), name="health"),
        ]
        if self.ws is not None:
            tasks.append(asyncio.create_task(self.ws.run(), name="kalshi_ws"))
        if cfg.settings.odds.espn.enabled:
            tasks.append(asyncio.create_task(odds.run(), name="odds"))
        if cfg.settings.pbp.nba_api.enabled:
            tasks.append(asyncio.create_task(nba.run(), name="nba"))
        if cfg.settings.pbp.kalshi_live.enabled:
            tasks.append(asyncio.create_task(klive.run(), name="kalshi_live"))
        log.info("recorder running: %s", ", ".join(t.get_name() for t in tasks))
        try:
            stop_wait = asyncio.create_task(self._stop.wait())
            done, _ = await asyncio.wait([*tasks, stop_wait], return_when=asyncio.FIRST_COMPLETED)
            for t in done:
                if t is not stop_wait and t.exception() is not None:
                    log.error("task %s crashed", t.get_name(), exc_info=t.exception())
        finally:
            self.stop()
            for t in tasks:
                t.cancel()
            for t in tasks:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await t
            await rest.aclose()
            for w in self.writers.values():
                w.close()
            log.info("recorder stopped; spool published")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default="config/settings.yaml")
    ap.add_argument("--ws-env", choices=["prod", "demo"], default="prod")
    ap.add_argument("--no-ws", action="store_true", help="skip the Kalshi WebSocket")
    ap.add_argument("--log-level", default="INFO")
    args = ap.parse_args()
    logging.basicConfig(
        level=args.log_level, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    cfg = load_config(args.config)
    rec = Recorder(cfg, ws_env=args.ws_env, use_ws=not args.no_ws)

    async def runner():
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, rec.stop)
        await rec.run()

    asyncio.run(runner())
    sys.exit(rec.exit_code)


if __name__ == "__main__":
    main()
