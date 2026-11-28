"""Historical NBA play-by-play pull from stats.nba.com via ``nba_api`` (M3 win-probability data).

Layout under ``<out>`` (default ``data/external/nba_pbp``)::

    gamelog/<season>.parquet        LeagueGameLog, one row per team-game (regular season)
    pbp/<season>/<game_id>.json.gz  PlayByPlayV3 raw response, one file per game

Resumable: a game whose file exists is skipped; files are written to a temp name and renamed.
Polite: at most one request per ``min_interval_s`` (default 1.0s), exponential backoff on errors,
nba_api's own default headers (no extra spoofing). If ``max_consecutive_failures`` games fail in a
row the pull stops (likely blocked) and exits non-zero instead of retrying harder.

    make pull-pbp   # 2020-21 game log only; play-by-play for 2021-22 .. 2024-25
"""

from __future__ import annotations

import argparse
import gzip
import json
import logging
import os
import sys
import time
from collections.abc import Callable
from pathlib import Path

import polars as pl

from knba.config import load_config

log = logging.getLogger("knba.nba_history")


class BlockedError(RuntimeError):
    """Too many consecutive failures; stats.nba.com is probably refusing us."""


class Throttle:
    def __init__(
        self,
        min_interval_s: float,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.min_interval_s = min_interval_s
        self._clock = clock
        self._sleep = sleep
        self._last: float | None = None

    def wait(self) -> None:
        now = self._clock()
        if self._last is not None:
            gap = self.min_interval_s - (now - self._last)
            if gap > 0:
                self._sleep(gap)
                now = self._clock()
        self._last = now


def with_retries(
    fn: Callable[[], object],
    *,
    attempts: int,
    backoff_s: float,
    sleep: Callable[[float], None] = time.sleep,
) -> object:
    """Call ``fn``; on exception sleep backoff_s * 3**i and retry, up to ``attempts`` calls."""
    for i in range(attempts):
        try:
            return fn()
        except Exception as e:
            if i == attempts - 1:
                raise
            wait = backoff_s * (3**i)
            log.warning(
                "attempt %d failed (%s: %s); retry in %.0fs", i + 1, type(e).__name__, e, wait
            )
            sleep(wait)
    raise AssertionError("unreachable")


def _atomic_write(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(data)
    os.replace(tmp, path)


def pbp_path(out: Path, season: str, game_id: str) -> Path:
    return out / "pbp" / season / f"{game_id}.json.gz"


def fetch_gamelog(season: str, timeout: float) -> pl.DataFrame:
    from nba_api.stats.endpoints import leaguegamelog

    ep = leaguegamelog.LeagueGameLog(
        season=season, season_type_all_star="Regular Season", timeout=timeout
    )
    d = ep.get_dict()["resultSets"][0]
    return pl.DataFrame(d["rowSet"], schema=d["headers"], orient="row", infer_schema_length=None)


def fetch_pbp(game_id: str, timeout: float) -> dict:
    from nba_api.stats.endpoints import playbyplayv3

    return playbyplayv3.PlayByPlayV3(game_id=game_id, timeout=timeout).get_dict()


def pull(
    seasons: list[str],
    out: Path,
    *,
    min_interval_s: float = 1.0,
    timeout: float = 30,
    attempts: int = 4,
    backoff_s: float = 10,
    max_consecutive_failures: int = 5,
    pbp_seasons: list[str] | None = None,
    fetch_gamelog_fn: Callable[[str, float], pl.DataFrame] = fetch_gamelog,
    fetch_pbp_fn: Callable[[str, float], dict] = fetch_pbp,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, int]:
    """Pull game logs for ``seasons`` and PBP for ``pbp_seasons`` (default: all)."""
    if "data/raw" in str(out.resolve()):
        raise ValueError("never write under data/raw (CLAUDE.md)")
    throttle = Throttle(min_interval_s, sleep=sleep)
    pbp_seasons = seasons if pbp_seasons is None else pbp_seasons
    stats = {"games": 0, "fetched": 0, "skipped": 0, "failed": 0}
    for season in seasons:
        gl_path = out / "gamelog" / f"{season}.parquet"
        if gl_path.exists():
            gl = pl.read_parquet(gl_path)
        else:
            throttle.wait()
            gl = with_retries(
                lambda s=season: fetch_gamelog_fn(s, timeout),
                attempts=attempts,
                backoff_s=backoff_s,
                sleep=sleep,
            )
            gl_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = gl_path.with_name(gl_path.name + ".tmp")
            gl.write_parquet(tmp)
            os.replace(tmp, gl_path)
            log.info("%s: game log %d team-rows", season, gl.height)
        if season not in pbp_seasons:
            continue
        game_ids = sorted(set(gl["GAME_ID"].to_list()))
        consecutive = 0
        for n, gid in enumerate(game_ids):
            stats["games"] += 1
            path = pbp_path(out, season, gid)
            if path.exists():
                stats["skipped"] += 1
                continue

            def once(g: str = gid) -> dict:
                throttle.wait()
                return fetch_pbp_fn(g, timeout)

            try:
                data = with_retries(once, attempts=attempts, backoff_s=backoff_s, sleep=sleep)
            except Exception as e:
                stats["failed"] += 1
                consecutive += 1
                log.error("%s %s failed: %s", season, gid, e)
                if consecutive >= max_consecutive_failures:
                    raise BlockedError(f"{consecutive} failures in a row, last {gid}: {e}") from e
                continue
            consecutive = 0
            _atomic_write(path, gzip.compress(json.dumps(data).encode(), compresslevel=6))
            stats["fetched"] += 1
            if n % 50 == 0:
                log.info("%s: %d/%d games (%s)", season, n + 1, len(game_ids), stats)
    return stats


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--seasons", nargs="+", required=True)
    ap.add_argument(
        "--gamelog-only",
        nargs="*",
        default=[],
        help="seasons to pull only the game log for (team priors)",
    )
    ap.add_argument("--out", type=Path, default=None, help="default: paths.external/nba_pbp")
    ap.add_argument("--config", default="config/settings.yaml")
    ap.add_argument("--min-interval", type=float, default=1.0)
    args = ap.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    out = args.out or load_config(args.config).path("external") / "nba_pbp"
    seasons = list(dict.fromkeys([*args.gamelog_only, *args.seasons]))
    try:
        stats = pull(seasons, out, min_interval_s=args.min_interval, pbp_seasons=args.seasons)
    except BlockedError as e:
        log.error("stopping: %s", e)
        return 3
    log.info("done: %s", stats)
    return 0


if __name__ == "__main__":
    sys.exit(main())
