import gzip
import json

import polars as pl
import pytest

from knba.data import nba_history as nh


def _gamelog(season: str) -> pl.DataFrame:
    return pl.DataFrame({"GAME_ID": ["g1", "g1", "g2", "g2", "g3", "g3"], "SEASON": [season] * 6})


class FakeClock:
    def __init__(self):
        self.t = 0.0
        self.sleeps: list[float] = []

    def clock(self):
        return self.t

    def sleep(self, s):
        self.sleeps.append(s)
        self.t += s


def test_throttle_spaces_requests():
    c = FakeClock()
    th = nh.Throttle(1.0, clock=c.clock, sleep=c.sleep)
    th.wait()
    c.t += 0.3
    th.wait()
    assert c.sleeps == [pytest.approx(0.7)]


def test_retries_with_backoff_then_success():
    calls, sleeps = [], []

    def fn():
        calls.append(1)
        if len(calls) < 3:
            raise OSError("boom")
        return "ok"

    assert nh.with_retries(fn, attempts=4, backoff_s=10, sleep=sleeps.append) == "ok"
    assert sleeps == [10, 30]


def test_pull_is_resumable_and_one_file_per_game(tmp_path):
    fetched: list[str] = []

    def fetch_pbp(gid, timeout):
        fetched.append(gid)
        return {"game": {"gameId": gid, "actions": []}}

    kw = dict(fetch_gamelog_fn=lambda s, t: _gamelog(s), fetch_pbp_fn=fetch_pbp, sleep=lambda s: 0)
    stats = nh.pull(["2023-24"], tmp_path, **kw)
    assert stats["fetched"] == 3 and fetched == ["g1", "g2", "g3"]
    p = nh.pbp_path(tmp_path, "2023-24", "g2")
    assert json.loads(gzip.decompress(p.read_bytes()))["game"]["gameId"] == "g2"
    assert not list(tmp_path.rglob("*.tmp"))
    p.unlink()
    stats = nh.pull(["2023-24"], tmp_path, **kw)
    assert stats == {"games": 3, "fetched": 1, "skipped": 2, "failed": 0}
    assert fetched[-1] == "g2"


def test_pull_gamelog_only_seasons(tmp_path):
    def no_pbp(gid, timeout):
        raise AssertionError("should not fetch pbp")

    nh.pull(
        ["2020-21"],
        tmp_path,
        pbp_seasons=[],
        fetch_gamelog_fn=lambda s, t: _gamelog(s),
        fetch_pbp_fn=no_pbp,
        sleep=lambda s: 0,
    )
    assert (tmp_path / "gamelog" / "2020-21.parquet").exists()


def test_pull_stops_when_blocked(tmp_path):
    def fail(gid, timeout):
        raise ConnectionError("403")

    with pytest.raises(nh.BlockedError):
        nh.pull(
            ["2023-24"],
            tmp_path,
            attempts=2,
            max_consecutive_failures=2,
            fetch_gamelog_fn=lambda s, t: _gamelog(s),
            fetch_pbp_fn=fail,
            sleep=lambda s: 0,
        )


def test_pull_refuses_data_raw(tmp_path):
    with pytest.raises(ValueError):
        nh.pull(["2023-24"], tmp_path / "data" / "raw" / "x")
