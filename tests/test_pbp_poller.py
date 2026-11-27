import json
from datetime import UTC, datetime

import httpx

from knba.clients.kalshi import KalshiRest
from knba.clients.nba import LiveFetch, live_game_ids
from knba.recorder.pbp_poller import KalshiLivePoller, NbaApiPoller
from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter, iter_raw
from tests.conftest import FIXTURES

SB = {
    "scoreboard": {
        "gameDate": "2026-11-27",
        "games": [
            {"gameId": "0022600250", "gameStatus": 2},
            {"gameId": "0022600251", "gameStatus": 1},
            {"gameId": "0022600252", "gameStatus": 3},
        ],
    }
}


def _writer(tmp_path, source):
    return RawWriter(source, tmp_path / "raw", tmp_path / "spool", fsync_interval_s=0)


def _recs(tmp_path, w):
    w.close()
    return list(iter_raw(sorted((tmp_path / "raw").rglob("*.gz"))))


def test_live_game_ids():
    assert live_game_ids(SB) == ["0022600250"]
    assert live_game_ids({}) == []


async def test_nba_api_poller_records_scoreboard_and_live_pbp(cfg, tmp_path):
    pbp_calls = []

    def sb(timeout):
        return LiveFetch("https://cdn/sb", 200, json.dumps(SB))

    def pbp(gid, timeout):
        pbp_calls.append(gid)
        return LiveFetch(f"https://cdn/pbp/{gid}", 200, '{"game":{"actions":[]}}')

    w = _writer(tmp_path, "nba")
    p = NbaApiPoller(cfg.settings.pbp.nba_api, w, Stats(), fetch_scoreboard=sb, fetch_pbp=pbp)
    assert await p.poll_scoreboard() == ["0022600250"]
    for gid in p.live_games:
        await p.poll_pbp(gid)
    recs = _recs(tmp_path, w)
    assert pbp_calls == ["0022600250"]
    assert [r["resource"] for r in recs] == ["scoreboard", "pbp:0022600250"]


async def test_nba_api_403_is_recorded_with_status(cfg, tmp_path):
    def sb(timeout):
        return LiveFetch("https://cdn/sb", 403, "<HTML>Access Denied</HTML>")

    def boom(gid, timeout):
        raise ConnectionError("reset")

    w = _writer(tmp_path, "nba")
    stats = Stats()
    p = NbaApiPoller(cfg.settings.pbp.nba_api, w, stats, fetch_scoreboard=sb, fetch_pbp=boom)
    assert await p.poll_scoreboard() == []
    await p.poll_pbp("x")
    recs = _recs(tmp_path, w)
    assert recs[0]["status"] == 403 and "Access Denied" in recs[0]["raw"]
    assert recs[1]["kind"] == "error"
    assert stats.counters["nba.http_error"] == 1 and stats.counters["nba.errors"] == 1


async def test_kalshi_live_poller_maps_events_and_polls(cfg, tmp_path):
    ms = json.loads((FIXTURES / "milestones.json").read_text())
    nba_ms = ms["milestones"][0]
    live = json.loads((FIXTURES / "live_data_batch.json").read_text())
    live["live_datas"][0]["details"]["status"] = "inprogress"
    calls = []

    def handler(req: httpx.Request):
        calls.append(req.url.path)
        if req.url.path.endswith("/milestones"):
            et = req.url.params["related_event_ticker"]
            hit = et in nba_ms["related_event_tickers"]
            return httpx.Response(200, json={"milestones": [nba_ms] if hit else [], "cursor": ""})
        if req.url.path.endswith("/live_data/batch"):
            assert req.url.params["milestone_ids"] == nba_ms["id"]
            return httpx.Response(200, json=live)
        if req.url.path.endswith("/game_stats"):
            return httpx.Response(200, json={"pbp": []})
        return httpx.Response(404)

    events = set(nba_ms["related_event_tickers"][:3]) | {"KXNBAWINS-27-BOS"}
    start = datetime.fromisoformat(nba_ms["start_date"].replace("Z", "+00:00"))
    w = _writer(tmp_path, "kalshi_live")
    async with KalshiRest(
        "https://x.test/v2", max_rps=1000, transport=httpx.MockTransport(handler)
    ) as rest:
        p = KalshiLivePoller(
            cfg.settings.pbp.kalshi_live,
            rest,
            w,
            Stats(),
            nba_events=lambda: events,
            now=lambda: start.astimezone(UTC),
        )
        await p.refresh_milestones()
        n_ms_calls = sum(c.endswith("/milestones") for c in calls)
        assert n_ms_calls == 2, "one hit maps all related events; one miss for the futures event"
        await p.refresh_milestones()  # cached: no new calls
        assert sum(c.endswith("/milestones") for c in calls) == n_ms_calls
        assert await p.poll_live() == [nba_ms["id"]]
    recs = _recs(tmp_path, w)
    kinds = {r["resource"].split(":")[0] for r in recs}
    assert kinds == {"milestone", "live_data", "game_stats"}
