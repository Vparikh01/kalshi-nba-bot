import json
from datetime import UTC, datetime, timedelta

import httpx

from knba.clients.odds import Game, odds_api_cost, parse_espn_games, redact_url
from knba.config import Env, load_config
from knba.recorder.odds_poller import OddsPoller, espn_interval
from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter, iter_raw
from tests.conftest import FIXTURES

ESPN = json.loads((FIXTURES / "espn_scoreboard.json").read_text())
NOW = datetime(2026, 11, 27, 20, 0, tzinfo=UTC)


def test_parse_espn_fixture():
    games = parse_espn_games(ESPN)
    assert games and all(g.state in {"pre", "in", "post"} for g in games)
    assert games[0].home and games[0].away and games[0].commence.tzinfo is not None


def test_redact_url():
    u = redact_url("https://api.the-odds-api.com/v4/sports/x/odds?apiKey=SECRET&regions=us")
    assert "SECRET" not in u and "regions=us" in u


def test_cost():
    assert odds_api_cost("h2h,spreads,totals", "us") == 3
    assert odds_api_cost("h2h", "us,uk") == 2


def test_interval_schedule(cfg):
    e = cfg.settings.odds.espn

    def g(state, hours):
        return Game("1", NOW + timedelta(hours=hours), state, "H", "A")

    assert espn_interval([g("in", -1)], NOW, e) == e.interval_live_s
    assert espn_interval([g("pre", 2)], NOW, e) == e.interval_near_s
    assert espn_interval([g("pre", 20)], NOW, e) == e.interval_idle_s
    assert espn_interval([], NOW, e) == e.interval_idle_s


def _poller(cfg_path, tmp_path, handler, key="SECRETKEY"):
    env = Env(_env_file=None, odds_api_key=key)
    cfg = load_config(cfg_path, env=env)
    w = RawWriter("odds", cfg.path("raw"), cfg.path("spool"), fsync_interval_s=0)
    p = OddsPoller(cfg, w, Stats(), transport=httpx.MockTransport(handler), now=lambda: NOW)
    return p, w, cfg


def _espn_live():
    d = json.loads(json.dumps(ESPN))
    d["events"][0]["status"]["type"]["state"] = "in"
    return d


async def test_espn_dedupes_unchanged_and_odds_api_budget(cfg, tmp_path):
    calls = {"oa": 0}

    def handler(req: httpx.Request):
        if "espn" in req.url.host:
            return httpx.Response(200, json=_espn_live())
        calls["oa"] += 1
        assert req.url.params["markets"] == "h2h"
        return httpx.Response(
            200,
            json=[],
            headers={
                "x-requests-last": "1",
                "x-requests-used": str(calls["oa"]),
                "x-requests-remaining": "499",
            },
        )

    p, w, c = _poller(cfg.config_path, tmp_path, handler)
    await p.poll_espn()
    await p.poll_espn()
    budget = c.settings.odds.odds_api.daily_credit_budget
    for _ in range(budget + 5):
        p._last_oa = 0.0  # ignore min interval for the test
        await p.poll_odds_api()
    w.close()
    assert calls["oa"] == budget, "must stop at the daily credit budget"
    assert p.ledger.used_on("2026-11-27") == budget
    assert p.stats.flags["odds_api.budget_exhausted"] is True
    recs = list(iter_raw(sorted(c.path("raw").rglob("*.gz"))))
    espn = [r for r in recs if r["resource"] == "espn_scoreboard"]
    assert "raw" in espn[0] and espn[1].get("unchanged") is True
    blob = (c.path("state") / "odds_ledger.jsonl").read_text() + json.dumps(recs)
    assert "SECRETKEY" not in blob, "API key must never be written"


async def test_odds_api_skipped_without_key_or_games(cfg, tmp_path):
    def handler(req):
        if "espn" in req.url.host:
            return httpx.Response(200, json={"events": []})
        raise AssertionError("odds api must not be called")

    p, w, _ = _poller(cfg.config_path, tmp_path, handler)
    await p.poll_espn()
    assert await p.poll_odds_api() is False  # no games near
    p2, w2, _ = _poller(cfg.config_path, tmp_path, handler, key=None)
    p2.games = parse_espn_games(_espn_live())
    assert p2.odds_api_allowed() == (False, "disabled")
    w.close()
    w2.close()


async def test_espn_error_is_recorded_not_raised(cfg, tmp_path):
    def handler(req):
        raise httpx.ConnectError("boom")

    p, w, _ = _poller(cfg.config_path, tmp_path, handler)
    assert await p.poll_espn() == []
    w.close()
    assert p.stats.counters["odds.errors"] == 1
