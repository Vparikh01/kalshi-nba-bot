import json

import httpx

from knba.config import Env, load_config
from knba.recorder.health import HealthMonitor, daily_summary, write_summary
from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter

T0 = 1_795_770_000 * 10**9  # 2026-11-27T09:00Z


def test_heartbeat_file_and_staleness(cfg):
    stats = Stats()
    stats.started_ns = T0
    stats.touch("kalshi_ws", T0)
    stats.inc("kalshi_ws.gaps.orderbook_delta", 2)
    mon = HealthMonitor(cfg, stats, expected_sources={"kalshi_ws", "odds"})
    probs = mon.problems(T0 + 2000 * 10**9)  # > 120s ws limit and > 1800s odds limit
    assert any(p.startswith("kalshi_ws stale") for p in probs)
    assert any(p.startswith("odds stale") for p in probs)
    assert not any(p.startswith("nba") for p in probs), "unexpected sources are not checked"
    hb = mon.heartbeat()
    on_disk = json.loads((cfg.path("state") / "heartbeat.json").read_text())
    assert on_disk["counters"]["kalshi_ws.gaps.orderbook_delta"] == 2
    assert hb["pid"] == on_disk["pid"]


def test_low_disk_and_budget_flags(cfg):
    stats = Stats()
    stats.flags["odds_api.budget_exhausted"] = True
    huge = cfg.settings.health.model_copy(update={"min_free_disk_gb": 1e9})
    mon = HealthMonitor(cfg, stats, expected_sources=set())
    mon.hcfg = huge
    probs = mon.problems()
    assert any("low disk" in p for p in probs)
    assert any("budget" in p for p in probs)


async def test_alert_posts_to_webhook_once_per_hour(cfg):
    posts = []

    def handler(req: httpx.Request):
        posts.append(json.loads(req.content))
        return httpx.Response(200)

    c = load_config(
        cfg.config_path, env=Env(_env_file=None, knba_alert_webhook="https://hook.test/x")
    )
    mon = HealthMonitor(c, Stats(), transport=httpx.MockTransport(handler))
    assert await mon.alert(["kalshi_ws stale for 200s"]) == ["kalshi_ws stale for 200s"]
    assert await mon.alert(["kalshi_ws stale for 260s"]) == []  # same condition, rate limited
    assert len(posts) == 1 and "kalshi_ws stale" in posts[0]["text"]


def test_daily_summary_counts(cfg):
    raw, spool = cfg.path("raw"), cfg.path("spool")
    ws = RawWriter("kalshi_ws", raw, spool, instance="a")
    for i, t in enumerate(["orderbook_snapshot", "orderbook_delta", "orderbook_delta", "trade"]):
        ws.write(
            {
                "recv_ns": T0 + i,
                "conn": "c1",
                "n": i + 1,
                "raw": json.dumps({"type": t, "sid": 1, "seq": i + 1}),
            }
        )
    ws.write(
        {
            "recv_ns": T0 + 9,
            "conn": "c1",
            "kind": "event",
            "event": "gap",
            "channel": "orderbook_delta",
            "expected": 3,
            "got": 5,
        }
    )
    ws.write({"recv_ns": T0 + 10, "conn": "c1", "kind": "event", "event": "connect"})
    ws.close()
    odds = RawWriter("odds", raw, spool, instance="a")
    odds.write({"recv_ns": T0, "resource": "espn_scoreboard", "status": 200, "raw": "{}"})
    odds.write({"recv_ns": T0 + 1, "resource": "espn_scoreboard", "status": 200, "unchanged": True})
    odds.write({"recv_ns": T0 + 2, "resource": "odds_api_h2h", "status": 401, "raw": "no"})
    odds.close()
    ledger = cfg.path("state") / "odds_ledger.jsonl"
    ledger.parent.mkdir(parents=True, exist_ok=True)
    ledger.write_text(json.dumps({"day": "2026-11-27", "cost": 1}) + "\n")

    s = daily_summary(cfg, "2026-11-27")
    k = s["sources"]["kalshi_ws"]
    assert k["messages_by_type"] == {"orderbook_delta": 2, "orderbook_snapshot": 1, "trade": 1}
    assert k["gaps_by_channel"] == {"orderbook_delta": 1}
    assert k["events"]["connect"] == 1 and k["connections"] == 1
    assert s["sources"]["odds"]["polls"] == {
        "espn_scoreboard": {"changed": 1, "unchanged": 1},
        "odds_api_h2h": {"http_401": 1},
    }
    assert s["odds_api_credits"] == 1
    md = write_summary(cfg, "2026-11-27")
    assert "kalshi_ws" in md.read_text()
