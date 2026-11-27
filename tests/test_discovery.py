import json

import httpx
import pytest

from knba.clients.kalshi import KalshiRest
from knba.recorder.discovery import MetadataDiff, discover, event_matches, filter_series
from tests.conftest import FIXTURES


def _load(name):
    return json.loads((FIXTURES / name).read_text())


def _handler(events_by_series):
    def handler(req: httpx.Request):
        if req.url.path.endswith("/series"):
            assert req.url.params["category"] == "Sports"
            return httpx.Response(200, json=_load("series_basketball.json"))
        if req.url.path.endswith("/events"):
            s = req.url.params["series_ticker"]
            return httpx.Response(200, json=events_by_series.get(s, {"events": [], "cursor": ""}))
        return httpx.Response(404)

    return handler


def test_filter_series_excludes_wnba_and_college(cfg):
    got = {
        s["ticker"]
        for s in filter_series(_load("series_basketball.json")["series"], cfg.settings.discovery)
    }
    assert "KXNBAGAME" in got and "KXNBASPREAD" in got
    assert not {"KXWNBASERIES", "KXNCAAWBGAME"} & got


def test_event_competition_is_authoritative(cfg):
    ev = _load("events_kxnbagame.json")["events"][0]
    d = cfg.settings.discovery
    assert event_matches(ev, {}, d)
    wnba = dict(ev, product_metadata={"competition": "Pro Basketball (W)"})
    assert not event_matches(wnba, {}, d)


def test_scopes_include_narrows(cfg):
    ev = _load("events_kxnbagame.json")["events"][0]
    d = cfg.settings.discovery.model_copy(update={"scopes_include": ["Futures"]})
    assert not event_matches(ev, {}, d)


async def test_discover_end_to_end(cfg):
    events = _load("events_kxnbagame.json")
    summer = {
        "events": [
            dict(
                events["events"][0],
                event_ticker="X-SUMMER",
                product_metadata={"competition": "Summer League"},
            )
        ],
        "cursor": "",
    }
    handler = _handler({"KXNBAGAME": events, "KXNBASUMMERSPREAD": summer})
    async with KalshiRest(
        "https://x.test/v2", max_rps=1000, transport=httpx.MockTransport(handler)
    ) as rest:
        res = await discover(rest, cfg.settings.discovery)
    tickers = set(res.markets)
    expected = {m["ticker"] for e in events["events"] for m in e["markets"]}
    assert tickers == expected
    assert all(m.series_ticker == "KXNBAGAME" for m in res.markets.values())
    assert res.series_meta["KXNBAGAME"]["fee_type"] == "quadratic_with_maker_fees"
    assert res.errors == 0


async def test_discover_survives_series_errors(cfg):
    def handler(req):
        if req.url.path.endswith("/series"):
            return httpx.Response(200, json=_load("series_basketball.json"))
        return httpx.Response(400, json={"error": "bad"})

    async with KalshiRest(
        "https://x.test/v2", max_rps=1000, transport=httpx.MockTransport(handler)
    ) as rest:
        res = await discover(rest, cfg.settings.discovery)
    assert res.markets == {} and res.errors == res.candidate_series > 0


async def test_metadata_diff_only_emits_changes(cfg):
    events = _load("events_kxnbagame.json")
    async with KalshiRest(
        "https://x.test/v2",
        max_rps=1000,
        transport=httpx.MockTransport(_handler({"KXNBAGAME": events})),
    ) as rest:
        res = await discover(rest, cfg.settings.discovery)
    diff = MetadataDiff()
    first = diff.records(res, 1, "prod")
    kinds = [r["kind"] for r in first]
    assert kinds.count("market") == len(res.markets) and kinds[-1] == "sweep"
    second = diff.records(res, 2, "prod")
    assert [r["kind"] for r in second] == ["sweep"]
    t = next(iter(res.market_meta))
    res.market_meta[t] = dict(res.market_meta[t], status="closed")
    third = diff.records(res, 3, "prod")
    assert [r["kind"] for r in third] == ["market", "sweep"]


@pytest.mark.network
async def test_network_discovery_prod(cfg):
    async with KalshiRest.from_config(cfg, "prod") as rest:
        res = await discover(rest, cfg.settings.discovery)
    assert res.markets, "expected open NBA markets on production"
    assert all(
        e["product_metadata"]["competition"] == "Pro Basketball (M)" for e in res.events.values()
    )
