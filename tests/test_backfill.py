import json

import httpx
import polars as pl

from knba.clients.kalshi import KalshiRest
from knba.data.backfill import Backfill, trade_row
from tests.conftest import FIXTURES

SERIES = json.loads((FIXTURES / "series_basketball.json").read_text())


def _trade(tid, ticker, price="0.4000", count="10.00", side="yes"):
    no = f"{1 - float(price):.4f}"
    return {
        "trade_id": tid,
        "ticker": ticker,
        "created_time": "2026-03-20T02:00:00Z",
        "yes_price_dollars": price,
        "no_price_dollars": no,
        "count_fp": count,
        "taker_outcome_side": side,
        "taker_book_side": "bid",
        "is_block_trade": False,
    }


def _mkt(ticker, event, result="yes"):
    return {
        "ticker": ticker,
        "event_ticker": event,
        "status": "finalized",
        "result": result,
        "close_time": "2026-03-20T03:30:00Z",
        "volume_fp": "20.00",
    }


class Api:
    def __init__(self):
        self.calls = []

    def __call__(self, req: httpx.Request):
        p, q = req.url.path, req.url.params
        self.calls.append(p)
        if p.endswith("/series"):
            return httpx.Response(200, json=SERIES)
        if p.endswith("/events"):
            comp = "Pro Basketball (M)" if "SUMMER" not in q["series_ticker"] else "Summer"
            return httpx.Response(
                200, json={"events": [{"product_metadata": {"competition": comp}}]}
            )
        if p.endswith("/historical/markets"):
            if q["series_ticker"] != "KXNBAGAME":
                return httpx.Response(200, json={"markets": []})
            return httpx.Response(
                200,
                json={
                    "markets": [
                        _mkt("G-26MAR19MILUTA-UTA", "KXNBAGAME-26MAR19MILUTA"),
                        _mkt("G-26MAR19MILUTA-MIL", "KXNBAGAME-26MAR19MILUTA", "no"),
                        _mkt("G-VOID", "KXNBAGAME-26MAR19MILUTA", ""),
                    ]
                },
            )
        if p.endswith("/markets"):
            if q["series_ticker"] != "KXNBAGAME":
                return httpx.Response(200, json={"markets": []})
            return httpx.Response(
                200, json={"markets": [_mkt("G-26NOV25PHXHOU-HOU", "KXNBAGAME-26NOV25PHXHOU")]}
            )
        if p.endswith("/historical/trades"):
            t = q["ticker"]
            if q.get("cursor") is None:
                return httpx.Response(200, json={"trades": [_trade("a", t)], "cursor": "c2"})
            return httpx.Response(200, json={"trades": [_trade("b", t, "0.4100", "1.50", "no")]})
        if p.endswith("/markets/trades"):
            return httpx.Response(200, json={"trades": [_trade("z", q["ticker"])]})
        if p.endswith("/milestones"):
            et = q["related_event_ticker"]
            return httpx.Response(
                200,
                json={
                    "milestones": [
                        {
                            "id": "ms-" + et,
                            "type": "basketball_game",
                            "start_date": "2026-03-20T01:00:00Z",
                            "related_event_tickers": [et, et.replace("KXNBAGAME", "KXNBASPREAD")],
                        }
                    ]
                },
            )
        return httpx.Response(404)


def test_trade_row_units():
    r = trade_row(_trade("x", "T", "0.0100", "1.25", "no"), "historical")
    assert (r["yes_price"], r["no_price"], r["count"], r["taker_outcome_side"]) == (
        100,
        9900,
        125,
        "no",
    )


async def test_select_series_by_scope_and_competition(cfg):
    async with KalshiRest(
        "https://x.test/v2", max_rps=1000, transport=httpx.MockTransport(Api())
    ) as rest:
        got = await Backfill(cfg, rest).select_series()
    assert got == ["KXNBAGAME", "KXNBASPREAD"]  # 1H total has another scope; summer excluded


async def test_run_series_resumable_and_both_sources(cfg):
    api = Api()
    async with KalshiRest(
        "https://x.test/v2", max_rps=1000, transport=httpx.MockTransport(api)
    ) as rest:
        bf = Backfill(cfg, rest)
        await bf.run_series("KXNBAGAME")
        assert bf.stats["markets"] == 3  # void market skipped
        root = cfg.path("external") / "kalshi_hist"
        t = pl.read_parquet(root / "trades" / "KXNBAGAME" / "G-26MAR19MILUTA-UTA.parquet")
        assert t["trade_id"].to_list() == ["a", "b"] and t["count"].to_list() == [1000, 150]
        live = pl.read_parquet(root / "trades" / "KXNBAGAME" / "G-26NOV25PHXHOU-HOU.parquet")
        assert live["source"].to_list() == ["live"]
        n_trade_calls = sum(c.endswith("trades") for c in api.calls)
        await bf.run_series("KXNBAGAME")  # second run: every market file already exists
        assert sum(c.endswith("trades") for c in api.calls) == n_trade_calls
        assert bf.stats["markets_skipped"] == 3
        await bf.run_games(["KXNBAGAME"])
    games = pl.read_parquet(root / "games.parquet")
    assert set(games["event_ticker"]) >= {"KXNBAGAME-26MAR19MILUTA", "KXNBASPREAD-26MAR19MILUTA"}
