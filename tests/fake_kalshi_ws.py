"""A small scriptable stand-in for the Kalshi WebSocket, for tests."""

from __future__ import annotations

import asyncio
import json

from websockets.asyncio.server import serve


class FakeKalshi:
    def __init__(
        self,
        *,
        gap_on_conn: int | None = 1,
        drop_after_resync: bool = True,
        too_fast_once: bool = False,
        require_auth: bool = True,
    ) -> None:
        self.gap_on_conn = gap_on_conn
        self.drop_after_resync = drop_after_resync
        self.too_fast_once = too_fast_once
        self.require_auth = require_auth
        self.conns = 0
        self.commands: list[tuple[int, dict]] = []
        self.auth_headers: list[str | None] = []
        self.subscribed_markets: dict[int, dict[str, set[str]]] = {}
        self._server = None
        self.port = None

    async def __aenter__(self):
        self._server = await serve(self._handler, "127.0.0.1", 0, process_request=self._auth)
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *exc):
        self._server.close()
        await self._server.wait_closed()

    @property
    def url(self) -> str:
        return f"ws://127.0.0.1:{self.port}/trade-api/ws/v2"

    def _auth(self, connection, request):
        key = request.headers.get("KALSHI-ACCESS-KEY")
        self.auth_headers.append(key)
        if self.require_auth and not key:
            return connection.respond(401, '{"code":"token_authentication_failure"}')
        return None

    async def _handler(self, ws):
        self.conns += 1
        conn = self.conns
        seq = {1: 0, 2: 0}
        subs: dict[str, set[str]] = {}
        self.subscribed_markets[conn] = subs
        sids = {"orderbook_delta": 1, "ticker": 2, "trade": 3, "market_lifecycle_v2": 4}

        async def send(obj):
            sid = obj.get("sid")
            if sid in seq and obj.get("type") != "ticker":
                seq[sid] += 1
                obj["seq"] = seq[sid]
            await ws.send(json.dumps(obj))

        def snap(t, cid=None):
            m = {
                "type": "orderbook_snapshot",
                "sid": 1,
                "msg": {
                    "market_ticker": t,
                    "market_id": "",
                    "clock": 10,
                    "yes_dollars_fp": [["0.4000", "10.00"]],
                    "no_dollars_fp": [["0.5800", "5.00"]],
                },
            }
            if cid is not None:
                m["id"] = cid
            return m

        too_fast_sent = False
        async for raw in ws:
            cmd = json.loads(raw)
            self.commands.append((conn, cmd))
            p = cmd["params"]
            if self.too_fast_once and not too_fast_sent and cmd["cmd"] == "subscribe":
                too_fast_sent = True
                await ws.send(
                    json.dumps(
                        {
                            "id": cmd["id"],
                            "type": "error",
                            "msg": {"code": 27, "msg": "Too many requests"},
                        }
                    )
                )
                continue
            if cmd["cmd"] == "subscribe":
                ch = p["channels"][0]
                subs.setdefault(ch, set()).update(p["market_tickers"])
                await send(
                    {
                        "id": cmd["id"],
                        "type": "subscribed",
                        "sid": sids[ch],
                        "msg": {"channel": ch, "sid": sids[ch]},
                    }
                )
                if ch == "orderbook_delta":
                    for t in p["market_tickers"]:
                        await send(snap(t))
                    if conn == self.gap_on_conn:
                        t = p["market_tickers"][0]
                        await send(
                            {
                                "type": "orderbook_delta",
                                "sid": 1,
                                "msg": {
                                    "market_ticker": t,
                                    "market_id": "",
                                    "clock": 11,
                                    "price_dollars": "0.4000",
                                    "delta_fp": "-2.00",
                                    "side": "yes",
                                },
                            }
                        )
                        seq[1] += 1  # skip one -> gap
                        await send(
                            {
                                "type": "orderbook_delta",
                                "sid": 1,
                                "msg": {
                                    "market_ticker": t,
                                    "market_id": "",
                                    "clock": 13,
                                    "price_dollars": "0.4100",
                                    "delta_fp": "3.00",
                                    "side": "yes",
                                },
                            }
                        )
            elif cmd["cmd"] == "update_subscription":
                if p["action"] == "add_markets":
                    ch = {v: k for k, v in sids.items()}[p["sid"]]
                    subs.setdefault(ch, set()).update(p["market_tickers"])
                    await send(
                        {
                            "id": cmd["id"],
                            "type": "ok",
                            "sid": p["sid"],
                            "msg": {"market_tickers": p["market_tickers"]},
                        }
                    )
                    if ch == "orderbook_delta":
                        for t in p["market_tickers"]:
                            await send(snap(t))
                elif p["action"] == "get_snapshot":
                    for t in p["market_tickers"]:
                        await send(snap(t, cmd["id"]))
                    if self.drop_after_resync and conn == self.gap_on_conn:
                        await asyncio.sleep(0.05)
                        await ws.close(1011, "forced disconnect for test")
                        return
