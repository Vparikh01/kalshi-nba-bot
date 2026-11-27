"""Kalshi WebSocket recorder (public market-data channels only).

Every received frame is written verbatim (``raw``) with a local receive timestamp
(``recv_ns``), the connection id (``conn``) and a per-connection frame counter (``n``).
Commands we send and connection events are written to the same stream with ``kind``.

Gap handling (docs/decisions.md D7): ``seq`` is checked per subscription. On a gap in
``orderbook_delta`` the recorder writes a ``gap`` event, then a ``resync_request`` event, and asks
for in-band snapshots of every subscribed market (``update_subscription``/``get_snapshot``).
Each snapshot replaces that market's book during curation. A reconnect starts a fresh
subscription, which sends initial snapshots.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import random
import time
import uuid
from collections.abc import Callable, Iterable
from urllib.parse import urlparse

import websockets
from websockets.asyncio.client import connect as ws_connect

from knba.clients.kalshi import Signer
from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter

log = logging.getLogger(__name__)

SOURCE = "kalshi_ws"
TYPE_TO_CHANNEL = {
    "orderbook_snapshot": "orderbook_delta",
    "orderbook_delta": "orderbook_delta",
    "ticker": "ticker",
    "trade": "trade",
    "market_lifecycle_v2": "market_lifecycle_v2",
    "event_lifecycle": "market_lifecycle_v2",
}
RESPONSE_TYPES = {"subscribed", "ok", "error", "orderbook_snapshot", "unsubscribed"}
ERR_TOO_FAST = 27
TERMINAL_ERRORS = {10, 25}


def chunks(items: list[str], n: int) -> Iterable[list[str]]:
    for i in range(0, len(items), n):
        yield items[i : i + n]


class CommandError(RuntimeError):
    pass


class KalshiWsRecorder:
    def __init__(
        self,
        *,
        url: str,
        channels: list[str],
        writer: RawWriter,
        stats: Stats,
        signer: Signer | None = None,
        chunk: int = 250,
        chunk_delay_s: float = 0.25,
        ping_interval_s: float = 20,
        backoff_initial_s: float = 1,
        backoff_max_s: float = 60,
        cmd_timeout_s: float = 15,
        connect: Callable = ws_connect,
        clock_ns: Callable[[], int] = time.time_ns,
    ) -> None:
        self.url = url
        self.channels = channels
        self.writer = writer
        self.stats = stats
        self.signer = signer
        self.chunk = chunk
        self.chunk_delay_s = chunk_delay_s
        self.ping_interval_s = ping_interval_s
        self.backoff_initial_s = backoff_initial_s
        self.backoff_max_s = backoff_max_s
        self.cmd_timeout_s = cmd_timeout_s
        self._connect = connect
        self._now = clock_ns

        self._markets: set[str] = set()
        self._markets_ready = asyncio.Event()
        self._stop = asyncio.Event()
        self._ws = None
        self._conn_id: str | None = None
        self._frame_n = 0
        self._cmd_id = 0
        self._pending: dict[int, asyncio.Future] = {}
        self._sid_by_channel: dict[str, int] = {}
        self._channel_by_sid: dict[int, str] = {}
        self._last_seq: dict[int, int] = {}
        self._sub_lock = asyncio.Lock()
        self._tasks: set[asyncio.Task] = set()

    # ------------------------------------------------------------------ public API
    @property
    def connected(self) -> bool:
        return self._ws is not None

    @property
    def markets(self) -> set[str]:
        return set(self._markets)

    async def update_markets(self, tickers: Iterable[str]) -> int:
        """Add newly discovered markets (subscribing them on the live connection)."""
        new = sorted(set(tickers) - self._markets)
        if not new:
            return 0
        self._markets.update(new)
        self._markets_ready.set()
        if self._ws is not None:
            async with self._sub_lock:
                if self._ws is not None:
                    await self._subscribe(new)
        self.stats.flags["kalshi_ws.markets"] = len(self._markets)
        return len(new)

    def stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        backoff = self.backoff_initial_s
        while not self._stop.is_set():
            await self._wait_or_stop(self._markets_ready.wait())
            if self._stop.is_set():
                break
            started = time.monotonic()
            try:
                await self._session()
                reason = "closed"
            except asyncio.CancelledError:
                raise
            except (OSError, TimeoutError, websockets.exceptions.WebSocketException) as e:
                reason = repr(e)[:300]
            except CommandError as e:
                reason = f"command error: {e}"[:300]
            self._event("disconnect", reason=reason)
            self.stats.inc(f"{SOURCE}.disconnects")
            if self._stop.is_set():
                break
            if time.monotonic() - started > 60:
                backoff = self.backoff_initial_s
            delay = backoff * (0.5 + random.random())
            log.warning("kalshi ws disconnected (%s); reconnecting in %.1fs", reason, delay)
            await self._wait_or_stop(asyncio.sleep(delay))
            backoff = min(backoff * 2, self.backoff_max_s)

    # ------------------------------------------------------------------ connection
    async def _wait_or_stop(self, aw) -> None:
        task = asyncio.ensure_future(aw)
        stopper = asyncio.ensure_future(self._stop.wait())
        _done, pending = await asyncio.wait({task, stopper}, return_when=asyncio.FIRST_COMPLETED)
        for p in pending:
            p.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await p

    async def _session(self) -> None:
        headers = self.signer.headers("GET", urlparse(self.url).path) if self.signer else {}
        self._conn_id = uuid.uuid4().hex[:12]
        self._frame_n = 0
        self._reset_subscription_state()
        async with self._connect(
            self.url,
            additional_headers=headers,
            ping_interval=self.ping_interval_s,
            ping_timeout=self.ping_interval_s,
            max_size=None,
            open_timeout=20,
            close_timeout=5,
        ) as ws:
            self._ws = ws
            self.stats.inc(f"{SOURCE}.connects")
            self.stats.flags["kalshi_ws.connected"] = True
            self._event("connect", url=self.url, markets=len(self._markets))
            reader = asyncio.create_task(self._read(ws))
            reader.add_done_callback(lambda _t: self._fail_pending("connection closed"))
            stopper = asyncio.create_task(self._stop.wait())
            try:
                async with self._sub_lock:
                    await self._subscribe(sorted(self._markets))
                done, _ = await asyncio.wait({reader, stopper}, return_when=asyncio.FIRST_COMPLETED)
                if reader in done:
                    reader.result()  # propagate ConnectionClosed etc.
            finally:
                stopper.cancel()
                reader.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await reader
                self._ws = None
                self.stats.flags["kalshi_ws.connected"] = False
                self._fail_pending("connection closed")
                for t in list(self._tasks):
                    t.cancel()
                if ws.close_code is not None:
                    self._event("close", code=ws.close_code, reason=ws.close_reason)

    def _fail_pending(self, why: str) -> None:
        for fut in self._pending.values():
            if not fut.done():
                fut.set_exception(CommandError(why))
        self._pending.clear()

    def _reset_subscription_state(self) -> None:
        self._sid_by_channel.clear()
        self._channel_by_sid.clear()
        self._last_seq.clear()

    async def _read(self, ws) -> None:
        async for frame in ws:
            recv_ns = self._now()
            text = frame if isinstance(frame, str) else frame.decode("utf-8", "replace")
            self._frame_n += 1
            self.writer.write(
                {"recv_ns": recv_ns, "conn": self._conn_id, "n": self._frame_n, "raw": text}
            )
            self.stats.touch(SOURCE, recv_ns)
            try:
                msg = json.loads(text)
            except json.JSONDecodeError:
                self.stats.inc(f"{SOURCE}.bad_json")
                continue
            self._handle(msg)

    # ------------------------------------------------------------------ message handling
    def _handle(self, msg: dict) -> None:
        mtype = msg.get("type", "?")
        self.stats.inc(f"{SOURCE}.msg.{mtype}")
        cid = msg.get("id")
        if mtype == "subscribed":
            body = msg.get("msg") or {}
            ch, sid = body.get("channel"), body.get("sid", msg.get("sid"))
            if ch and sid is not None:
                self._sid_by_channel[ch] = sid
                self._channel_by_sid[sid] = ch
        if cid is not None and cid in self._pending and mtype in RESPONSE_TYPES:
            fut = self._pending.pop(cid)
            if not fut.done():
                fut.set_result(msg)
        sid, seq = msg.get("sid"), msg.get("seq")
        if isinstance(sid, int) and isinstance(seq, int):
            self._check_seq(sid, seq, mtype)
        if mtype == "error" and cid is None:
            code = (msg.get("msg") or {}).get("code")
            if code in TERMINAL_ERRORS and isinstance(sid, int):
                ch = self._channel_by_sid.pop(sid, None)
                self._event("terminal_error", sid=sid, code=code, channel=ch)
                if ch:
                    self._sid_by_channel.pop(ch, None)
                    self._last_seq.pop(sid, None)
                    self._spawn(self._resubscribe_channel(ch))
        if mtype == "unsubscribed" and isinstance(sid, int):
            self._last_seq.pop(sid, None)

    def _check_seq(self, sid: int, seq: int, mtype: str) -> None:
        last = self._last_seq.get(sid)
        self._last_seq[sid] = seq
        if last is None or seq == last + 1:
            return
        ch = self._channel_by_sid.get(sid) or TYPE_TO_CHANNEL.get(mtype, "?")
        self.stats.inc(f"{SOURCE}.gaps.{ch}")
        self._event("gap", sid=sid, channel=ch, expected=last + 1, got=seq)
        if ch == "orderbook_delta":
            self._spawn(self._resync_books(sid))

    def _spawn(self, coro) -> None:
        t = asyncio.create_task(coro)
        self._tasks.add(t)
        t.add_done_callback(self._tasks.discard)

    async def _resync_books(self, sid: int) -> None:
        tickers = sorted(self._markets)
        self.stats.inc(f"{SOURCE}.resyncs")
        self._event("resync_request", sid=sid, markets=len(tickers))
        try:
            for part in chunks(tickers, self.chunk):
                await self._command(
                    "update_subscription",
                    {"sid": sid, "action": "get_snapshot", "market_tickers": part},
                )
                await asyncio.sleep(self.chunk_delay_s)
        except CommandError as e:
            log.warning("resync failed: %s", e)

    async def _resubscribe_channel(self, channel: str) -> None:
        async with self._sub_lock:
            for part in chunks(sorted(self._markets), self.chunk):
                await self._subscribe_chunk(channel, part)
                await asyncio.sleep(self.chunk_delay_s)

    # ------------------------------------------------------------------ commands
    async def _subscribe(self, tickers: list[str]) -> None:
        if not tickers:
            return
        for ch in self.channels:
            for part in chunks(tickers, self.chunk):
                await self._subscribe_chunk(ch, part)
                await asyncio.sleep(self.chunk_delay_s)

    async def _subscribe_chunk(self, channel: str, tickers: list[str]) -> None:
        sid = self._sid_by_channel.get(channel)
        if sid is None:
            resp = await self._command(
                "subscribe", {"channels": [channel], "market_tickers": tickers}
            )
        else:
            resp = await self._command(
                "update_subscription",
                {"sid": sid, "action": "add_markets", "market_tickers": tickers},
            )
        if resp.get("type") == "error":
            self.stats.inc(f"{SOURCE}.subscribe_errors")
            self._event("subscribe_error", channel=channel, error=resp.get("msg"))

    async def _command(self, cmd: str, params: dict, *, retries: int = 6) -> dict:
        delay = 0.5
        for _ in range(retries):
            ws = self._ws
            if ws is None:
                raise CommandError("not connected")
            self._cmd_id += 1
            cid = self._cmd_id
            text = json.dumps({"id": cid, "cmd": cmd, "params": params}, separators=(",", ":"))
            fut: asyncio.Future = asyncio.get_running_loop().create_future()
            self._pending[cid] = fut
            self.writer.write(
                {"recv_ns": self._now(), "conn": self._conn_id, "kind": "sent", "raw": text}
            )
            await ws.send(text)
            try:
                resp = await asyncio.wait_for(fut, self.cmd_timeout_s)
            except TimeoutError:
                self._pending.pop(cid, None)
                self.stats.inc(f"{SOURCE}.cmd_timeouts")
                raise CommandError(f"{cmd} timed out") from None
            code = (resp.get("msg") or {}).get("code") if resp.get("type") == "error" else None
            if code == ERR_TOO_FAST:
                self.stats.inc(f"{SOURCE}.too_fast")
                await asyncio.sleep(delay)
                delay = min(delay * 2, 10)
                continue
            return resp
        raise CommandError(f"{cmd} still rate-limited after {retries} tries")

    # ------------------------------------------------------------------ records
    def _event(self, name: str, **fields) -> None:
        self.writer.write(
            {
                "recv_ns": self._now(),
                "conn": self._conn_id,
                "kind": "event",
                "event": name,
                **fields,
            }
        )
