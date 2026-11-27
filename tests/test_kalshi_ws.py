import asyncio
import json

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from knba.clients.kalshi import Signer
from knba.recorder.kalshi_ws import KalshiWsRecorder
from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter, iter_raw
from tests.fake_kalshi_ws import FakeKalshi

CHANNELS = ["orderbook_delta", "ticker", "trade", "market_lifecycle_v2"]


@pytest.fixture
def signer(tmp_path):
    key = ed25519.Ed25519PrivateKey.generate()
    p = tmp_path / "k.pem"
    p.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return Signer("test-key", p)


def _recorder(tmp_path, url, signer, stats, **kw):
    writer = RawWriter("kalshi_ws", tmp_path / "raw", tmp_path / "spool", fsync_interval_s=0)
    rec = KalshiWsRecorder(
        url=url,
        channels=CHANNELS,
        writer=writer,
        stats=stats,
        signer=signer,
        chunk=2,
        chunk_delay_s=0,
        backoff_initial_s=0.05,
        backoff_max_s=0.1,
        cmd_timeout_s=3,
        **kw,
    )
    return rec, writer


async def _until(pred, timeout=10.0):
    end = asyncio.get_running_loop().time() + timeout
    while not pred():
        if asyncio.get_running_loop().time() > end:
            raise AssertionError("condition not reached")
        await asyncio.sleep(0.02)


def _records(tmp_path, writer):
    writer.close()
    return list(iter_raw(sorted((tmp_path / "raw").rglob("*.gz"))))


async def test_gap_resync_and_forced_disconnect(tmp_path, signer):
    stats = Stats()
    async with FakeKalshi(gap_on_conn=1) as srv:
        rec, writer = _recorder(tmp_path, srv.url, signer, stats)
        await rec.update_markets(["M-A", "M-B", "M-C"])
        task = asyncio.create_task(rec.run())
        await _until(
            lambda: (
                srv.conns >= 2
                and rec.connected
                and len(srv.subscribed_markets[2].get("market_lifecycle_v2", ())) == 3
            )
        )
        rec.stop()
        await asyncio.wait_for(task, 5)

    assert all(h == "test-key" for h in srv.auth_headers)
    recs = _records(tmp_path, writer)
    events = [r["event"] for r in recs if r.get("kind") == "event"]
    assert events.count("connect") == 2
    assert "gap" in events and "resync_request" in events and "disconnect" in events
    gap = next(r for r in recs if r.get("event") == "gap")
    assert (gap["channel"], gap["expected"], gap["got"]) == (
        "orderbook_delta",
        5,
        6,
    )  # subscribed, 2 snaps, delta, [5 skipped]
    assert events.index("gap") < events.index("resync_request") < events.index("disconnect")
    sent = [json.loads(r["raw"]) for r in recs if r.get("kind") == "sent"]
    snaps = [c for c in sent if c["params"].get("action") == "get_snapshot"]
    assert sorted(t for c in snaps for t in c["params"]["market_tickers"]) == ["M-A", "M-B", "M-C"]
    # second connection resubscribed every market on every channel
    assert {ch: len(v) for ch, v in srv.subscribed_markets[2].items()} == dict.fromkeys(CHANNELS, 3)
    # frames are stored verbatim, with receive time and connection id; counters per connection
    frames = [r for r in recs if "n" in r]
    assert all(isinstance(r["recv_ns"], int) and r["conn"] for r in frames)
    assert len({r["conn"] for r in frames}) == 2
    for conn in {r["conn"] for r in frames}:
        ns = [r["n"] for r in frames if r["conn"] == conn]
        assert ns == list(range(1, len(ns) + 1))
    assert all(json.loads(r["raw"])["type"] for r in frames)
    recv = [r["recv_ns"] for r in recs]
    assert recv == sorted(recv)
    assert stats.counters["kalshi_ws.gaps.orderbook_delta"] == 1
    assert stats.counters["kalshi_ws.disconnects"] >= 1


async def test_new_markets_added_on_live_connection(tmp_path, signer):
    stats = Stats()
    async with FakeKalshi(gap_on_conn=None) as srv:
        rec, writer = _recorder(tmp_path, srv.url, signer, stats)
        await rec.update_markets(["M-A"])
        task = asyncio.create_task(rec.run())
        await _until(
            lambda: len(srv.subscribed_markets.get(1, {}).get("market_lifecycle_v2", ())) == 1
        )
        assert await rec.update_markets(["M-A", "M-B", "M-C"]) == 2
        await _until(lambda: srv.subscribed_markets[1]["orderbook_delta"] == {"M-A", "M-B", "M-C"})
        rec.stop()
        await asyncio.wait_for(task, 5)
    adds = [c for _, c in srv.commands if c["params"].get("action") == "add_markets"]
    assert adds, "later markets must use update_subscription/add_markets on the existing sid"
    assert srv.conns == 1
    writer.close()


async def test_too_fast_error_is_retried(tmp_path, signer):
    stats = Stats()
    async with FakeKalshi(gap_on_conn=None, too_fast_once=True) as srv:
        rec, writer = _recorder(tmp_path, srv.url, signer, stats)
        await rec.update_markets(["M-A"])
        task = asyncio.create_task(rec.run())
        await _until(lambda: "market_lifecycle_v2" in srv.subscribed_markets.get(1, {}))
        rec.stop()
        await asyncio.wait_for(task, 5)
    assert stats.counters["kalshi_ws.too_fast"] == 1
    assert srv.conns == 1
    writer.close()


async def test_auth_rejection_backs_off_without_crashing(tmp_path):
    stats = Stats()
    async with FakeKalshi(gap_on_conn=None) as srv:
        rec, writer = _recorder(tmp_path, srv.url, None, stats)  # no signer -> 401
        await rec.update_markets(["M-A"])
        task = asyncio.create_task(rec.run())
        await _until(lambda: stats.counters["kalshi_ws.disconnects"] >= 2)
        rec.stop()
        await asyncio.wait_for(task, 5)
    recs = _records(tmp_path, writer)
    disc = [r for r in recs if r.get("event") == "disconnect"]
    assert disc and "401" in disc[0]["reason"]
    assert srv.conns == 0
