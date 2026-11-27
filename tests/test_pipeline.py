"""Recorder output -> curation, end to end against the fake Kalshi WebSocket."""

import asyncio

from knba.data.curate import curate_day
from knba.recorder.kalshi_ws import KalshiWsRecorder
from knba.recorder.stats import Stats
from knba.recorder.writer import RawWriter
from tests.fake_kalshi_ws import FakeKalshi
from tests.test_kalshi_ws import CHANNELS, _until, signer  # noqa: F401  (fixture)


async def test_recorded_stream_curates_with_gap_and_reconnect(cfg, signer):  # noqa: F811
    stats = Stats()
    async with FakeKalshi(gap_on_conn=1) as srv:
        w = RawWriter("kalshi_ws", cfg.path("raw"), cfg.path("spool"), fsync_interval_s=0)
        rec = KalshiWsRecorder(
            url=srv.url,
            channels=CHANNELS,
            writer=w,
            stats=stats,
            signer=signer,
            chunk=2,
            chunk_delay_s=0,
            backoff_initial_s=0.05,
            backoff_max_s=0.1,
            cmd_timeout_s=3,
        )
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
        w.close()

    day = sorted(p.name for p in (cfg.path("raw") / "kalshi_ws").iterdir())[0]
    s = curate_day(cfg, day)
    assert s["counts"]["invalidate.gap"] == 1
    assert s["counts"]["invalidate.connect"] == 2
    # conn1: 2 initial + 2 resync (server drops before M-C is added); conn2: 3 initial
    assert s["counts"]["msg.orderbook_snapshot"] == 7
    # after the reconnect snapshots every book is valid again; deltas were applied
    assert s["rows"]["book_events"] > 0 and s["counts"].get("bad.orderbook_delta", 0) == 0
