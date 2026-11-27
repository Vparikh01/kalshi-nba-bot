"""Recorder output -> curation, end to end against the fake Kalshi WebSocket."""

import asyncio
from datetime import date, timedelta

import polars as pl

from knba.data.curate import curate_day, load_seed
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
    # conn1 sends 2 initial + resync snapshots (M-C may or may not be added before the forced
    # drop: a legitimate race), conn2 sends 3 initial. So 7..9, never fewer.
    assert 7 <= s["counts"]["msg.orderbook_snapshot"] <= 9
    # after the reconnect snapshots every market's book is valid again; deltas were applied
    assert s["rows"]["book_events"] > 0 and s["counts"].get("bad.orderbook_delta", 0) == 0
    # Stopping the recorder writes close/disconnect events, which (correctly) leave every book
    # invalid at end of stream; all three must still be known, rebuilt from conn2's snapshots.
    books = load_seed(cfg, (date.fromisoformat(day) + timedelta(days=1)).isoformat())
    assert {m for m, b in books.items() if b.known} == {"M-A", "M-B", "M-C"}
    assert not any(b.valid for b in books.values())
    tob = pl.read_parquet(cfg.path("curated") / "kalshi" / "top_of_book" / f"date={day}.parquet")
    last = tob.group_by("market").agg(pl.col("valid").last())
    assert dict(last.iter_rows()) == {"M-A": True, "M-B": True, "M-C": True}
