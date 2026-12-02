"""Shadow broker: live file following, ordered merging, and an S2 run end to end from recorder
files to a settled ledger, including a resume from a checkpoint."""

from __future__ import annotations

import gzip
import json
import zlib
from pathlib import Path

from knba.broker.shadow import Shadow, report
from knba.data.live import GzTail, Merger, SourceFollower
from knba.recorder.writer import RawWriter
from tests.conftest import REPO

S = 1_000_000_000
H = 3600 * S
TIP = 1_796_428_800 * S  # 2026-12-05T00:00Z (an hour boundary)
GAME = "26DEC04LACGSW"
FAV = f"KXNBAGAME-{GAME}-GSW"
START = TIP - 12 * H  # 2026-12-04T12:00Z


def future() -> int:  # the test data is dated after the real clock
    return TIP + 100 * H


def _frame(t, n, obj):
    return {"recv_ns": t, "conn": "c1", "n": n, "raw": json.dumps(obj)}


def ws_records():
    t0 = TIP - 10 * H
    snap = {
        "type": "orderbook_snapshot",
        "sid": 1,
        "seq": 1,
        "msg": {
            "market_ticker": FAV,
            "market_id": "",
            "yes_dollars_fp": [["0.9300", "50.00"]],
            "no_dollars_fp": [["0.0400", "20.00"]],  # YES ask 96c
        },
    }
    trade = {
        "type": "trade",
        "sid": 3,
        "msg": {
            "trade_id": "tr1",
            "market_ticker": FAV,
            "yes_price_dollars": "0.9300",
            "no_price_dollars": "0.0700",
            "count_fp": "30.00",
            "taker_outcome_side": "no",  # sold YES into the bids at 93c: our 94c bid is ahead
            "is_block_trade": False,
        },
    }
    det = {
        "type": "market_lifecycle_v2",
        "sid": 4,
        "msg": {"event_type": "determined", "market_ticker": FAV, "result": "yes"},
    }
    recs = [_frame(t0, 1, snap)]
    # a quiet heartbeat-like delta every 20 min so hours roll over and files publish
    for i in range(1, 40):
        recs.append(
            _frame(
                t0 + i * 1200 * S,
                1 + i,
                {
                    "type": "orderbook_delta",
                    "sid": 1,
                    "seq": 1 + i,
                    "msg": {
                        "market_ticker": FAV,
                        "market_id": "",
                        "price_dollars": "0.0100",
                        "delta_fp": "1.00",
                        "side": "no",
                    },
                },
            )
        )
    recs.append(_frame(t0 + 60 * S, 100, trade))
    recs.append(_frame(TIP + 3 * H, 101, det))
    recs.sort(key=lambda r: r["recv_ns"])
    return [dict(r, n=i + 1) for i, r in enumerate(recs)]  # the recorder numbers frames in order


def milestone_record():
    body = [
        {
            "start_date": "2026-12-05T00:00:00Z",
            "related_event_tickers": [f"KXNBAGAME-{GAME}"],
            "details": {"status": "scheduled"},
        }
    ]
    return {
        "recv_ns": TIP - 72 * H,
        "resource": f"milestone:KXNBAGAME-{GAME}",
        "status": 200,
        "raw": json.dumps(body),
    }


def write_source(cfg, source, records, instance="i1"):
    w = RawWriter(source, cfg.path("raw"), cfg.path("spool"), instance=instance)
    for r in records:
        w.write(r)
    w.close()


def make_shadow(cfg, tmp_path: Path) -> Shadow:
    conf = {
        "dir": str(tmp_path / "shadow"),
        "start_hour": "20261204T12",
        "strategies": [str(REPO / "config" / "strategies" / "pregame_favorite.yaml")],
        "lag_s": 10,
        "checkpoint_every_s": 3600,
    }
    d = tmp_path / "shadow"
    d.mkdir(exist_ok=True)
    (d / "series.json").write_text(
        json.dumps({"KXNBAGAME": ["quadratic_with_maker_fees", "1"]})
    )  # no network in tests
    return Shadow(cfg, conf)


def ledger(tmp_path: Path) -> list[dict]:
    p = tmp_path / "shadow" / "pregame_favorite" / "ledger.jsonl"
    return [json.loads(x) for x in p.read_text().splitlines()]


# ---------------------------------------------------------------------- file following


def test_gztail_reads_a_growing_gzip_file(tmp_path):
    p = tmp_path / "x.jsonl.gz"
    fh = open(p, "wb")  # noqa: SIM115
    gz = gzip.GzipFile(fileobj=fh, mode="wb", mtime=0)
    gz.write(b'{"a":1}\n{"a":2}\n{"a":')
    gz.flush(zlib.Z_SYNC_FLUSH)
    fh.flush()
    t = GzTail(p)
    assert t.lines(10) == [b'{"a":1}\n', b'{"a":2}\n']  # the partial line waits
    gz.write(b"3}\n")
    gz.close()
    fh.close()
    assert t.lines(10) == [b'{"a":3}\n'] and t.eof


def test_follower_crosses_hours_and_resumes(cfg):
    recs = [{"recv_ns": START + i * 1800 * S, "i": i} for i in range(6)]  # 3 hourly files
    write_source(cfg, "odds", recs)
    f = SourceFollower("odds", cfg.path("raw"), cfg.path("spool"), "20261204T12")
    got, _ = f.read(4)
    assert [r["i"] for _, _, r in got] == [0, 1, 2, 3]
    key, idx, _ = got[-1]
    g = SourceFollower("odds", cfg.path("raw"), cfg.path("spool"), "20261204T12")
    g.cur, g.consumed = key, idx + 1
    rest, more = g.read(10)
    assert [r["i"] for _, _, r in rest] == [4, 5] and not more


def test_merger_orders_sources_by_receive_time(cfg):
    write_source(cfg, "kalshi_ws", [{"recv_ns": START + k * S, "s": "ws"} for k in (1, 4, 6)])
    write_source(cfg, "odds", [{"recv_ns": START + k * S, "s": "odds"} for k in (2, 3, 7)])
    fs = [
        SourceFollower(s, cfg.path("raw"), cfg.path("spool"), "20261204T12")
        for s in ("kalshi_ws", "odds")
    ]
    m = Merger(fs, lag_ns=10 * S, batch=2)  # small batches: each source holds the other back
    out = []
    for _ in range(10):
        out += [m.commit(*x) for x in m.poll(START + 100 * H)]
    assert [r["recv_ns"] - START for r in out] == [k * S for k in (1, 2, 3, 4, 6, 7)]
    assert m.late == 0


# ---------------------------------------------------------------------- end to end


def _setup(cfg):
    write_source(cfg, "kalshi_live", [milestone_record()])
    write_source(cfg, "kalshi_ws", ws_records())


def test_shadow_fills_and_settles_pregame_favorite(cfg, tmp_path):
    _setup(cfg)
    sh = make_shadow(cfg, tmp_path)
    st = sh.run(now_fn=future, until_ns=TIP + 5 * H)
    led = ledger(tmp_path)
    fills = [x for x in led if x["type"] == "fill"]
    settles = [x for x in led if x["type"] == "settle"]
    # S2 improved 93c to 94c inside the window and was ahead of the 93c trade: 30 contracts
    assert [(f["side"], f["price"], f["count"]) for f in fills] == [("yes", 9400, 3000)]
    (s,) = settles
    assert s["result"] == "yes" and s["net_micro"] == 30 * 60_000 - s["fees_micro"]
    assert {x["h_s"] for x in led if x["type"] == "markout"} == {60, 300}
    assert st["runners"][0].bt.ex.positions == {}  # settled and dropped
    r = report(tmp_path / "shadow")["pregame_favorite"]
    assert r["games_settled"] == 1 and r["contracts"] == 30.0
    status = json.loads((tmp_path / "shadow" / "status.json").read_text())
    assert status["places_orders"] is False


def test_shadow_resume_from_checkpoint_matches_a_single_run(cfg, tmp_path):
    _setup(cfg)
    single_dir = tmp_path / "single"
    single_dir.mkdir()
    make_shadow(cfg, single_dir).run(now_fn=future, until_ns=TIP + 5 * H)
    want = ledger(single_dir)

    two = tmp_path / "two"
    two.mkdir()
    make_shadow(cfg, two).run(
        now_fn=future, until_ns=TIP - 9 * H
    )  # stop after the fill, before settlement
    # a crash after the checkpoint leaves a stray ledger line: resume must drop it
    with open(two / "shadow" / "pregame_favorite" / "ledger.jsonl", "a") as f:
        f.write('{"type": "fill", "stray": true}\n')
    make_shadow(cfg, two).run(now_fn=future, until_ns=TIP + 5 * H)
    assert ledger(two) == want


def test_live_curator_drops_repeated_frames_in_constant_memory():
    from knba.data.live import LiveCurator

    c = LiveCurator()
    snap = json.loads(ws_records()[0]["raw"])
    for n in (1, 2, 2, 1, 3):
        c.process(_frame(START + n * S, n, snap))
    assert c.counts["dup_frames"] == 2 and len(c._seen_frames) == 1
