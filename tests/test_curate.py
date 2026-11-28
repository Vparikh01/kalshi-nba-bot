import json

import polars as pl

from knba.data.curate import Book, Curator, curate_day, curate_espn
from knba.money import ONE_DOLLAR
from knba.recorder.writer import RawWriter
from tests.conftest import FIXTURES

MS = 1_000_000
T0 = 1_795_770_000 * 10**9  # 2026-11-27T09:00Z
M = "KXNBAGAME-26NOV27MIANYK-MIA"


class Feed:
    """Builds raw kalshi_ws records the way the recorder writes them."""

    def __init__(self, conn="c1"):
        self.conn, self.n, self.seq, self.t = conn, 0, 0, T0

    def _frame(self, obj, dt_ms=1):
        self.t += dt_ms * MS
        self.n += 1
        if obj.get("type") != "ticker":
            self.seq += 1
            obj["seq"] = self.seq
        return {"recv_ns": self.t, "conn": self.conn, "n": self.n, "raw": json.dumps(obj)}

    def snap(self, yes, no, market=M, **kw):
        msg = {
            "market_ticker": market,
            "market_id": "",
            "clock": 1,
            "yes_dollars_fp": yes,
            "no_dollars_fp": no,
        }
        return self._frame({"type": "orderbook_snapshot", "sid": 1, "msg": msg}, **kw)

    def delta(self, side, price, d, market=M, **kw):
        msg = {
            "market_ticker": market,
            "market_id": "",
            "clock": 2,
            "price_dollars": price,
            "delta_fp": d,
            "side": side,
            "ts_ms": 1,
        }
        return self._frame({"type": "orderbook_delta", "sid": 1, "msg": msg}, **kw)

    def ticker(self, bid, ask, market=M, **kw):
        msg = {
            "market_ticker": market,
            "market_id": "",
            "price_dollars": "0.4000",
            "yes_bid_dollars": bid,
            "yes_ask_dollars": ask,
            "volume_fp": "10.00",
            "open_interest_fp": "5.00",
            "yes_bid_size_fp": "1.00",
            "yes_ask_size_fp": "1.00",
            "ts_ms": 0,
        }
        return self._frame({"type": "ticker", "sid": 2, "msg": msg}, **kw)

    def trade(self, tid="t1", **kw):
        msg = {
            "trade_id": tid,
            "market_ticker": M,
            "yes_price_dollars": "0.4000",
            "no_price_dollars": "0.6000",
            "count_fp": "46.00",
            "taker_side": "yes",
            "taker_outcome_side": "yes",
            "taker_book_side": "bid",
            "is_block_trade": False,
            "ts_ms": 5,
        }
        return self._frame({"type": "trade", "sid": 3, "msg": msg}, **kw)

    def event(self, name, **fields):
        self.t += MS
        return {"recv_ns": self.t, "conn": self.conn, "kind": "event", "event": name, **fields}


def test_book_top_uses_no_bids_for_yes_ask():
    b = Book()
    b.yes = {3900: 100, 3800: 50}
    b.no = {6000: 70, 5900: 10}
    assert b.top() == (3900, 100, 4000, 70)
    assert Book().top() == (0, 0, ONE_DOLLAR, 0)


def test_snapshot_delta_and_exact_ticker_match():
    f, c = Feed(), Curator()
    recs = [
        f.snap([["0.3900", "10.00"]], [["0.6000", "5.00"]]),
        f.ticker("0.3900", "0.4000"),
        f.delta("yes", "0.3900", "-10.00"),  # removes the only yes level
        f.delta("yes", "0.3700", "4.50"),
        f.ticker("0.3700", "0.4000"),
    ]
    for r in recs:
        c.process(r)
    stats = c.finish()
    assert c.books[M].yes == {3700: 450}
    assert stats["tob_checks_valid"] == 2 and stats["tob_match_exact_rate"] == 1.0
    tops = [(r["yes_bid"], r["yes_ask"]) for r in c.rows["top_of_book"]]
    assert tops == [(3900, 4000), (0, 4000), (3700, 4000)]
    kinds = [r["kind"] for r in c.rows["book_events"]]
    assert kinds == ["snapshot", "level", "level", "delta", "delta"]


def test_window_match_when_ticker_leads_delta():
    f, c = Feed(), Curator(window_ms=1000)
    c.process(f.snap([["0.3900", "10.00"]], [["0.6000", "5.00"]]))
    c.process(f.ticker("0.4000", "0.4000"))  # ticker arrives first...
    c.process(f.delta("yes", "0.4000", "1.00", dt_ms=200))  # ...book catches up 200ms later
    c.process(f.ticker("0.4100", "0.4000", dt_ms=5000))  # never matches
    s = c.finish()
    got = [(r["match_exact"], r["match_window"]) for r in c.rows["tob_checks"]]
    assert got == [(False, True), (False, False)]
    assert s["tob_match_window_rate"] == 0.5 and s["tob_gate_pass"] is False


def test_gap_invalidates_until_snapshot():
    f, c = Feed(), Curator()
    c.process(f.snap([["0.3900", "10.00"]], [["0.6000", "5.00"]]))
    c.process(f.event("gap", channel="orderbook_delta", sid=1, expected=3, got=5))
    c.process(f.ticker("0.1000", "0.9000"))  # would mismatch, but book is invalid -> excluded
    c.process(f.snap([["0.1000", "1.00"]], [["0.1000", "1.00"]]))
    c.process(f.ticker("0.1000", "0.9000"))
    s = c.finish()
    assert s["tob_checks_total"] == 2 and s["tob_checks_valid"] == 1
    assert s["tob_checks_excluded_invalid_book"] == 1 and s["tob_match_exact_rate"] == 1.0
    kinds = [r["kind"] for r in c.rows["book_events"]]
    assert kinds == ["snapshot", "level", "level", "invalid", "snapshot", "level", "level"]


def test_reconnect_invalidates_and_delta_before_snapshot_is_unknown():
    f, c = Feed(), Curator()
    c.process(f.delta("yes", "0.3900", "1.00", market="OTHER"))
    c.process(f.ticker("0.3900", "1.0000", market="OTHER"))
    c.process(f.snap([["0.3900", "10.00"]], [], market=M))
    c.process(f.event("connect"))
    c.process(f.ticker("0.3900", "1.0000", market=M))
    s = c.finish()
    assert s["tob_checks_valid"] == 0
    assert s["counts"]["invalidate.connect"] == 1


def test_negative_level_marks_book_invalid():
    f, c = Feed(), Curator()
    c.process(f.snap([["0.3900", "1.00"]], []))
    c.process(f.delta("yes", "0.3900", "-2.00"))
    assert c.counts["negative_level"] == 1 and not c.books[M].valid
    assert [r["kind"] for r in c.rows["book_events"]][-1] == "invalid"


def test_dedupe_frames_and_trades():
    f, c = Feed(), Curator()
    t1 = f.trade("t1")
    c.process(t1)
    c.process(dict(t1))  # same conn/n -> duplicate frame
    c.process(Feed(conn="c2").trade("t1"))  # same trade id on another connection
    assert len(c.rows["trades"]) == 1
    assert c.counts["dup_frames"] == 1 and c.counts["dup_trades"] == 1
    tr = c.rows["trades"][0]
    assert (tr["yes_price"], tr["count"], tr["taker_book_side"]) == (4000, 4600, "bid")


def test_espn_odds_curation_from_fixture():
    raw = (FIXTURES / "espn_scoreboard.json").read_text()
    rec = {"recv_ns": T0, "resource": "espn_scoreboard", "status": 200, "raw": raw}
    rows = curate_espn([rec])
    assert rows and rows[0]["provider"] and rows[0]["ml_home"]


def _write_ws(cfg, records, instance):
    w = RawWriter("kalshi_ws", cfg.path("raw"), cfg.path("spool"), instance=instance)
    for r in records:
        w.write(r)
    w.close()


def test_curate_day_writes_parquet_and_seeds_next_day(cfg):
    f = Feed()
    day1 = [
        f.snap([["0.3900", "10.00"]], [["0.6000", "5.00"]]),
        f.ticker("0.3900", "0.4000"),
        f.trade("t1"),
    ]
    _write_ws(cfg, day1, "a")
    s1 = curate_day(cfg, "2026-11-27")
    assert s1["tob_gate_pass"] is True and s1["seeded_books"] == 0
    root = cfg.path("curated") / "kalshi"
    trades = pl.read_parquet(root / "trades" / "date=2026-11-27.parquet")
    assert trades["yes_price"].to_list() == [4000] and trades["yes_price"].dtype == pl.Int64
    assert (root / "summary" / "2026-11-27.json").exists()

    # next day: same connection continues with a delta only; the seeded book keeps it valid
    f.t = T0 + 24 * 3600 * 10**9
    _write_ws(cfg, [f.delta("yes", "0.3900", "1.00"), f.ticker("0.3900", "0.4000")], "b")
    s2 = curate_day(cfg, "2026-11-28")
    assert s2["seeded_books"] == 1
    assert s2["tob_checks_valid"] == 1 and s2["tob_match_exact_rate"] == 1.0


def test_curate_merges_two_writer_files_in_time_order(cfg):
    a = Feed("c1")
    first = [
        a.snap([["0.3900", "1.00"]], []),
        a.delta("yes", "0.3900", "1.00"),
        a.ticker("0.3900", "1.0000"),
    ]
    b = Feed("c2")  # restart mid-hour: a second file with later timestamps
    b.t = first[-1]["recv_ns"]
    later = [b.event("connect"), b.snap([["0.4500", "1.00"]], []), b.ticker("0.4500", "1.0000")]
    _write_ws(cfg, later, "z")
    _write_ws(cfg, first, "y")
    s = curate_day(cfg, "2026-11-27")
    assert s["tob_checks_valid"] == 2 and s["tob_match_exact_rate"] == 1.0
