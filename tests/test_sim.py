"""Simulator: queue model, fills, fees, latency, look-ahead safety, settlement.

Hand-computed scenarios on tiny synthetic books. Prices in 1/10,000 $, sizes in 1/100.
"""

from __future__ import annotations

import dataclasses

import pytest

from knba.broker.sim import SimExchange
from knba.sim.engine import Backtest, MarketRow
from knba.sim.fees import FeeSchedule
from knba.sim.latency import Latency, LatencyCfg
from knba.sim.queue import LevelFlow, QueueState, apply_cancel, fifo_fill, prorata_fill
from knba.strategy.base import BookEvent, MarketMeta, Place
from knba.strategy.risk import RiskLimits
from tests.conftest import REPO

M = "KXNBAGAME-26MAR19MILUTA-UTA"
MS = 1_000_000
S = 1_000_000_000
T0 = 1_800_000_000 * S


@pytest.fixture(scope="module")
def fees():
    return FeeSchedule.load(REPO / "config" / "fees.yaml")


def meta(m: str) -> MarketMeta:
    return MarketMeta(m, m.split("-")[0], m.split("-")[1], "quadratic_with_maker_fees")


def snap(t, yes, no, m=M):
    rows = [MarketRow(t, "book", {"market": m, "kind": "snapshot"})]
    for side, lv in (("yes", yes), ("no", no)):
        for p, s in lv:
            rows.append(
                MarketRow(
                    t,
                    "book",
                    {"market": m, "kind": "level", "side": side, "price": p, "size_after": s},
                )
            )
    return rows


def delta(t, side, price, d, after, m=M):
    return MarketRow(
        t,
        "book",
        {
            "market": m,
            "kind": "delta",
            "side": side,
            "price": price,
            "delta": d,
            "size_after": after,
        },
    )


def trade(t, yes_price, count, taker_side, m=M):
    return MarketRow(
        t,
        "trade",
        {
            "market": m,
            "yes_price": yes_price,
            "count": count,
            "taker_outcome_side": taker_side,
            "is_block_trade": False,
        },
    )


LIMITS = RiskLimits(
    max_contracts_per_market=1000,
    max_contracts_per_game=1000,
    max_open_orders=100,
    max_daily_loss_dollars=1000,
)


class Script:
    """Places one order at the first book event, optionally cancels at a given time."""

    name = "script"

    def __init__(self, place: Place, cancel_at: int | None = None):
        self.place, self.cancel_at, self.sent, self.cancelled = place, cancel_at, False, False
        self.seen: list = []

    def on_event(self, ev, ctx):
        from knba.strategy.base import Cancel

        self.seen.append((ev, ctx.top(M)))
        if isinstance(ev, BookEvent) and not self.sent:
            self.sent = True
            return [self.place]
        if self.cancel_at is not None and ctx.now >= self.cancel_at and not self.cancelled:
            self.cancelled = True
            return [Cancel(self.place.order_id)]
        return []


def run(rows, strat, fees, *, results=None, queue="fifo", lat=None, limits=LIMITS):
    ex = SimExchange(fees, meta, queue_model=queue)
    lat = lat or Latency(LatencyCfg(order_ms=100, cancel_ms=100, jitter_ms=0), seed=1)
    bt = Backtest(strat, ex, lat, limits=limits, timer_ms=1000)
    return bt.run(sorted(rows, key=lambda r: r.t), results or {M: "yes"}), bt


# ---------------------------------------------------------------- queue primitives


def test_fifo_and_cancel_primitives():
    q = QueueState(ahead=1000)
    assert fifo_fill(q, 300, 500) == 0 and q.ahead == 700
    apply_cancel(q, 400, 800)  # 400 of an 800 level cancel: half of our 700 ahead goes
    assert q.ahead == 350
    assert fifo_fill(q, 400, 500) == 50 and q.ahead == 0
    assert prorata_fill(level=900, trade_size=500, remaining=100) == 50


def test_level_flow_pairs_trade_and_decrease_in_either_order():
    f = LevelFlow(match_window_ns=500 * MS)
    f.on_decrease(T0, 300, 1000)  # delta first...
    f.on_trade(T0 + 10 * MS, 300)  # ...trade explains it
    assert f.expire(T0 + S) == []
    f.on_trade(T0 + 2 * S, 200)  # trade first...
    f.on_decrease(T0 + 2 * S + MS, 500, 900)  # ...explains 200 of a 500 decrease
    assert f.expire(T0 + 4 * S) == [(300, 900)]


# ---------------------------------------------------------------- fills end to end


def test_maker_fill_after_queue_ahead_trades_through(fees):
    # YES bids 40c x 10, NO bids 55c x 5 (YES ask 45c). We bid YES 40c x 2 behind 10 ahead.
    rows = snap(T0, [(4000, 1000)], [(5500, 500)])
    # 600 trade at 40c (taker sold YES = bought NO): eats 6 of the 10 ahead
    rows += [trade(T0 + S, 4000, 600, "no"), delta(T0 + S + MS, "yes", 4000, -600, 400)]
    # 500 more: 4 ahead left, so we get 1 contract
    rows += [trade(T0 + 2 * S, 4000, 500, "no"), delta(T0 + 2 * S + MS, "yes", 4000, -500, 0)]
    strat = Script(Place("o1", M, "yes", 4000, 200))
    res, _ = run(rows, strat, fees)
    assert [(f["count"], f["price"], f["liquidity"]) for f in res.fills] == [(100, 4000, "maker")]
    # maker fee: 0.0175 * 1 * 0.4 * 0.6 = 0.0042 $ = 4200 micro
    assert res.fills[0]["fee_micro"] == 4200
    s = res.settlement[M]
    # YES settles: value $1.00, cost $0.40, fee $0.0042
    assert (s["value_micro"], s["cost_micro"], s["net_micro"]) == (1_000_000, 400_000, 595_800)


def test_unexplained_decrease_is_a_prorata_cancel(fees):
    rows = snap(T0, [(4000, 1000)], [(5500, 500)])
    rows += [delta(T0 + S, "yes", 4000, -500, 500)]  # cancel half the level: ahead 1000 -> 500
    rows += [trade(T0 + 3 * S, 4000, 600, "no")]  # 500 ahead consumed, we get 100
    strat = Script(Place("o1", M, "yes", 4000, 200))
    res, _ = run(rows, strat, fees)
    assert sum(f["count"] for f in res.fills) == 100


def test_better_priced_order_fills_first_and_prorata_mode(fees):
    rows = snap(T0, [(4000, 1000)], [(5500, 500)])
    rows += [trade(T0 + S, 4000, 300, "no")]
    res, _ = run(rows, Script(Place("o1", M, "yes", 4100, 200)), fees)  # we are best bid
    assert sum(f["count"] for f in res.fills) == 200
    res, _ = run(rows, Script(Place("o1", M, "yes", 4000, 200)), fees, queue="prorata")
    assert sum(f["count"] for f in res.fills) == 300 * 200 // 1200


def test_no_side_fill_and_settlement(fees):
    # NO bids 55c; taker buys YES at 45c -> hits NO bids at 55c
    rows = snap(T0, [(4000, 1000)], [(5500, 0)])
    rows += [trade(T0 + S, 4500, 300, "yes")]
    res, _ = run(rows, Script(Place("o1", M, "no", 5500, 300)), fees, results={M: "no"})
    assert sum(f["count"] for f in res.fills) == 300
    s = res.settlement[M]
    assert s["value_micro"] == 3_000_000 and s["cost_micro"] == 5500 * 300


def test_post_only_cross_rejected_and_taker_walks_depth(fees):
    rows = snap(T0, [(4000, 1000)], [(5500, 100), (5400, 200)])  # YES asks 45c x1, 46c x2
    rows += [delta(T0 + 5 * S, "yes", 3900, 100, 100)]
    res, _ = run(rows, Script(Place("o1", M, "yes", 4600, 300)), fees)
    assert res.fills == []
    taker = Place("o2", M, "yes", 4600, 250, post_only=False, tif="ioc")
    res, _ = run(rows, Script(taker), fees)
    assert [(f["price"], f["count"], f["liquidity"]) for f in res.fills] == [
        (4500, 100, "taker"),
        (4600, 150, "taker"),
    ]
    # taker fee 0.07 * 1 * .45 * .55 = 0.017325; 0.07 * 1.5 * .46 * .54 = 0.026082
    assert [f["fee_micro"] for f in res.fills] == [17325, 26082]


def test_order_latency_misses_trade_before_arrival(fees):
    rows = snap(T0, [(4000, 0)], [(5500, 500)])
    rows += [trade(T0 + 50 * MS, 4000, 300, "no")]  # before our order arrives (100 ms)
    rows += [trade(T0 + 500 * MS, 4000, 300, "no")]  # after: fills
    res, _ = run(rows, Script(Place("o1", M, "yes", 4000, 500)), fees)
    assert [(f["t"], f["count"]) for f in res.fills] == [(T0 + 500 * MS, 300)]


def test_cancel_latency_can_still_fill(fees):
    rows = snap(T0, [(4000, 0)], [(5500, 500)])
    rows += [delta(T0 + S, "yes", 3900, 100, 100)]  # wakes the strategy to cancel at T0+1s
    rows += [trade(T0 + S + 50 * MS, 4000, 300, "no")]  # cancel in flight: still fills
    rows += [trade(T0 + 2 * S, 4000, 300, "no")]  # cancel done: no fill
    res, _ = run(rows, Script(Place("o1", M, "yes", 4000, 1000), cancel_at=T0 + S), fees)
    assert [f["count"] for f in res.fills] == [300]


def test_strategy_never_sees_book_before_feed_delivery(fees):
    rows = snap(T0, [(4000, 100)], [(5500, 100)])
    rows += [delta(T0 + S, "yes", 4100, 100, 100)]
    lat = Latency(LatencyCfg(feed_ms=300, order_ms=100, cancel_ms=100, jitter_ms=0), seed=1)
    strat = Script(Place("o1", M, "yes", 3000, 100))
    run(rows, strat, fees, lat=lat)
    for ev, top in strat.seen:
        if isinstance(ev, BookEvent) and ev.t < T0 + S + 300 * MS:
            assert top.yes_bid == 4000  # complete snapshot, and the 41c bid isn't visible yet
    seen_41 = [ev.t for ev, top in strat.seen if top.yes_bid == 4100]
    assert min(seen_41) == T0 + S + 300 * MS


def test_invalid_book_rejects_new_orders(fees):
    rows = [MarketRow(T0, "book", {"market": M, "kind": "invalid"})]
    rows += snap(T0 + 10 * S, [(4000, 100)], [(5500, 100)])
    strat = Script(Place("o1", M, "yes", 4000, 100))
    res, _ = run(rows, strat, fees)
    # first BookEvent is the invalid marker: order arrives while book unknown -> rejected
    assert res.fills == [] and any(
        getattr(ev, "status", None) == "rejected" for ev, _ in strat.seen
    )


def test_risk_limits_block_orders(fees):
    rows = snap(T0, [(4000, 1000)], [(5500, 500)])
    zero = RiskLimits()  # risk.yaml defaults: everything zero -> nothing may be placed
    res, bt = run(rows, Script(Place("o1", M, "yes", 4000, 100)), fees, limits=zero)
    assert bt.rejects and res.fills == []


def test_unsettled_market_marked_to_mid(fees):
    rows = snap(T0, [(4000, 1000)], [(5500, 500)])
    rows += [trade(T0 + S, 4100, 100, "no")]
    res, _ = run(rows, Script(Place("o1", M, "yes", 4100, 100)), fees, results={M: None})
    s = res.settlement[M]
    assert s["marked"] and s["value_micro"] == 100 * ((4000 + 4500) // 2)


def test_deterministic_with_jitter(fees):
    rows = snap(T0, [(4000, 1000)], [(5500, 500)])
    rows += [trade(T0 + S * i, 4000, 300, "no") for i in range(1, 8)]

    def go():
        lat = Latency(LatencyCfg(order_ms=100, cancel_ms=100, jitter_ms=80), seed=42)
        return run(rows, Script(Place("o1", M, "yes", 4000, 500)), fees, lat=lat)[0].fills

    assert go() == go()


class RejectLooper:
    """Re-places on every reject: the 2026-11-30 hang. The engine must fail, not spin."""

    name = "looper"

    def __init__(self):
        self.n = 0

    def _place(self):
        self.n += 1
        return [Place(f"o{self.n}", M, "yes", 4000, 100)]

    def on_event(self, ev, ctx):
        from knba.strategy.base import OrderUpdate

        if isinstance(ev, BookEvent) and self.n == 0:
            return self._place()
        if isinstance(ev, OrderUpdate) and ev.status == "rejected":
            return self._place()
        return []


def test_same_timestamp_event_storm_raises(fees):
    rows = [*snap(T0, [(4000, 1000)], [(5500, 500)]), delta(T0 + 5 * S, "yes", 4000, 100, 1100)]
    tight = RiskLimits(
        max_contracts_per_market=0,
        max_contracts_per_game=1000,
        max_open_orders=100,
        max_daily_loss_dollars=1000,
    )
    with pytest.raises(RuntimeError, match="same timestamp"):
        run(rows, RejectLooper(), fees, limits=tight)


def test_pregame_favorite_end_to_end_fill_and_settlement(fees):
    """S2 through the engine: inside the window it improves a 93c favorite bid to 94c, a
    taker selling at 94c fills it ahead of the (empty) 94c queue, and it settles as a win."""
    from knba.strategy.pregame_favorite import PregameFavorite, PregameParams

    tip = T0 + 5 * 3600 * S
    rows = [
        *snap(T0, [(9300, 1000)], [(400, 1000)]),  # YES bid 93c, NO bid 4c (YES ask 96c)
        trade(T0 + 10 * S, 9400, 300, "no"),  # taker sells YES at 94c: hits our 94c bid
        delta(T0 + 20 * S, "yes", 9300, 100, 1100),
    ]
    ex = SimExchange(fees, lambda m: dataclasses.replace(meta(m), tip_ns=tip), queue_model="fifo")
    lat = Latency(LatencyCfg(order_ms=100, cancel_ms=100, jitter_ms=0), seed=1)
    bt = Backtest(PregameFavorite(PregameParams()), ex, lat, limits=LIMITS, timer_ms=1000)
    res = bt.run(rows, {M: "yes"})
    assert [(f["side"], f["price"], f["count"]) for f in res.fills] == [("yes", 9400, 300)]
    assert res.settlement[M]["result"] == "yes"
