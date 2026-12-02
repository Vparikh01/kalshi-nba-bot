"""S0/S1/S2 decision logic on a static fake Context (no simulator needed)."""

from __future__ import annotations

from dataclasses import dataclass, field

import pytest

from knba.sim.fees import FeeSchedule
from knba.strategy.base import (
    BookEvent,
    Cancel,
    CancelAll,
    MarketMeta,
    OrderUpdate,
    OrderView,
    Place,
    Position,
    SideEvent,
    TimerEvent,
    Top,
)
from knba.strategy.maker_fv import MakerFV, MakerParams
from knba.strategy.no_favorite import NoFavorite
from knba.strategy.taker_baseline import TakerBaseline, TakerParams
from tests.conftest import REPO

M = "KXNBAGAME-26MAR19MILUTA-UTA"
S = 1_000_000_000


@dataclass
class Ctx:
    tops: dict[str, Top]
    now: int = 0
    pos: dict[str, Position] = field(default_factory=dict)
    orders: list[OrderView] = field(default_factory=list)

    def top(self, m):
        return self.tops[m]

    def depth(self, m, side):
        return []

    def position(self, m):
        return self.pos.get(m, Position())

    def open_orders(self, market=None):
        return [o for o in self.orders if market is None or o.market == market]

    def meta(self, m):
        return MarketMeta(m, m.split("-")[0], m.split("-")[1], "quadratic_with_maker_fees")

    def markets(self):
        return sorted(self.tops)


def places(intents):
    return sorted((i.side, i.price) for i in intents if isinstance(i, Place))


P = MakerParams(half_spread=200, skew=20, max_position=50, requote=100, min_price=500)


def test_quotes_around_micro_price():
    # bid 40c x10, ask 46c x10 -> micro 43c; YES bid 41c, NO bid 55c (YES offer 45c)
    ctx = Ctx({M: Top(4000, 1000, 4600, 1000, True)})
    assert places(MakerFV(P).on_event(BookEvent(0, M), ctx)) == [("no", 5500), ("yes", 4100)]


def test_inventory_skew_and_position_cap():
    ctx = Ctx({M: Top(4000, 1000, 4600, 1000, True)}, pos={M: Position(yes=1000)})
    # long 10 YES: reservation 43c - 10*0.2c = 41c -> YES bid 39c, NO bid 57c (offer 43c)
    assert places(MakerFV(P).on_event(BookEvent(0, M), ctx)) == [("no", 5700), ("yes", 3900)]
    ctx.pos = {M: Position(yes=5000)}  # at the 50-contract cap: no more YES bids
    assert [s for s, _ in places(MakerFV(P).on_event(BookEvent(0, M), ctx))] == ["no"]


def test_never_crosses_and_respects_price_range():
    # 1c-wide book: targets would cross, so they are pulled back one tick inside the ask
    ctx = Ctx({M: Top(4000, 1000, 4100, 1000, True)})
    got = places(MakerFV(MakerParams(half_spread=0, skew=0)).on_event(BookEvent(0, M), ctx))
    assert got == [("no", 5900), ("yes", 4000)]
    ctx = Ctx({M: Top(200, 1000, 400, 1000, True)})  # 3c market: YES bid below 5c floor
    assert [s for s, _ in places(MakerFV(P).on_event(BookEvent(0, M), ctx))] == ["no"]


def test_keeps_queue_priority_within_requote_threshold():
    ctx = Ctx({M: Top(4000, 1000, 4600, 1000, True)})
    ctx.orders = [
        OrderView("a", M, "yes", 4100, 1000, 1000, "resting"),
        OrderView("b", M, "no", 5300, 1000, 1000, "resting"),  # 2c off target 55c: replace
    ]
    out = MakerFV(P).on_event(BookEvent(0, M), ctx)
    assert [i.order_id for i in out if isinstance(i, Cancel)] == ["b"]
    assert places(out) == [("no", 5500)]


def test_invalid_book_and_stale_book_cancel():
    s = MakerFV(P)
    ctx = Ctx({M: Top(4000, 1000, 4600, 1000, False)})
    ctx.orders = [OrderView("a", M, "yes", 4100, 1000, 1000, "resting")]
    assert s.on_event(BookEvent(0, M), ctx) == [CancelAll(M)]
    ctx.tops[M] = Top(4000, 1000, 4600, 1000, True)
    s.on_event(BookEvent(0, M), ctx)
    ctx.now = 31 * S
    assert s.on_event(TimerEvent(ctx.now), ctx) == [CancelAll(M)]


def test_odds_move_pauses_game_then_resumes():
    s = MakerFV(P)
    ctx = Ctx({M: Top(4000, 1000, 4600, 1000, True)})
    game = "26MAR19MILUTA"
    assert s.on_event(SideEvent(0, "odds", game, {"home_prob": 5000}), ctx) == []
    ctx.now = S
    assert s.on_event(SideEvent(S, "odds", game, {"home_prob": 5400}), ctx) == [CancelAll(M)]
    ctx.now = 5 * S  # inside the 20 s cooldown: no quotes
    assert places(s.on_event(BookEvent(ctx.now, M), ctx)) == []
    ctx.now = 30 * S
    assert places(s.on_event(BookEvent(ctx.now, M), ctx)) != []


def test_final_minutes_and_scoring_run_kill():
    game = "26MAR19MILUTA"
    s = MakerFV(P)
    ctx = Ctx({M: Top(4000, 1000, 4600, 1000, True)})
    ev = SideEvent(0, "game", game, {"period": 4, "clock_s": 90, "home": 100, "away": 98})
    assert s.on_event(ev, ctx) == [CancelAll(M)]
    assert places(s.on_event(BookEvent(0, M), ctx)) == []  # final minutes: stays out
    s2 = MakerFV(P)
    s2.on_event(
        SideEvent(0, "game", game, {"period": 2, "clock_s": 500, "home": 50, "away": 50}), ctx
    )
    run = SideEvent(40 * S, "game", game, {"period": 2, "clock_s": 460, "home": 57, "away": 50})
    assert s2.on_event(run, ctx) == [CancelAll(M)]


def test_no_favorite_bids_only_the_favorite():
    s = NoFavorite(P)
    fav_no = Ctx({M: Top(3000, 1000, 3600, 1000, True)})  # YES ~33c: NO is the favorite
    assert [x for x, _ in places(s.on_event(BookEvent(0, M), fav_no))] == ["no"]
    fav_yes = Ctx({M: Top(7000, 1000, 7600, 1000, True)})
    assert [x for x, _ in places(NoFavorite(P).on_event(BookEvent(0, M), fav_yes))] == ["yes"]


def test_taker_baseline_needs_edge_beyond_fee():
    fees = FeeSchedule.load(REPO / "config" / "fees.yaml")
    ctx = Ctx({M: Top(4000, 1000, 4400, 1000, True)})
    # fee at 44c = ceil(0.07*.44*.56 * 1e4) = 173 units; fair 46c: edge 200 < 173+100
    t = TakerBaseline(TakerParams(buffer=100), fees, fair_fn=lambda m, top, c: 4600)
    assert t.on_event(BookEvent(0, M), ctx) == []
    t = TakerBaseline(TakerParams(buffer=100), fees, fair_fn=lambda m, top, c: 4800)
    (o,) = t.on_event(BookEvent(0, M), ctx)
    assert (o.side, o.price, o.tif, o.post_only) == ("yes", 4400, "ioc", False)
    # with the book's own micro-price as fair value it never trades
    assert TakerBaseline(TakerParams(), fees).on_event(BookEvent(0, M), ctx) == []


@pytest.mark.parametrize("cls", [MakerFV, NoFavorite])
def test_series_filter(cls):
    s = cls(MakerParams(series=("KXNBASPREAD",)))
    ctx = Ctx({M: Top(4000, 1000, 4600, 1000, True)})
    assert s.on_event(BookEvent(0, M), ctx) == []


def test_no_requote_after_risk_reject():
    # Found replaying 2026-11-30: the sim risk check rejected a quote (max_contracts_per_market),
    # the strategy re-placed it on the reject at the same timestamp, and the backtest looped
    # forever. A risk reject must not trigger a requote; the next book event requotes.
    ctx = Ctx({M: Top(4000, 1000, 4600, 1000, True)})
    s = MakerFV(P)
    placed = [i for i in s.on_event(BookEvent(0, M), ctx) if isinstance(i, Place)]
    rej = OrderUpdate(0, placed[0].order_id, "rejected", "max_contracts_per_market")
    assert s.on_event(rej, ctx) == []
    # a cancel still requotes
    placed2 = [i for i in s.on_event(BookEvent(0, M), ctx) if isinstance(i, Place)]
    assert places(s.on_event(OrderUpdate(0, placed2[0].order_id, "canceled"), ctx))
