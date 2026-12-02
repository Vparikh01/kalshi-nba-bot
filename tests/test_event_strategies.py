"""S2 pregame_favorite and S3 postgame_winner on a static fake Context, plus the ESPN game-state
and milestone curation they rely on."""

from __future__ import annotations

import json
from dataclasses import dataclass, field

from knba.data.curate import curate_espn_games, curate_milestones
from knba.data.episodes import espn_game_key, kalshi_team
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
from knba.strategy.postgame_winner import PostgameParams, PostgameWinner, market_team
from knba.strategy.pregame_favorite import PregameFavorite, PregameParams

S = 1_000_000_000
H = 3600 * S
TIP = 1_800_000_000 * S
GAME = "26NOV29LACGSW"
FAV = f"KXNBAGAME-{GAME}-GSW"  # GSW heavy favorite: YES bid 93c here
DOG = f"KXNBAGAME-{GAME}-LAC"  # NO bid 93c here (YES ask 7c)


@dataclass
class Ctx:
    tops: dict[str, Top]
    now: int = 0
    pos: dict[str, Position] = field(default_factory=dict)
    orders: list[OrderView] = field(default_factory=list)
    tip: int | None = TIP

    def top(self, m):
        return self.tops[m]

    def depth(self, m, side):
        return []

    def position(self, m):
        return self.pos.get(m, Position())

    def open_orders(self, market=None):
        return [o for o in self.orders if market is None or o.market == market]

    def meta(self, m):
        return MarketMeta(
            m, m.split("-")[0], m.split("-")[1], "quadratic_with_maker_fees", tip_ns=self.tip
        )

    def markets(self):
        return sorted(self.tops)


def books(fav_bid=9300, fav_ask=9600):
    # FAV: YES bid/ask; DOG mirrors it (DOG YES bid = 1 - FAV YES ask)
    return {
        FAV: Top(fav_bid, 1000, fav_ask, 1000, True),
        DOG: Top(10_000 - fav_ask, 1000, 10_000 - fav_bid, 1000, True),
    }


def places(intents):
    return sorted(
        (i.market.rsplit("-", 1)[-1], i.side, i.price, i.size)
        for i in intents
        if isinstance(i, Place)
    )


PG = PregameParams()


# ---------------------------------------------------------------- pregame_favorite


def test_pregame_bids_favorite_side_one_tick_above_inside_window():
    ctx = Ctx(books(), now=TIP - 5 * H)
    s = PregameFavorite(PG)
    assert places(s.on_event(BookEvent(ctx.now, FAV), ctx)) == [("GSW", "yes", 9400, 10_000)]
    assert places(s.on_event(BookEvent(ctx.now, DOG), ctx)) == [("LAC", "no", 9400, 10_000)]


def test_pregame_window_edges_and_unknown_tip():
    assert places(PregameFavorite(PG).on_event(BookEvent(0, FAV), Ctx(books(), now=TIP - 47 * H)))
    for now in (TIP - 49 * H, TIP, TIP + H):
        assert PregameFavorite(PG).on_event(BookEvent(now, FAV), Ctx(books(), now=now)) == []
    assert (
        PregameFavorite(PG).on_event(BookEvent(0, FAV), Ctx(books(), now=TIP - 5 * H, tip=None))
        == []
    )


def test_pregame_respects_min_price_and_spread():
    ctx = Ctx(books(fav_bid=9100, fav_ask=9600), now=TIP - 5 * H)
    assert places(PregameFavorite(PG).on_event(BookEvent(ctx.now, FAV), ctx)) == []
    # 1c spread: improving would cross, so it joins the best bid
    ctx = Ctx(books(fav_bid=9300, fav_ask=9400), now=TIP - 5 * H)
    assert places(PregameFavorite(PG).on_event(BookEvent(ctx.now, FAV), ctx)) == [
        ("GSW", "yes", 9300, 10_000)
    ]


def test_pregame_does_not_outbid_itself():
    ctx = Ctx(books(fav_bid=9400), now=TIP - 5 * H)
    ctx.orders = [OrderView("pgf-1", FAV, "yes", 9400, 10_000, 10_000, "resting")]
    assert PregameFavorite(PG).on_event(BookEvent(ctx.now, FAV), ctx) == []


def test_pregame_game_cap_spans_both_markets_and_window_end_cancels():
    s = PregameFavorite(PG)
    ctx = Ctx(books(), now=TIP - 5 * H, pos={FAV: Position(yes=6_000)})
    # 60 contracts already held on FAV: the DOG book gets only the remaining 40
    assert places(s.on_event(BookEvent(ctx.now, DOG), ctx)) == [("LAC", "no", 9400, 4_000)]
    ctx.orders = [OrderView("pgf-1", DOG, "no", 9400, 4_000, 4_000, "resting")]
    s.last_book[DOG] = ctx.now
    ctx.now = TIP  # window over
    assert s.on_event(TimerEvent(ctx.now), ctx) == [CancelAll(DOG)]


def test_pregame_reject_does_not_requote():
    ctx = Ctx(books(), now=TIP - 5 * H)
    s = PregameFavorite(PG)
    (p,) = [i for i in s.on_event(BookEvent(ctx.now, FAV), ctx) if isinstance(i, Place)]
    rej = OrderUpdate(ctx.now, p.order_id, "rejected", "max_contracts_per_game")
    assert s.on_event(rej, ctx) == []


# ---------------------------------------------------------------- postgame_winner


def final(home=105, away=103, completed=True, t=TIP + 3 * H):
    return SideEvent(
        t,
        "game",
        GAME,
        {
            "completed": completed,
            "state": "post" if completed else "in",
            "home": home,
            "away": away,
            "home_team": "GSW",
            "away_team": "LAC",
            "period": 4,
            "clock_s": 0.0,
        },
    )


def test_postgame_waits_for_final_then_bids_winner_in_both_books():
    s = PostgameWinner(PostgameParams())
    ctx = Ctx(books(fav_bid=9700, fav_ask=9900), now=TIP + 3 * H)
    assert s.on_event(BookEvent(ctx.now, FAV), ctx) == []  # not final yet
    assert s.on_event(final(completed=False), ctx) == []
    assert places(s.on_event(final(), ctx)) == [
        ("GSW", "yes", 9800, 10_000),
        ("LAC", "no", 9800, 10_000),
    ]


def test_postgame_market_must_agree_and_correction_cancels():
    s = PostgameWinner(PostgameParams())
    ctx = Ctx(books(fav_bid=9000, fav_ask=9200), now=TIP + 3 * H)
    assert places(s.on_event(final(), ctx)) == []  # book at 90c: does not agree, no bid
    ctx = Ctx(books(fav_bid=9700, fav_ask=9900), now=TIP + 3 * H)
    s.on_event(final(), ctx)
    ctx.orders = [OrderView("pgw-1", FAV, "yes", 9800, 10_000, 10_000, "resting")]
    out = s.on_event(final(home=103, away=105), ctx)  # feed flips the winner
    assert CancelAll(FAV) in out or Cancel("pgw-1") in out
    assert "GSW" not in [p[0] for p in places(out) if p[1] == "yes"]


def test_market_team():
    assert market_team(FAV) == "GSW" and market_team(DOG) == "LAC"


# ---------------------------------------------------------------- curation and keys


def test_espn_game_key_uses_eastern_date_and_kalshi_codes():
    # LAC at GS, tip 2026-11-30 01:30 UTC = 2026-11-29 20:30 ET
    from datetime import UTC, datetime

    t = int(datetime(2026, 11, 30, 1, 30, tzinfo=UTC).timestamp()) * S
    assert espn_game_key(t, "LAC", "GS") == "26NOV29LACGSW"
    assert [kalshi_team(x) for x in ("NY", "SA", "NO", "UTAH", "WSH", "BOS")] == [
        "NYK",
        "SAS",
        "NOP",
        "UTA",
        "WAS",
        "BOS",
    ]


def test_curate_espn_games_and_milestones():
    ev = {
        "id": "401",
        "date": "2026-11-30T01:30Z",
        "status": {"clock": 0.0, "period": 4, "type": {"state": "post", "completed": True}},
        "competitions": [
            {
                "competitors": [
                    {"homeAway": "home", "team": {"abbreviation": "GS"}, "score": "105"},
                    {"homeAway": "away", "team": {"abbreviation": "LAC"}, "score": "103"},
                ]
            }
        ],
    }
    recs = [
        {
            "recv_ns": 5,
            "resource": "espn_scoreboard",
            "status": 200,
            "raw": json.dumps({"events": [ev]}),
        },
        {"recv_ns": 6, "resource": "espn_scoreboard", "status": 200, "unchanged": True},
        {"recv_ns": 7, "resource": "espn_scoreboard", "status": 403, "raw": "denied"},
    ]
    (g,) = curate_espn_games(recs)
    assert (g["recv_ns"], g["home"], g["home_score"], g["away_score"], g["completed"]) == (
        5,
        "GS",
        105,
        103,
        True,
    )
    assert g["start_ns"] == 1_796_002_200 * S
    ms = curate_milestones(
        [
            {
                "recv_ns": 9,
                "resource": "milestone:KXNBAGAME-26NOV29LACGSW",
                "raw": json.dumps(
                    [
                        {
                            "start_date": "2026-11-30T01:30:00Z",
                            "related_event_tickers": ["KXNBAGAME-26NOV29LACGSW"],
                            "details": {"status": "scheduled"},
                        }
                    ]
                ),
            },
        ]
    )
    assert ms == [
        {
            "recv_ns": 9,
            "event_ticker": "KXNBAGAME-26NOV29LACGSW",
            "start_ns": 1_796_002_200 * S,
            "status": "scheduled",
        }
    ]


def test_recorded_eval_coverage_and_window():
    from knba.research.recorded_eval import coverage, window
    from knba.sim.engine import MarketRow

    rows = [MarketRow(t * S, "book", {}) for t in range(0, 3600, 60)]  # 1h of data, 60s apart
    assert coverage(rows, 0, 3600 * S) > 0.95
    assert 0.45 < coverage(rows, 0, 7200 * S) < 0.55  # second hour has no data
    assert window("pregame_favorite", {}, TIP, None) == (TIP - 48 * H, TIP)
    assert window("postgame_winner", {}, TIP, None) is None
