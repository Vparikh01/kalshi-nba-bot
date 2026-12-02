"""S1 ``maker_fv``: post-only bids on both sides around fair value (PLAN M4).

Per market, on every update:
* fair value ``f`` = micro-price or mid of the (delayed) book. The M3 blend plugs in through
  ``fair_fn`` later; PLAN G3 says to use the micro-price when no model beats it.
* reservation price ``r = f - skew * net_yes_contracts`` (inventory pushes quotes against itself)
* YES bid at ``floor(r - half_spread)``, NO bid at ``floor((1 - r) - half_spread)``, i.e. a YES
  offer at ``r + half_spread``; never crossing (post-only) and inside ``[min_price, max_price]``.
* no bid that adds to a position already at ``max_position`` contracts.
* an order is replaced only when its target moves by ``requote`` or more, to keep queue priority.

``sides`` restricts quoting: ``both`` (S1), ``favorite`` (S2 ``no_favorite``: bid only the side
priced at or above 50c), ``yes`` or ``no``.

Kill rules (shared by S1/S2): cancel a market's quotes when its book is invalid (feed gap /
reconnect) or has had no update for ``stale_s``; cancel a game's quotes for ``cooldown_s`` after
the sportsbook home win probability moves more than ``odds_move`` (from ``SideEvent`` kind
"odds", payload ``home_prob`` as an int in 1/10,000), during the game's final
``final_minutes`` and for ``cooldown_s`` after a scoring run of ``run_points`` within
``run_window_s`` (``SideEvent`` kind "game", payload ``period``, ``clock_s``, ``home``,
``away`` scores). Side channels are optional: without them only the book rules apply.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from knba.money import ONE_DOLLAR, SIZE_SCALE
from knba.strategy.base import (
    BookEvent,
    Cancel,
    CancelAll,
    Context,
    Event,
    FillEvent,
    IdGen,
    Intent,
    OrderUpdate,
    Place,
    Side,
    SideEvent,
    TimerEvent,
    Top,
    tick_floor,
)

S = 1_000_000_000


@dataclass(frozen=True)
class MakerParams:
    half_spread: int = 200  # 2c
    size: int = 1000  # 10 contracts
    skew: int = 20  # 0.2c per contract of net inventory
    max_position: int = 50  # contracts
    requote: int = 100  # 1c
    tick: int = 100
    min_price: int = 500
    max_price: int = 9500
    fair: str = "micro"  # micro | mid
    sides: str = "both"  # both | favorite | yes | no
    series: tuple[str, ...] = ()  # empty = every market
    stale_s: float = 30.0
    odds_move: int = 300  # 3 pct-points of home win probability
    cooldown_s: float = 20.0
    final_minutes: float = 2.0
    run_points: int = 6
    run_window_s: float = 60.0

    @classmethod
    def from_mapping(cls, d: dict) -> MakerParams:
        kw = {k: v for k, v in d.items() if k in cls.__dataclass_fields__}
        if "series" in kw:
            kw["series"] = tuple(kw["series"])
        return cls(**kw)


@dataclass
class _Game:
    home_prob: int | None = None
    paused_until: int = 0
    final: bool = False
    scores: list[tuple[int, int]] = field(default_factory=list)  # (t, total points)


class MakerFV:
    name = "maker_fv"

    def __init__(
        self,
        params: MakerParams,
        *,
        fair_fn: Callable[[str, Top, Context], int | None] | None = None,
        id_prefix: str = "mfv",
    ) -> None:
        self.p = params
        self.fair_fn = fair_fn
        self.ids = IdGen(id_prefix)
        self.last_book: dict[str, int] = {}
        self.games: dict[str, _Game] = {}
        self.order_market: dict[str, str] = {}

    # ------------------------------------------------------------------ helpers
    def _wanted(self, market: str, ctx: Context) -> bool:
        return not self.p.series or ctx.meta(market).series in self.p.series

    def _fair(self, market: str, top: Top, ctx: Context) -> int | None:
        if self.fair_fn is not None:
            return self.fair_fn(market, top, ctx)
        return top.micro if self.p.fair == "micro" else top.mid

    def _game(self, game: str) -> _Game:
        g = self.games.get(game)
        if g is None:
            g = self.games[game] = _Game()
        return g

    def _paused(self, market: str, ctx: Context) -> bool:
        g = self.games.get(ctx.meta(market).game)
        return g is not None and (g.final or ctx.now < g.paused_until)

    def _pause_game(self, game: str, ctx: Context) -> list[Intent]:
        g = self._game(game)
        g.paused_until = max(g.paused_until, ctx.now + int(self.p.cooldown_s * S))
        return [CancelAll(m) for m in ctx.markets() if ctx.meta(m).game == game]

    def _targets(self, market: str, ctx: Context) -> dict[Side, int | None]:
        p = self.p
        top = ctx.top(market)
        f = self._fair(market, top, ctx)
        if f is None:
            return {"yes": None, "no": None}
        net_c = ctx.position(market).net_yes // SIZE_SCALE
        r = f - p.skew * net_c
        want: dict[Side, int | None] = {
            "yes": tick_floor(r - p.half_spread, p.tick),
            "no": tick_floor(ONE_DOLLAR - r - p.half_spread, p.tick),
        }
        allowed = {"both": ("yes", "no"), "yes": ("yes",), "no": ("no",)}.get(p.sides)
        if allowed is None:  # favorite: bid only the side at/above 50c
            allowed = ("yes",) if f >= ONE_DOLLAR // 2 else ("no",)
        for side in ("yes", "no"):
            px = want[side]
            if side not in allowed or px is None:
                want[side] = None
                continue
            px = min(px, top.best_ask(side) - p.tick)  # post-only: never cross
            if not p.min_price <= px <= p.max_price:
                px = None
            if side == "yes" and net_c >= p.max_position:
                px = None
            if side == "no" and net_c <= -p.max_position:
                px = None
            want[side] = px
        return want

    def _quote(self, market: str, ctx: Context) -> list[Intent]:
        top = ctx.top(market)
        if not top.valid or self._paused(market, ctx):
            return self._cancel_market(market, ctx)
        out: list[Intent] = []
        want = self._targets(market, ctx)
        live = [o for o in ctx.open_orders(market) if o.status != "cancel_pending"]
        for side in ("yes", "no"):
            mine = [o for o in live if o.side == side]
            target = want[side]
            keep = None
            for o in mine:
                if keep is None and target is not None and abs(o.price - target) < self.p.requote:
                    keep = o
                else:
                    out.append(Cancel(o.order_id))
            if keep is None and target is not None:
                oid = self.ids()
                self.order_market[oid] = market
                out.append(Place(oid, market, side, target, self.p.size, post_only=True))
        return out

    def _cancel_market(self, market: str, ctx: Context) -> list[Intent]:
        if any(o.status != "cancel_pending" for o in ctx.open_orders(market)):
            return [CancelAll(market)]
        return []

    # ------------------------------------------------------------------ events
    def on_event(self, event: Event, ctx: Context) -> list[Intent]:
        if isinstance(event, BookEvent):
            if not self._wanted(event.market, ctx):
                return []
            self.last_book[event.market] = event.t
            return self._quote(event.market, ctx)
        if isinstance(event, FillEvent):
            return self._quote(event.market, ctx)
        if isinstance(event, OrderUpdate):
            m = self.order_market.get(event.order_id)
            if event.status != "resting":
                self.order_market.pop(event.order_id, None)
            # requote only after a cancel. Any reject (post-only cross, risk limit) would come
            # back the same at this timestamp, so requoting on it loops forever (seen replaying
            # 2026-11-30); the next book event requotes instead.
            if m is None or event.status != "canceled":
                return []
            return self._quote(m, ctx)
        if isinstance(event, TimerEvent):
            out: list[Intent] = []
            stale = int(self.p.stale_s * S)
            for m, t in self.last_book.items():
                if ctx.now - t > stale:
                    out += self._cancel_market(m, ctx)
            return out
        if isinstance(event, SideEvent):
            return self._side(event, ctx)
        return []

    def _side(self, ev: SideEvent, ctx: Context) -> list[Intent]:
        g = self._game(ev.game)
        if ev.kind == "odds" and ev.payload.get("home_prob") is not None:
            hp = int(ev.payload["home_prob"])
            moved = g.home_prob is not None and abs(hp - g.home_prob) > self.p.odds_move
            g.home_prob = hp
            if moved:
                return self._pause_game(ev.game, ctx)
        if ev.kind == "game":
            pl = ev.payload
            period, clock = pl.get("period"), pl.get("clock_s")
            late = period is not None and clock is not None and int(period) >= 4
            if late and float(clock) <= self.p.final_minutes * 60:
                g.final = True
                return [CancelAll(m) for m in ctx.markets() if ctx.meta(m).game == ev.game]
            if pl.get("home") is not None and pl.get("away") is not None:
                total = int(pl["home"]) + int(pl["away"])
                g.scores.append((ev.t, total))
                horizon = ev.t - int(self.p.run_window_s * S)
                g.scores = [s for s in g.scores if s[0] >= horizon]
                if total - g.scores[0][1] >= self.p.run_points:
                    g.scores = [(ev.t, total)]
                    return self._pause_game(ev.game, ctx)
        return []
