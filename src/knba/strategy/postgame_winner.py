"""S3 ``postgame_winner``: rest bids on the decided winner after the final buzzer (M2 lead 2).

M2 found makers buying the favorite at 90c or more in the last 10 minutes before market close
earned +2.4 to +2.7c per contract after fees, and that this window is mostly *after* the game
has ended (game markets close a median 164 minutes after tip-off): people sell contracts on
decided outcomes at 96-99c. This strategy only bids once the game is over:

* Trigger: a ``SideEvent(kind="game")`` with ``completed`` true and unequal scores (ESPN
  scoreboard). The winner's code (``home_team``/``away_team``) picks the books: YES on the
  winner's market, NO on the loser's market (the same claim in two books).
* Guard: bid only where the market agrees, i.e. the winning side's best bid is already at least
  ``min_price``. A wrong or premature "final" from the feed then finds no agreeing book.
* Price: ``improve`` (best bid plus one tick) or ``join``, never at or through the ask, never
  above ``max_price`` (99c leaves 1c gross, about 0.98c after the maker fee at 99c).
* Size: up to ``max_position`` contracts per market. Fills are held to settlement.
* Risk: the remaining risk is a result correction after the buzzer and capital locked until
  settlement. A correction would show up as a later game event that is no longer final, or
  final with the other winner: all quotes are cancelled then.
"""

from __future__ import annotations

from dataclasses import dataclass

from knba.money import SIZE_SCALE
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
)


@dataclass(frozen=True)
class PostgameParams:
    min_price: int = 9500
    max_price: int = 9900
    mode: str = "improve"  # join | improve
    max_position: int = 100  # contracts per market
    tick: int = 100
    series: tuple[str, ...] = ("KXNBAGAME",)

    @classmethod
    def from_mapping(cls, d: dict) -> PostgameParams:
        kw = {k: v for k, v in d.items() if k in cls.__dataclass_fields__}
        if "series" in kw:
            kw["series"] = tuple(kw["series"])
        return cls(**kw)


def market_team(market: str) -> str:
    """``KXNBAGAME-26NOV29LACGSW-GSW`` -> ``GSW`` (the team whose win the market's YES pays)."""
    return market.rsplit("-", 1)[-1]


class PostgameWinner:
    name = "postgame_winner"

    def __init__(self, params: PostgameParams, *, id_prefix: str = "pgw") -> None:
        if params.mode not in ("join", "improve"):
            raise ValueError(f"mode must be join or improve, not {params.mode!r}")
        self.p = params
        self.ids = IdGen(id_prefix)
        self.winner: dict[str, str] = {}  # game -> winning team code, while final
        self.order_market: dict[str, str] = {}

    def _side(self, market: str, ctx: Context) -> Side | None:
        meta = ctx.meta(market)
        if self.p.series and meta.series not in self.p.series:
            return None
        w = self.winner.get(meta.game)
        if w is None:
            return None
        return "yes" if market_team(market) == w else "no"

    def _quote(self, market: str, ctx: Context) -> list[Intent]:
        side = self._side(market, ctx)
        live = [o for o in ctx.open_orders(market) if o.status != "cancel_pending"]
        top = ctx.top(market)
        if side is None or not top.valid:
            return [CancelAll(market)] if live else []
        bb, ask = top.best_bid(side), top.best_ask(side)
        if bb < self.p.min_price:
            return [Cancel(o.order_id) for o in live]
        mine = [o for o in live if o.side == side]
        if mine and max(o.price for o in mine) >= bb:
            return [Cancel(o.order_id) for o in live if o.side != side]  # already best: stay
        px = bb + (self.p.tick if self.p.mode == "improve" else 0)
        px = min(max(min(px, ask - self.p.tick), bb), self.p.max_price)
        if px < self.p.min_price or px >= ask:
            return [Cancel(o.order_id) for o in live]
        out: list[Intent] = [Cancel(o.order_id) for o in live]
        pos = ctx.position(market)
        held = pos.yes if side == "yes" else pos.no
        size = self.p.max_position * SIZE_SCALE - held
        size -= size % SIZE_SCALE
        if size > 0:
            oid = self.ids()
            self.order_market[oid] = market
            out.append(Place(oid, market, side, px, size, post_only=True))
        return out

    def _game_event(self, ev: SideEvent, ctx: Context) -> list[Intent]:
        p = ev.payload
        home, away = p.get("home"), p.get("away")
        final = bool(p.get("completed")) and home is not None and away is not None
        new = None
        if final and int(home) != int(away):
            new = p.get("home_team") if int(home) > int(away) else p.get("away_team")
        old = self.winner.get(ev.game)
        if new == old:
            return []
        if new is None:
            self.winner.pop(ev.game, None)
        else:
            self.winner[ev.game] = new
        out: list[Intent] = []
        for m in ctx.markets():
            if ctx.meta(m).game == ev.game:
                out += self._quote(m, ctx)
        return out

    def on_event(self, event: Event, ctx: Context) -> list[Intent]:
        if isinstance(event, SideEvent):
            return self._game_event(event, ctx) if event.kind == "game" else []
        if isinstance(event, BookEvent | FillEvent):
            if ctx.meta(event.market).game not in self.winner:
                return []
            return self._quote(event.market, ctx)
        if isinstance(event, OrderUpdate):
            m = self.order_market.get(event.order_id)
            if event.status != "resting":
                self.order_market.pop(event.order_id, None)
            if m is None or event.status != "canceled":
                return []
            return self._quote(m, ctx)
        return []
