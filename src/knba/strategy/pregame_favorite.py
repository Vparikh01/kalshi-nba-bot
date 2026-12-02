"""S2 ``pregame_favorite``: rest bids on the heavy favorite before tip-off (M2 lead 1).

M2 found makers who bought the heavy favorite (90c or more) in game-winner markets between 24h
and 1h before tip-off earned +6.7c per contract after fees; the trade-through replay
(``research/tradethrough.py``, reports/M4_tradethrough.md) kept +5.2c at a 92c minimum with a
one-tick improvement. This strategy quotes exactly that, on recorded order books:

* Window: from ``tip - window_start_s`` to ``tip - window_end_s`` (``MarketMeta.tip_ns``, the
  scheduled tip-off). Default 48h to tip-off (D19: the S2 sweep found the same return as 24h
  to 1h with about 20% more qualifying games). Outside it every quote is cancelled. Fills are
  held to settlement.
* Per market, the side whose best bid is at least ``min_price`` is the favorite's side (YES on
  the favorite's market, NO on the underdog's: the same bet in two books). Never both sides.
* Price: ``join`` the best bid, or ``improve`` it by one tick, never at or through the ask and
  never above ``max_price``. When our own order already is the best bid it stays (no bidding
  against ourselves; in a live book our order is part of the best bid).
* Size: up to ``max_position`` contracts per market, and ``max_game`` across the game's
  markets (positions plus resting orders), the per-game loss limit: at 92c a loss costs about
  10 wins.
* Kill rules: cancel on an invalid or stale book, as the other makers do.
"""

from __future__ import annotations

from dataclasses import dataclass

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
    TimerEvent,
)

S = 1_000_000_000


@dataclass(frozen=True)
class PregameParams:
    min_price: int = 9200
    max_price: int = 9900
    mode: str = "improve"  # join | improve
    window_start_s: int = 48 * 3600
    window_end_s: int = 0
    max_position: int = 100  # contracts per market
    max_game: int = 100  # contracts per game, both markets together
    tick: int = 100
    stale_s: float = 1800.0  # pregame books are quiet; treat as stale only after 30 min
    series: tuple[str, ...] = ("KXNBAGAME",)

    @classmethod
    def from_mapping(cls, d: dict) -> PregameParams:
        kw = {k: v for k, v in d.items() if k in cls.__dataclass_fields__}
        if "series" in kw:
            kw["series"] = tuple(kw["series"])
        return cls(**kw)


class PregameFavorite:
    name = "pregame_favorite"

    def __init__(self, params: PregameParams, *, id_prefix: str = "pgf") -> None:
        if params.mode not in ("join", "improve"):
            raise ValueError(f"mode must be join or improve, not {params.mode!r}")
        self.p = params
        self.ids = IdGen(id_prefix)
        self.last_book: dict[str, int] = {}
        self.order_market: dict[str, str] = {}

    # ------------------------------------------------------------------ helpers
    def _in_window(self, market: str, ctx: Context) -> bool:
        tip = ctx.meta(market).tip_ns
        if tip is None:
            return False
        return tip - self.p.window_start_s * S <= ctx.now < tip - self.p.window_end_s * S

    def _game_used(self, game: str, ctx: Context) -> int:
        """Contracts committed in ``game``: long positions plus resting bids (1/100 units)."""
        used = 0
        for m in ctx.markets():
            if ctx.meta(m).game != game:
                continue
            pos = ctx.position(m)
            used += pos.yes + pos.no
            used += sum(o.remaining for o in ctx.open_orders(m) if o.status != "cancel_pending")
        return used

    def _side_and_price(self, market: str, ctx: Context) -> tuple[Side, int] | None:
        top = ctx.top(market)
        for side in ("yes", "no"):
            bb = top.best_bid(side)
            if bb < self.p.min_price:
                continue
            ask = top.best_ask(side)
            mine = [
                o.price
                for o in ctx.open_orders(market)
                if o.side == side and o.status != "cancel_pending"
            ]
            if mine and max(mine) >= bb:
                return side, max(mine)  # we already are (or beat) the best bid: stay
            px = bb + (self.p.tick if self.p.mode == "improve" else 0)
            px = max(min(px, ask - self.p.tick), bb)  # improve only inside the spread
            px = min(px, self.p.max_price)
            if px < self.p.min_price or px >= ask:
                return None
            return side, px
        return None

    def _cancel_market(self, market: str, ctx: Context) -> list[Intent]:
        if any(o.status != "cancel_pending" for o in ctx.open_orders(market)):
            return [CancelAll(market)]
        return []

    def _quote(self, market: str, ctx: Context) -> list[Intent]:
        if self.p.series and ctx.meta(market).series not in self.p.series:
            return []
        top = ctx.top(market)
        if not top.valid or not self._in_window(market, ctx):
            return self._cancel_market(market, ctx)
        target = self._side_and_price(market, ctx)
        live = [o for o in ctx.open_orders(market) if o.status != "cancel_pending"]
        if target is None:
            return [Cancel(o.order_id) for o in live]
        side, px = target
        out: list[Intent] = []
        keep = None
        for o in live:
            if keep is None and o.side == side and o.price == px:
                keep = o
            else:
                out.append(Cancel(o.order_id))
        if keep is not None:
            return out
        pos = ctx.position(market)
        held = pos.yes if side == "yes" else pos.no
        room_market = self.p.max_position * SIZE_SCALE - held
        # cancelled orders free their room once the cancel lands; count them until then
        room_game = self.p.max_game * SIZE_SCALE - self._game_used(ctx.meta(market).game, ctx)
        room_game += sum(o.remaining for o in live)  # those are being replaced
        size = min(room_market, room_game)
        size -= size % SIZE_SCALE  # whole contracts
        if size <= 0 or px <= 0 or px >= ONE_DOLLAR:
            return out
        oid = self.ids()
        self.order_market[oid] = market
        out.append(Place(oid, market, side, px, size, post_only=True))
        return out

    # ------------------------------------------------------------------ events
    def on_event(self, event: Event, ctx: Context) -> list[Intent]:
        if isinstance(event, BookEvent):
            self.last_book[event.market] = event.t
            return self._quote(event.market, ctx)
        if isinstance(event, FillEvent):
            return self._quote(event.market, ctx)
        if isinstance(event, OrderUpdate):
            m = self.order_market.get(event.order_id)
            if event.status != "resting":
                self.order_market.pop(event.order_id, None)
            # requote only after a cancel; a reject would repeat at this timestamp
            if m is None or event.status != "canceled":
                return []
            return self._quote(m, ctx)
        if isinstance(event, TimerEvent):
            out: list[Intent] = []
            stale = int(self.p.stale_s * S)
            for m, t in self.last_book.items():
                if not self._in_window(m, ctx) or ctx.now - t > stale:
                    out += self._cancel_market(m, ctx)
            return out
        return []
