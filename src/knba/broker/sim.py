"""Simulated exchange for backtests: replayed L2 books plus our virtual orders.

Fill rules (docs/sim.md):
* A resting bid on ``side`` at price ``p`` can fill only when a recorded trade's taker sold
  into that side: a trade with ``taker_side=no`` at ``yes_price=P`` hits YES bids at P, and
  ``taker_side=yes`` hits NO bids at ``ONE_DOLLAR - P``.
* If our price is better than the trade price we are ahead of the whole displayed queue and
  fill up to the trade size. At the same price the queue model decides (``sim/queue.py``).
* Orders arriving at the exchange are checked against the replayed book: a post-only order that
  would cross is rejected; a taking order walks the opposite side's displayed depth.
* Our fills never change the replayed book (optimistic, documented).

Fees come only from ``sim/fees.py`` (CLAUDE.md). Money is integer micro-dollars throughout:
price (1e-4 $) x size (1e-2 contract) = 1e-6 $.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field

from knba.data.curate import Book
from knba.money import ONE_DOLLAR
from knba.sim.fees import FeeSchedule, Rounding
from knba.sim.queue import (
    LevelFlow,
    QueueModel,
    QueueState,
    apply_cancel,
    fifo_fill,
    prorata_fill,
)
from knba.strategy.base import FillEvent, MarketMeta, OrderUpdate, Place, Position, Side, other

MICRO_PER_UNIT_DOLLAR = 10_000  # $1 on one 1/100 contract = 1e4 micro-dollars


@dataclass(slots=True)
class SimOrder:
    place: Place
    placed_t: int
    remaining: int
    q: QueueState
    status: str = "resting"


@dataclass
class SimExchange:
    fees: FeeSchedule
    meta: Callable[[str], MarketMeta]
    queue_model: QueueModel = "fifo"
    match_window_ns: int = 500_000_000
    fee_rounding: Rounding = "exact"
    books: dict[str, Book] = field(default_factory=dict)
    orders: dict[str, SimOrder] = field(default_factory=dict)
    positions: dict[str, Position] = field(default_factory=dict)
    flows: dict[tuple[str, str, int], LevelFlow] = field(default_factory=dict)
    mids: dict[str, tuple[list[int], list[int]]] = field(default_factory=dict)
    fills: list[dict] = field(default_factory=list)
    _snap_prev: dict[str, int] = field(default_factory=dict)

    # ------------------------------------------------------------------ book replay
    def book(self, market: str) -> Book:
        b = self.books.get(market)
        if b is None:
            b = self.books[market] = Book()
        return b

    def _levels(self, market: str, side: str) -> dict[int, int]:
        b = self.book(market)
        return b.yes if side == "yes" else b.no

    def _level_orders(self, market: str, side: str, price: int) -> list[SimOrder]:
        return [
            o
            for o in self.orders.values()
            if o.place.market == market and o.place.side == side and o.place.price == price
        ]

    def _record_mid(self, t: int, market: str) -> None:
        b = self.book(market)
        if not (b.valid and b.known and b.yes and b.no):
            return
        bid, _, ask, _ = b.top()
        mid = (bid + ask) // 2
        times, vals = self.mids.setdefault(market, ([], []))
        if not vals or vals[-1] != mid:
            times.append(t)
            vals.append(mid)

    def apply_book_row(self, t: int, row: dict) -> None:
        m, kind = row["market"], row["kind"]
        b = self.book(m)
        if kind == "snapshot":
            b.yes, b.no = {}, {}
            b.valid = b.known = True
            # Queue ahead can't exceed what the new snapshot displays at our price; a level
            # absent from the snapshot means nobody is ahead of us any more.
            for o in self.orders.values():
                if o.place.market == m:
                    self._snap_prev[o.place.order_id] = o.q.ahead
                    o.q.ahead = 0
        elif kind == "level":
            self._levels(m, row["side"])[row["price"]] = row["size_after"]
            for o in self._level_orders(m, row["side"], row["price"]):
                prev = self._snap_prev.pop(o.place.order_id, o.q.ahead)
                o.q.ahead = min(prev, row["size_after"])
        elif kind == "delta":
            levels = self._levels(m, row["side"])
            before = levels.get(row["price"], 0)
            if row["size_after"] <= 0:
                levels.pop(row["price"], None)
            else:
                levels[row["price"]] = row["size_after"]
            key = (m, row["side"], row["price"])
            if row["delta"] < 0 and key in self.flows:
                self.flows[key].on_decrease(t, -row["delta"], before)
        elif kind == "invalid":
            b.valid = False
        self._record_mid(t, m)

    def expire(self, now: int) -> None:
        """Apply cancels whose trade-pairing window has passed."""
        for key, flow in list(self.flows.items()):
            for size, before in flow.expire(now):
                for o in self._level_orders(*key):
                    apply_cancel(o.q, size, before)

    # ------------------------------------------------------------------ trades -> fills
    def apply_trade(self, t: int, market: str, yes_price: int, count: int, taker_side: Side):
        rest_side: Side = other(taker_side)
        lvl = yes_price if rest_side == "yes" else ONE_DOLLAR - yes_price
        key = (market, rest_side, lvl)
        if key in self.flows:
            self.flows[key].on_trade(t, count)
        mine = sorted(
            (
                o
                for o in self.orders.values()
                if o.place.market == market and o.place.side == rest_side and o.place.price >= lvl
            ),
            key=lambda o: (-o.place.price, o.placed_t, o.place.order_id),
        )
        out: list[FillEvent] = []
        avail = count
        for o in mine:
            if avail <= 0:
                break
            if o.place.price > lvl:
                n = min(o.remaining, avail)
            elif self.queue_model == "fifo":
                n = fifo_fill(o.q, avail, o.remaining)
            else:
                n = prorata_fill(self._levels(market, rest_side).get(lvl, 0), avail, o.remaining)
            if n > 0:
                avail -= n
                out.append(self._fill(t, o, o.place.price, n, "maker"))
        return out

    # ------------------------------------------------------------------ order entry
    def arrive_place(self, t: int, p: Place) -> tuple[OrderUpdate, list[FillEvent]]:
        b = self.book(p.market)
        if not (b.valid and b.known):
            return OrderUpdate(t, p.order_id, "rejected", "sim: book unknown"), []
        opp = self._levels(p.market, other(p.side))
        best_ask = ONE_DOLLAR - max(opp) if opp else ONE_DOLLAR
        fills: list[FillEvent] = []
        remaining = p.size
        if p.price >= best_ask:
            if p.post_only:
                return OrderUpdate(t, p.order_id, "rejected", "post_only_cross"), []
            o = SimOrder(p, t, remaining, QueueState(0))
            for q in sorted(opp, reverse=True):
                exec_price = ONE_DOLLAR - q
                if exec_price > p.price or remaining <= 0:
                    break
                n = min(remaining, opp[q])
                remaining -= n
                o.remaining = remaining
                fills.append(self._fill(t, o, exec_price, n, "taker"))
            if remaining <= 0:
                return OrderUpdate(t, p.order_id, "filled"), fills
        if p.tif == "ioc":
            return OrderUpdate(t, p.order_id, "canceled", "ioc remainder"), fills
        ahead = self._levels(p.market, p.side).get(p.price, 0)
        self.orders[p.order_id] = SimOrder(p, t, remaining, QueueState(ahead))
        key = (p.market, p.side, p.price)
        if key not in self.flows:
            self.flows[key] = LevelFlow(self.match_window_ns)
        return OrderUpdate(t, p.order_id, "resting"), fills

    def arrive_cancel(self, t: int, order_id: str) -> OrderUpdate | None:
        o = self.orders.pop(order_id, None)
        if o is None:
            return None  # already filled or gone
        self._drop_flow_if_unused(o)
        return OrderUpdate(t, order_id, "canceled")

    def _drop_flow_if_unused(self, o: SimOrder) -> None:
        key = (o.place.market, o.place.side, o.place.price)
        if not self._level_orders(*key):
            self.flows.pop(key, None)

    # ------------------------------------------------------------------ accounting
    def position(self, market: str) -> Position:
        p = self.positions.get(market)
        if p is None:
            p = self.positions[market] = Position()
        return p

    def _fill(self, t: int, o: SimOrder, price: int, n: int, liq: str) -> FillEvent:
        meta = self.meta(o.place.market)
        ft, mult = self.fees.resolve(meta.series, meta.fee_type, meta.fee_multiplier)
        fee = self.fees.fee(ft, liq, price, n, multiplier=mult, rounding=self.fee_rounding)
        fee_micro = int(fee * 1_000_000)
        nomaker = (
            0
            if liq == "maker"
            else fee_micro  # zero-maker-fee counterfactual changes only maker fills
        )
        pos = self.position(o.place.market)
        if o.place.side == "yes":
            pos.yes += n
        else:
            pos.no += n
        pos.cost_micro += price * n
        pos.fees_micro += fee_micro
        if liq == "maker":
            o.remaining -= n
            if o.remaining <= 0 and o.place.order_id in self.orders:
                del self.orders[o.place.order_id]
                self._drop_flow_if_unused(o)
        self.fills.append(
            {
                "t": t,
                "order_id": o.place.order_id,
                "market": o.place.market,
                "game": meta.game,
                "series": meta.series,
                "side": o.place.side,
                "price": price,
                "count": n,
                "liquidity": liq,
                "fee_micro": fee_micro,
                "fee_nomaker_micro": nomaker,
            }
        )
        pl = o.place
        return FillEvent(t, pl.order_id, pl.market, pl.side, price, n, liq, fee_micro)

    def last_mid(self, market: str) -> int | None:
        v = self.mids.get(market)
        return v[1][-1] if v and v[1] else None

    def settle(self, results: dict[str, str | None]) -> dict[str, dict]:
        """Per-market PnL in micro-dollars. ``results[m]`` is "yes"/"no", or None to mark to
        the last valid mid (flagged ``marked``)."""
        out = {}
        for m, pos in self.positions.items():
            r = results.get(m)
            if r == "yes":
                value, marked = pos.yes * MICRO_PER_UNIT_DOLLAR, False
            elif r == "no":
                value, marked = pos.no * MICRO_PER_UNIT_DOLLAR, False
            else:
                mid = self.last_mid(m)
                mid = ONE_DOLLAR // 2 if mid is None else mid
                value, marked = pos.yes * mid + pos.no * (ONE_DOLLAR - mid), True
            out[m] = {
                "yes": pos.yes,
                "no": pos.no,
                "cost_micro": pos.cost_micro,
                "fees_micro": pos.fees_micro,
                "value_micro": value,
                "gross_micro": value - pos.cost_micro,
                "net_micro": value - pos.cost_micro - pos.fees_micro,
                "marked": marked,
                "result": r,
            }
        return out
