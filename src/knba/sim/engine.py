"""Event-driven backtest engine (docs/sim.md).

Two copies of every book exist:
* the **exchange** copy (``SimExchange``) applies recorded rows at their receive time and
  decides fills;
* the **strategy** copy applies the same rows only when they are *delivered* (receive time +
  feed latency), so a strategy can never read data it would not yet have (CLAUDE.md
  no-look-ahead rule).

Orders and cancels reach the exchange after the latency model's delay; the order can fill in
between. Fills and order updates are delivered back to the strategy with feed latency.

Everything is deterministic for a given input, config and seed.
"""

from __future__ import annotations

import heapq
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field

from knba.broker.base import LocalState
from knba.broker.sim import SimExchange
from knba.data.curate import Book
from knba.sim.latency import Latency
from knba.strategy import risk
from knba.strategy.base import (
    BookEvent,
    Cancel,
    CancelAll,
    Event,
    FillEvent,
    Intent,
    MarketMeta,
    OrderUpdate,
    OrderView,
    Place,
    Position,
    Side,
    SideEvent,
    Strategy,
    TimerEvent,
    Top,
    TradeEvent,
)

S = 1_000_000_000
MAX_SAME_T_EVENTS = 100_000  # a same-timestamp storm this large is a strategy/engine loop


@dataclass(frozen=True)
class MarketRow:
    """One input record in time order: a curated ``book_events`` row ("book"), a ``trades``
    row ("trade"), or a side-channel event ("side")."""

    t: int
    kind: str
    data: dict | SideEvent


class _View:
    """Strategy-side Context: delayed books + LocalState."""

    def __init__(self, meta: Callable[[str], MarketMeta], local: LocalState) -> None:
        self.now = 0
        self.books: dict[str, Book] = {}
        self._meta = meta
        self.local = local

    def apply(self, row: dict) -> None:
        m, kind = row["market"], row["kind"]
        b = self.books.get(m)
        if b is None:
            b = self.books[m] = Book()
        if kind == "snapshot":
            b.yes, b.no = {}, {}
            b.valid = b.known = True
        elif kind in ("level", "delta"):
            lv = b.yes if row["side"] == "yes" else b.no
            if row["size_after"] <= 0:
                lv.pop(row["price"], None)
            else:
                lv[row["price"]] = row["size_after"]
        elif kind == "invalid":
            b.valid = False

    def top(self, market: str) -> Top:
        b = self.books.get(market)
        if b is None:
            return Top(0, 0, 10_000, 0, False)
        return Top(*b.top(), b.valid and b.known)

    def depth(self, market: str, side: Side) -> Sequence[tuple[int, int]]:
        b = self.books.get(market)
        if b is None:
            return []
        lv = b.yes if side == "yes" else b.no
        return sorted(lv.items(), reverse=True)

    def position(self, market: str) -> Position:
        return self.local.position(market)

    def open_orders(self, market: str | None = None) -> Sequence[OrderView]:
        return self.local.open_orders(market)

    def meta(self, market: str) -> MarketMeta:
        return self._meta(market)

    def markets(self) -> Sequence[str]:
        return sorted(self.books)


@dataclass
class RunResult:
    fills: list[dict]
    settlement: dict[str, dict]
    equity: list[tuple[int, int]]  # (t, mark-to-mid net equity micro-$)
    inventory: list[tuple[int, str, int]]  # (t, market, net_yes) at each fill
    mids: dict[str, tuple[list[int], list[int]]]
    rejects: dict[str, int] = field(default_factory=dict)
    events: int = 0


class Backtest:
    def __init__(
        self,
        strategy: Strategy,
        exchange: SimExchange,
        latency: Latency,
        *,
        limits: risk.RiskLimits,
        timer_ms: int = 1000,
        equity_every_s: int = 60,
    ) -> None:
        self.strategy = strategy
        self.ex = exchange
        self.lat = latency
        self.limits = limits
        self.timer_ns = timer_ms * 1_000_000
        self.equity_ns = equity_every_s * S
        self.local = LocalState()
        self.view = _View(exchange.meta, self.local)
        self._heap: list = []
        self._seq = 0  # heap tie-breaker (a plain int so the engine pickles)
        self.rejects: dict[str, int] = {}
        self.equity: list[tuple[int, int]] = []
        self.inventory: list[tuple[int, str, int]] = []
        self._n = 0
        self._last_t: int | None = None
        self._next_eq: int | None = None
        self._snap: tuple[str, int, int] | None = None  # (market, t, feed_t) of an open snapshot

    # ------------------------------------------------------------------ scheduling
    def _at(self, t: int, kind: str, payload) -> None:
        self._seq += 1
        heapq.heappush(self._heap, (t, self._seq, kind, payload))

    def _drain(self, until: int) -> None:
        same_t, last = 0, None
        while self._heap and self._heap[0][0] <= until:
            t, _, kind, payload = heapq.heappop(self._heap)
            same_t = same_t + 1 if t == last else 0
            last = t
            if same_t > MAX_SAME_T_EVENTS:
                raise RuntimeError(
                    f"over {MAX_SAME_T_EVENTS} simulator events at the same timestamp {t}: "
                    f"the strategy is likely re-sending an intent the simulator rejects"
                )
            self.ex.expire(t)
            if kind == "deliver":
                self._deliver(t, payload)
            elif kind == "deliver_row":
                row, ev = payload
                self.view.apply(row)
                if ev is not None:
                    self._deliver(t, ev)
            elif kind == "arrive":
                upd, fills = self.ex.arrive_place(t, payload)
                self._emit(t, [*fills, upd])
            elif kind == "cancel":
                upd = self.ex.arrive_cancel(t, payload)
                if upd is not None:
                    self._emit(t, [upd])
            elif kind == "timer":
                self._deliver(t, TimerEvent(t))
                self._at(t + self.timer_ns, "timer", None)

    def _emit(self, t: int, events: Iterable[Event]) -> None:
        d = t + self.lat.feed()
        for ev in events:
            if isinstance(ev, FillEvent):
                self.inventory.append((t, ev.market, self.ex.position(ev.market).net_yes))
            self._at(d, "deliver", ev)

    def _deliver(self, t: int, ev: Event) -> None:
        self.view.now = t
        if isinstance(ev, FillEvent):
            self.local.on_fill(ev)
        elif isinstance(ev, OrderUpdate):
            self.local.on_update(ev)
        intents = self.strategy.on_event(ev, self.view)
        if intents:
            self._send(t, intents)

    # ------------------------------------------------------------------ order path
    def _game_exposure(self, game: str) -> tuple[int, int]:
        net = sum(
            abs(p.net_yes)
            for m, p in self.local.positions.items()
            if self.view.meta(m).game == game
        )
        opn = sum(
            o.remaining for o in self.local.open_orders() if self.view.meta(o.market).game == game
        )
        return net, opn

    def _send(self, t: int, intents: list[Intent]) -> None:
        for it in intents:
            if isinstance(it, Place):
                game = self.view.meta(it.market).game
                why = risk.check(
                    it,
                    limits=self.limits,
                    position=self.local.position(it.market),
                    open_orders=self.local.open_orders(),
                    game_net=lambda g=game: self._game_exposure(g)[0],
                    game_open=lambda g=game: self._game_exposure(g)[1],
                    realized_loss_micro=self._loss_micro(),
                )
                if why is not None:
                    self.rejects[why] = self.rejects.get(why, 0) + 1
                    self._deliver_soon(t, OrderUpdate(t, it.order_id, "rejected", why))
                    continue
                self.local.on_sent(it)
                self._at(t + self.lat.order(), "arrive", it)
            elif isinstance(it, Cancel):
                self.local.on_cancel_sent(it.order_id)
                self._at(t + self.lat.cancel(), "cancel", it.order_id)
            elif isinstance(it, CancelAll):
                for o in self.local.open_orders(it.market):
                    if o.status != "cancel_pending":
                        self.local.on_cancel_sent(o.order_id)
                        self._at(t + self.lat.cancel(), "cancel", o.order_id)

    def _loss_micro(self) -> int:
        """Current loss for the daily-loss limit, marked to the strategy's own (delayed) mids.
        One backtest run covers one game, so "daily" is per run here."""
        total = 0
        for m, p in self.local.positions.items():
            mid = self.view.top(m).mid
            if mid is None:
                continue
            value = p.yes * mid + p.no * (10_000 - mid)
            total += value - p.cost_micro - p.fees_micro
        return max(-total, 0)

    def _deliver_soon(self, t: int, ev: Event) -> None:
        self._at(t, "deliver", ev)

    # ------------------------------------------------------------------ main loop
    def _sample_equity(self, t: int) -> None:
        total = 0
        for m, p in self.ex.positions.items():
            mid = self.ex.last_mid(m)
            mid = 5_000 if mid is None else mid
            total += p.yes * mid + p.no * (10_000 - mid) - p.cost_micro - p.fees_micro
        self.equity.append((t, total))

    def step(self, r: MarketRow) -> None:
        """Process one input row. Rows must come in time order. ``run`` is ``step`` over every
        row then ``finish``; the shadow broker calls ``step`` as rows arrive live, so all loop
        state lives on ``self`` (picklable between rows)."""
        if self._last_t is None:
            self._at(r.t + self.timer_ns, "timer", None)
            self._next_eq = r.t + self.equity_ns
        snap = self._snap
        cont = (
            snap is not None
            and r.kind == "book"
            and r.data["kind"] == "level"
            and (r.data["market"], r.t) == snap[:2]
        )
        if snap is not None and not cont:
            # a snapshot is announced only once all of its levels are applied
            self._at(snap[2], "deliver", BookEvent(snap[2], snap[0]))
            self._snap = None
        # never let an order arrive in the middle of a snapshot's levels
        self._drain(r.t - 1 if cont else r.t)
        self.ex.expire(r.t)
        feed_t = r.t + self.lat.feed()
        if r.kind == "book":
            row = r.data
            self.ex.apply_book_row(r.t, row)
            if row["kind"] in ("snapshot", "level"):
                self._at(feed_t, "deliver_row", (row, None))
                if row["kind"] == "snapshot":
                    self._snap = (row["market"], r.t, feed_t)
            else:
                self._at(feed_t, "deliver_row", (row, BookEvent(feed_t, row["market"])))
        elif r.kind == "trade":
            d = r.data
            if not d.get("is_block_trade"):
                fills = self.ex.apply_trade(
                    r.t, d["market"], d["yes_price"], d["count"], d["taker_outcome_side"]
                )
                self._emit(r.t, fills)
                self._at(
                    feed_t,
                    "deliver",
                    TradeEvent(
                        feed_t, d["market"], d["yes_price"], d["count"], d["taker_outcome_side"]
                    ),
                )
        elif r.kind == "side":
            self._at(feed_t, "deliver", r.data)
        while self._next_eq is not None and r.t >= self._next_eq:
            self._sample_equity(self._next_eq)
            self._next_eq += self.equity_ns
        self._last_t = r.t
        self._n += 1

    def finish(self, results: dict[str, str | None]) -> RunResult:
        if self._snap is not None:
            self._at(self._snap[2], "deliver", BookEvent(self._snap[2], self._snap[0]))
            self._snap = None
        if self._last_t is not None:
            # flush pending deliveries/arrivals, but stop the timer chain
            end = self._last_t + 10 * S
            self._heap = [h for h in self._heap if h[2] != "timer"]
            heapq.heapify(self._heap)
            self._drain(end)
            self._sample_equity(end)
        return RunResult(
            fills=self.ex.fills,
            settlement=self.ex.settle(results),
            equity=self.equity,
            inventory=self.inventory,
            mids=self.ex.mids,
            rejects=self.rejects,
            events=self._n,
        )

    def run(self, rows: Iterable[MarketRow], results: dict[str, str | None]) -> RunResult:
        for r in rows:
            self.step(r)
        return self.finish(results)
