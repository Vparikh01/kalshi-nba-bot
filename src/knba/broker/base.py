"""What every broker shares: the strategy-side view of its own orders and positions.

``LocalState`` is updated only from what the strategy has *been told* (its own intents, order
updates and fills as delivered), never from exchange internals, so the strategy has no
look-ahead in the backtest and the same bookkeeping can be reconciled against the exchange in
demo (PLAN M5).
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Protocol

from knba.strategy.base import (
    FillEvent,
    Intent,
    OrderUpdate,
    OrderView,
    Place,
    Position,
)


@dataclass(slots=True)
class _Local:
    place: Place
    remaining: int
    status: str  # pending | resting | cancel_pending


@dataclass
class LocalState:
    orders: dict[str, _Local] = field(default_factory=dict)
    positions: dict[str, Position] = field(default_factory=dict)

    def position(self, market: str) -> Position:
        p = self.positions.get(market)
        if p is None:
            p = self.positions[market] = Position()
        return p

    def open_orders(self, market: str | None = None) -> Sequence[OrderView]:
        out = []
        for oid, o in self.orders.items():
            if market is None or o.place.market == market:
                p = o.place
                out.append(OrderView(oid, p.market, p.side, p.price, p.size, o.remaining, o.status))
        return out

    def on_sent(self, place: Place) -> None:
        self.orders[place.order_id] = _Local(place, place.size, "pending")

    def on_cancel_sent(self, order_id: str) -> None:
        o = self.orders.get(order_id)
        if o is not None:
            o.status = "cancel_pending"

    def on_update(self, u: OrderUpdate) -> None:
        o = self.orders.get(u.order_id)
        if o is None:
            return
        if u.status == "resting":
            if o.status == "pending":
                o.status = "resting"
        else:
            self.orders.pop(u.order_id, None)

    def on_fill(self, f: FillEvent) -> None:
        pos = self.position(f.market)
        if f.side == "yes":
            pos.yes += f.count
        else:
            pos.no += f.count
        pos.cost_micro += f.price * f.count
        pos.fees_micro += f.fee_micro
        o = self.orders.get(f.order_id)
        if o is not None:
            o.remaining -= f.count
            if o.remaining <= 0:
                self.orders.pop(f.order_id, None)


class Broker(Protocol):
    """Sends intents somewhere (simulated exchange, nowhere for shadow, demo API)."""

    def send(self, intents: Iterable[Intent], now: int) -> None: ...
