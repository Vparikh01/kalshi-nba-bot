"""Strategy interface shared by every broker (CLAUDE.md: one strategy implementation).

A strategy sees events and a read-only ``Context`` and returns ``Intent`` objects. It never
talks to a broker, the exchange, or the clock directly, so the same code runs in the backtest
(``sim/engine.py`` + ``broker/sim.py``), in shadow mode and against demo.

Units (money.py): prices are ints in 1/10,000 $ (``ONE_DOLLAR`` = 10_000), sizes are ints in
1/100 contract. Kalshi orders are always *bids*: ``side="yes"`` bids for YES at ``price``;
``side="no"`` bids for NO at ``price`` (a YES offer at ``ONE_DOLLAR - price``).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal, Protocol

from knba.money import ONE_DOLLAR

Side = Literal["yes", "no"]


def other(side: Side) -> Side:
    return "no" if side == "yes" else "yes"


# ----------------------------------------------------------------------------- events


@dataclass(frozen=True, slots=True)
class BookEvent:
    """The book of ``market`` changed (snapshot, delta, or became invalid)."""

    t: int
    market: str


@dataclass(frozen=True, slots=True)
class TradeEvent:
    t: int
    market: str
    yes_price: int
    count: int
    taker_side: Side  # outcome the taker bought


@dataclass(frozen=True, slots=True)
class FillEvent:
    t: int
    order_id: str
    market: str
    side: Side
    price: int
    count: int
    liquidity: Literal["maker", "taker"]
    fee_micro: int  # fee in 1e-6 $


@dataclass(frozen=True, slots=True)
class OrderUpdate:
    """Exchange response to one of our intents: accepted, rejected, or canceled."""

    t: int
    order_id: str
    status: Literal["resting", "rejected", "canceled", "filled"]
    reason: str = ""


@dataclass(frozen=True, slots=True)
class TimerEvent:
    t: int


@dataclass(frozen=True, slots=True)
class SideEvent:
    """Odds / game-state side channel (``kind`` e.g. "odds", "game"); payload is source data
    as of receive time ``t``."""

    t: int
    kind: str
    game: str
    payload: Mapping


Event = BookEvent | TradeEvent | FillEvent | OrderUpdate | TimerEvent | SideEvent


# ----------------------------------------------------------------------------- intents


@dataclass(frozen=True, slots=True)
class Place:
    order_id: str
    market: str
    side: Side
    price: int
    size: int
    post_only: bool = True
    tif: Literal["gtc", "ioc"] = "gtc"


@dataclass(frozen=True, slots=True)
class Cancel:
    order_id: str


@dataclass(frozen=True, slots=True)
class CancelAll:
    market: str | None = None  # None = every market


Intent = Place | Cancel | CancelAll


# ----------------------------------------------------------------------------- views


@dataclass(frozen=True, slots=True)
class Top:
    yes_bid: int
    yes_bid_size: int
    yes_ask: int
    yes_ask_size: int
    valid: bool

    @property
    def mid(self) -> int | None:
        if not self.valid or self.yes_bid_size == 0 or self.yes_ask_size == 0:
            return None
        return (self.yes_bid + self.yes_ask) // 2

    @property
    def micro(self) -> int | None:
        """Size-weighted micro-price (integer floor)."""
        if not self.valid or self.yes_bid_size == 0 or self.yes_ask_size == 0:
            return None
        w = self.yes_bid_size + self.yes_ask_size
        return (self.yes_bid * self.yes_ask_size + self.yes_ask * self.yes_bid_size) // w

    def best_bid(self, side: Side) -> int:
        """Best bid on ``side`` in that side's price units (0 if none)."""
        if side == "yes":
            return self.yes_bid if self.yes_bid_size else 0
        return ONE_DOLLAR - self.yes_ask if self.yes_ask_size else 0

    def best_ask(self, side: Side) -> int:
        """Lowest price at which ``side`` can be bought now (ONE_DOLLAR if none)."""
        return ONE_DOLLAR - self.best_bid(other(side))


@dataclass(frozen=True, slots=True)
class OrderView:
    order_id: str
    market: str
    side: Side
    price: int
    size: int
    remaining: int
    status: Literal["pending", "resting", "cancel_pending"]


@dataclass(frozen=True, slots=True)
class MarketMeta:
    market: str
    series: str
    game: str  # shared key of all markets of one NBA game, e.g. "26NOV28MIANYK"
    fee_type: str
    fee_multiplier: str = "1"
    close_ns: int | None = None
    tip_ns: int | None = None  # scheduled tip-off, known before the game (Kalshi milestone)


@dataclass(slots=True)
class Position:
    yes: int = 0  # contracts held (1/100 units)
    no: int = 0
    cost_micro: int = 0  # cash paid for contracts, 1e-6 $
    fees_micro: int = 0

    @property
    def net_yes(self) -> int:
        """Net YES exposure: one YES and one NO together are a riskless $1."""
        return self.yes - self.no


class Context(Protocol):
    now: int

    def top(self, market: str) -> Top: ...
    def depth(self, market: str, side: Side) -> Sequence[tuple[int, int]]: ...
    def position(self, market: str) -> Position: ...
    def open_orders(self, market: str | None = None) -> Sequence[OrderView]: ...
    def meta(self, market: str) -> MarketMeta: ...
    def markets(self) -> Sequence[str]: ...


class Strategy(Protocol):
    name: str

    def on_event(self, event: Event, ctx: Context) -> list[Intent]: ...


@dataclass
class IdGen:
    prefix: str
    n: int = field(default=0)

    def __call__(self) -> str:
        self.n += 1
        return f"{self.prefix}-{self.n}"


def tick_floor(p: int, tick: int) -> int:
    return (p // tick) * tick


def tick_ceil(p: int, tick: int) -> int:
    return -((-p) // tick) * tick
