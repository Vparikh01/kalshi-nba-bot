"""Pre-trade risk checks shared by every broker (PLAN M4, ``strategy/risk.py``).

The broker calls ``check`` before an order leaves the process. Limits come from the caller:
backtests pass the strategy config's ``risk`` block; demo/live load ``config/risk.yaml``
(all zero until set deliberately, so nothing can be placed there by default).

Exposure counts worst case: current net position plus every open order that would add to it.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from pathlib import Path

from knba.config import load_yaml
from knba.money import ONE_DOLLAR, SIZE_SCALE
from knba.strategy.base import OrderView, Place, Position


@dataclass(frozen=True)
class RiskLimits:
    max_contracts_per_market: int = 0  # whole contracts
    max_contracts_per_game: int = 0
    max_open_orders: int = 0
    max_daily_loss_dollars: int = 0
    min_price: int = 100  # never bid below 1c or above 99c
    max_price: int = ONE_DOLLAR - 100

    @classmethod
    def from_mapping(cls, d: dict) -> RiskLimits:
        known = {k: d[k] for k in cls.__dataclass_fields__ if k in d}
        return cls(**{k: int(str(v)) for k, v in known.items()})

    @classmethod
    def load(cls, path: str | Path = "config/risk.yaml") -> RiskLimits:
        return cls.from_mapping(load_yaml(path) or {})


def _signed(side: str, size: int) -> int:
    return size if side == "yes" else -size


def check(
    order: Place,
    *,
    limits: RiskLimits,
    position: Position,
    open_orders: Iterable[OrderView],
    game_net: Callable[[], int],
    game_open: Callable[[], int],
    realized_loss_micro: int,
) -> str | None:
    """Return a rejection reason, or None if the order may be sent.

    ``game_net``/``game_open`` give the game's summed absolute net exposure and absolute open
    adding size (1/100 contracts), computed lazily by the broker.
    """
    if order.size <= 0:
        return "size must be positive"
    if not limits.min_price <= order.price <= limits.max_price:
        return f"price {order.price} outside [{limits.min_price}, {limits.max_price}]"
    orders = list(open_orders)
    if len(orders) + 1 > limits.max_open_orders:
        return "max_open_orders"
    if limits.max_daily_loss_dollars <= 0 or realized_loss_micro >= (
        limits.max_daily_loss_dollars * 1_000_000
    ):
        return "max_daily_loss"
    net = position.net_yes
    same_dir = sum(o.remaining for o in orders if o.market == order.market and o.side == order.side)
    worst = abs(net + _signed(order.side, same_dir + order.size))
    if worst > limits.max_contracts_per_market * SIZE_SCALE:
        return "max_contracts_per_market"
    if game_net() + game_open() + order.size > limits.max_contracts_per_game * SIZE_SCALE:
        return "max_contracts_per_game"
    return None
