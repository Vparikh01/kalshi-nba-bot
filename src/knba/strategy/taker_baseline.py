"""S0 ``taker_baseline``: cross the spread when fair value beats the price by more than the
taker fee plus a buffer (PLAN M4). With the book's own micro-price as fair value it almost
never trades; with a model fair value it measures whether the model's edge pays a taker.
Expected to lose; it is a sanity check of the simulator and the fee path.
"""

from __future__ import annotations

import math
from collections.abc import Callable
from dataclasses import dataclass

from knba.money import ONE_DOLLAR, SIZE_SCALE
from knba.sim.fees import FeeSchedule
from knba.strategy.base import BookEvent, Context, Event, IdGen, Intent, Place, Top


@dataclass(frozen=True)
class TakerParams:
    size: int = 1000  # 10 contracts
    buffer: int = 100  # 1c beyond the fee
    max_position: int = 50  # contracts
    series: tuple[str, ...] = ()

    @classmethod
    def from_mapping(cls, d: dict) -> TakerParams:
        kw = {k: v for k, v in d.items() if k in cls.__dataclass_fields__}
        if "series" in kw:
            kw["series"] = tuple(kw["series"])
        return cls(**kw)


class TakerBaseline:
    name = "taker_baseline"

    def __init__(
        self,
        params: TakerParams,
        fees: FeeSchedule,
        *,
        fair_fn: Callable[[str, Top, Context], int | None] | None = None,
    ) -> None:
        self.p = params
        self.fees = fees
        self.fair_fn = fair_fn
        self.ids = IdGen("tkb")

    def _fee_per_contract(self, ctx: Context, market: str, price: int) -> int:
        """Taker fee for one contract at ``price``, in price units (1e-4 $), rounded up."""
        m = ctx.meta(market)
        ft, mult = self.fees.resolve(m.series, m.fee_type, m.fee_multiplier)
        fee = self.fees.fee(ft, "taker", price, SIZE_SCALE, multiplier=mult)
        return math.ceil(fee * ONE_DOLLAR)  # Decimal // truncates toward zero; ceil is exact

    def on_event(self, event: Event, ctx: Context) -> list[Intent]:
        if not isinstance(event, BookEvent):
            return []
        m = event.market
        if self.p.series and ctx.meta(m).series not in self.p.series:
            return []
        top = ctx.top(m)
        fair = self.fair_fn(m, top, ctx) if self.fair_fn else top.micro
        if fair is None or ctx.open_orders(m):
            return []
        net_c = ctx.position(m).net_yes // SIZE_SCALE
        for side, value in (("yes", fair), ("no", ONE_DOLLAR - fair)):
            ask = top.best_ask(side)
            if ask >= ONE_DOLLAR:
                continue
            if (side == "yes" and net_c >= self.p.max_position) or (
                side == "no" and net_c <= -self.p.max_position
            ):
                continue
            edge = value - ask
            if edge > self._fee_per_contract(ctx, m, ask) + self.p.buffer:
                return [Place(self.ids(), m, side, ask, self.p.size, post_only=False, tif="ioc")]
        return []
