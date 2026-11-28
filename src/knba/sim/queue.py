"""Queue-position models for our simulated resting orders (PLAN M4 ``queue.py``).

Kalshi matches by price-time priority (docs/decisions.md, PLAN §6 Q1), so the default model is
FIFO: an order joins *behind* the displayed size at its price. The size ahead of us shrinks only

* on trades at that price (taker flow consumes the queue front first), and
* on size decreases not explained by trades (cancels), assigned pro rata: a cancel of ``d``
  from a level of size ``L`` removes ``d * ahead / L`` from the size ahead of us.

Kalshi sends a trade and the matching ``orderbook_delta`` as separate messages, in either
order. ``LevelFlow`` pairs them: a decrease is held for ``match_window_ns``; a trade at that
level within the window explains it (and vice versa). Decreases still unexplained when the
window expires are applied as cancels.

``prorata`` is kept for comparison (PLAN): each trade at our price fills us with share
``our_remaining / (level + our_remaining)`` regardless of time priority.

Our orders are virtual: the recorded book never contains them, so a fill never changes the
replayed book. This is the standard optimistic approximation and is reported as such.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Literal

QueueModel = Literal["fifo", "prorata"]


@dataclass(slots=True)
class QueueState:
    ahead: int  # displayed size ahead of us at our price (1/100 contracts)


@dataclass(slots=True)
class LevelFlow:
    """Pairs trades and size decreases at one (market, side, price) level."""

    match_window_ns: int
    trades: deque = field(default_factory=deque)  # (t, size) not yet paired with a decrease
    decs: deque = field(default_factory=deque)  # (t, size, level_before) not yet paired

    def expire(self, now: int) -> list[tuple[int, int]]:
        """Drop stale trade credits; return expired unexplained decreases as
        (size, level_before) cancels, oldest first."""
        w = self.match_window_ns
        while self.trades and self.trades[0][0] < now - w:
            self.trades.popleft()
        out = []
        while self.decs and self.decs[0][0] < now - w:
            _, size, before = self.decs.popleft()
            out.append((size, before))
        return out

    def on_trade(self, t: int, size: int) -> None:
        """A trade at this level; it explains earlier unexplained decreases first."""
        left = size
        while left and self.decs:
            dt, dsize, before = self.decs[0]
            m = min(left, dsize)
            left -= m
            if m == dsize:
                self.decs.popleft()
            else:
                self.decs[0] = (dt, dsize - m, before)
        if left:
            self.trades.append((t, left))

    def on_decrease(self, t: int, size: int, level_before: int) -> None:
        """A size decrease at this level; earlier trades explain it first."""
        left = size
        while left and self.trades:
            tt, tsize = self.trades[0]
            m = min(left, tsize)
            left -= m
            if m == tsize:
                self.trades.popleft()
            else:
                self.trades[0] = (tt, tsize - m)
        if left:
            self.decs.append((t, left, level_before))


def apply_cancel(q: QueueState, size: int, level_before: int) -> None:
    """Pro-rata share of a cancel comes out of the size ahead of us (integer floor, so the
    queue never shrinks faster than the data supports)."""
    if level_before <= 0 or q.ahead <= 0:
        return
    q.ahead = max(0, q.ahead - size * q.ahead // level_before)


def fifo_fill(q: QueueState, trade_size: int, remaining: int) -> int:
    """Trade at our price: consume the queue ahead, then fill us. Returns our fill size."""
    used = min(q.ahead, trade_size)
    q.ahead -= used
    return min(remaining, trade_size - used)


def prorata_fill(level: int, trade_size: int, remaining: int) -> int:
    total = level + remaining
    if total <= 0:
        return 0
    return min(remaining, trade_size * remaining // total)
