"""Latency model for the simulator (PLAN M4 ``latency.py``).

* ``feed_ms``: extra delay from our recorded receive time until the strategy sees an event.
  The recorder's ``recv_ns`` already includes the VM's own network delay.
* ``order_ms``: decision -> order resting (or rejected) at the exchange.
* ``cancel_ms``: decision -> cancel effective; the order can still fill in between.

Each is a base plus uniform jitter in [0, jitter_ms], drawn from a seeded RNG so runs are
deterministic (CLAUDE.md).
"""

from __future__ import annotations

import random
from dataclasses import dataclass

MS = 1_000_000


@dataclass(frozen=True)
class LatencyCfg:
    feed_ms: float = 0.0
    order_ms: float = 200.0
    cancel_ms: float = 200.0
    jitter_ms: float = 50.0

    def shifted(self, extra_ms: float) -> LatencyCfg:
        """Sensitivity variant (PLAN G4: results must hold under +100 ms)."""
        return LatencyCfg(
            self.feed_ms, self.order_ms + extra_ms, self.cancel_ms + extra_ms, self.jitter_ms
        )


class Latency:
    def __init__(self, cfg: LatencyCfg, seed: int) -> None:
        self.cfg = cfg
        self._rng = random.Random(seed)

    def _draw(self, base_ms: float) -> int:
        j = self._rng.uniform(0.0, self.cfg.jitter_ms) if self.cfg.jitter_ms > 0 else 0.0
        return round((base_ms + j) * MS)

    def feed(self) -> int:
        return round(self.cfg.feed_ms * MS)

    def order(self) -> int:
        return self._draw(self.cfg.order_ms)

    def cancel(self) -> int:
        return self._draw(self.cfg.cancel_ms)
