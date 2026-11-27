"""In-process counters shared by recorder components and the health monitor."""

from __future__ import annotations

import time
from collections import Counter


class Stats:
    def __init__(self) -> None:
        self.counters: Counter[str] = Counter()
        self.last_ns: dict[str, int] = {}
        self.flags: dict[str, object] = {}
        self.started_ns = time.time_ns()

    def inc(self, key: str, n: int = 1) -> None:
        self.counters[key] += n

    def touch(self, source: str, ns: int | None = None) -> None:
        self.last_ns[source] = ns if ns is not None else time.time_ns()

    def snapshot(self) -> dict:
        return {
            "counters": dict(self.counters),
            "last_ns": dict(self.last_ns),
            "flags": dict(self.flags),
            "started_ns": self.started_ns,
        }
