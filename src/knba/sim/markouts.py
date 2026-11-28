"""Markouts: mid-price change after each fill, signed from our side (PLAN M4).

For a YES bid filled at ``p``: ``mid(t + h) - p``. For a NO bid filled at ``q``:
``(1 - mid(t + h)) - q``. Positive = the market moved our way. Negative 60 s markouts mean we
are being picked off (PLAN §5). ``mid(t + h)`` is the last valid mid at or before ``t + h``.

This uses data after the fill and is evaluation only, never a strategy input.
"""

from __future__ import annotations

import bisect

from knba.money import ONE_DOLLAR

HORIZONS_S = (10, 60, 300)
S = 1_000_000_000


def mid_at(series: tuple[list[int], list[int]] | None, t: int) -> int | None:
    if not series:
        return None
    times, vals = series
    i = bisect.bisect_right(times, t) - 1
    return vals[i] if i >= 0 else None


def markouts(
    fills: list[dict], mids: dict[str, tuple[list[int], list[int]]], horizons=HORIZONS_S
) -> list[dict]:
    """Return one dict per fill with ``mo_<h>s`` in price units per contract (None if no mid)."""
    out = []
    for f in fills:
        row = dict(f)
        for h in horizons:
            mid = mid_at(mids.get(f["market"]), f["t"] + h * S)
            if mid is None:
                row[f"mo_{h}s"] = None
            elif f["side"] == "yes":
                row[f"mo_{h}s"] = mid - f["price"]
            else:
                row[f"mo_{h}s"] = (ONE_DOLLAR - mid) - f["price"]
        out.append(row)
    return out
