"""No-look-ahead guard (CLAUDE.md): any value used at decision time t must have been received
strictly before t. M3 feature builders call ``assert_no_lookahead`` on every feature table."""

from __future__ import annotations

import polars as pl


class LookAheadError(AssertionError):
    pass


def assert_no_lookahead(df: pl.DataFrame, decision_col: str, source_cols: list[str]) -> None:
    """Raise if any source receive timestamp is >= the row's decision timestamp."""
    for col in source_cols:
        bad = df.filter(pl.col(col).is_not_null() & (pl.col(col) >= pl.col(decision_col)))
        if bad.height:
            raise LookAheadError(
                f"{bad.height} rows use {col} >= {decision_col}; first: {bad.row(0, named=True)}"
            )


def asof_before(times: list[int], t: int) -> int | None:
    """Index of the last element received strictly before t (times sorted), else None."""
    import bisect

    i = bisect.bisect_left(times, t) - 1
    return i if i >= 0 else None
