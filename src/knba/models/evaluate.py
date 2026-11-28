"""Probability-forecast scoring: Brier, log loss, calibration tables, per-group comparisons.

Reused in M3 to compare the WP model, the sportsbook consensus and the Kalshi mid at identical
timestamps (pass each as a prediction column of one frame)."""

from __future__ import annotations

import itertools
from collections.abc import Sequence

import numpy as np
import polars as pl

EPS = 1e-6  # clip for log loss so a confident miss costs ~13.8 nats, not infinity


def _arrays(y, p) -> tuple[np.ndarray, np.ndarray]:
    y = np.asarray(y, dtype=float)
    p = np.asarray(p, dtype=float)
    if y.shape != p.shape:
        raise ValueError(f"shape mismatch {y.shape} vs {p.shape}")
    if y.size == 0:
        raise ValueError("empty input")
    if not np.isin(y, (0.0, 1.0)).all():
        raise ValueError("outcomes must be 0/1")
    if np.isnan(p).any() or (p < 0).any() or (p > 1).any():
        raise ValueError("predictions must be in [0, 1]")
    return y, p


def brier(y, p, weights=None) -> float:
    y, p = _arrays(y, p)
    return float(np.average((p - y) ** 2, weights=weights))


def log_loss(y, p, weights=None, eps: float = EPS) -> float:
    y, p = _arrays(y, p)
    p = np.clip(p, eps, 1 - eps)
    return float(np.average(-(y * np.log(p) + (1 - y) * np.log(1 - p)), weights=weights))


def calibration_table(
    df: pl.DataFrame,
    y_col: str,
    p_col: str,
    *,
    bins: Sequence[float] = tuple(np.linspace(0, 1, 11)),
    by: str | None = None,
) -> pl.DataFrame:
    """Bucket ``p_col`` by ``bins`` (right-closed except the first bucket includes 0) and report
    n, mean prediction, observed frequency and their gap, optionally per ``by`` group."""
    edges = list(bins)
    if edges[0] != 0 or edges[-1] != 1 or sorted(edges) != edges:
        raise ValueError("bins must be increasing from 0 to 1")
    labels = [f"{lo:.2f}-{hi:.2f}" for lo, hi in itertools.pairwise(edges)]
    idx = np.clip(np.searchsorted(edges, df[p_col].to_numpy(), side="left") - 1, 0, len(labels) - 1)
    keys = [by, "bucket"] if by else ["bucket"]
    out = (
        df.with_columns(bucket=pl.Series(np.array(labels)[idx]))
        .group_by(keys)
        .agg(
            n=pl.len(),
            mean_pred=pl.col(p_col).mean(),
            observed=pl.col(y_col).cast(pl.Float64).mean(),
        )
        .with_columns(gap=pl.col("observed") - pl.col("mean_pred"))
        .sort(keys)
    )
    return out


def score_table(
    df: pl.DataFrame, y_col: str, pred_cols: Sequence[str], *, by: str | None = None
) -> pl.DataFrame:
    """Brier and log loss for each prediction column, overall and per ``by`` group.
    Rows where any prediction is null are dropped so all predictors score the same rows."""
    df = df.drop_nulls([y_col, *pred_cols])
    groups = [("all", df)]
    if by:
        groups += [(str(k[0]), g) for k, g in df.group_by(by, maintain_order=True)]
        groups = [groups[0], *sorted(groups[1:], key=lambda t: t[0])]
    rows = []
    for name, g in groups:
        y = g[y_col].to_numpy()
        for c in pred_cols:
            p = g[c].to_numpy()
            rows.append(
                {
                    "group": name,
                    "model": c,
                    "n": g.height,
                    "brier": brier(y, p),
                    "log_loss": log_loss(y, p),
                }
            )
    return pl.DataFrame(rows)


def expected_calibration_error(df: pl.DataFrame, y_col: str, p_col: str, n_bins: int = 10) -> float:
    t = calibration_table(df, y_col, p_col, bins=tuple(np.linspace(0, 1, n_bins + 1)))
    return float((t["gap"].abs() * t["n"]).sum() / t["n"].sum())
