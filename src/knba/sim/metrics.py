"""Per-game backtest metrics (PLAN M4 ``run/report.py`` inputs, PLAN §5).

Every fill gets its own PnL so results can be cut by game phase and price bucket:
``pnl = payout - price * count - fee`` with payout $1 per contract if the fill's side won, or
the last valid mid when the market has no result yet (``marked``). The fills' PnL sums exactly
to the settlement's net PnL. Money is integer micro-dollars.
"""

from __future__ import annotations

from knba.broker.sim import MICRO_PER_UNIT_DOLLAR
from knba.money import ONE_DOLLAR
from knba.sim.engine import RunResult
from knba.sim.markouts import HORIZONS_S, markouts


def _payout_per_unit(side: str, s: dict, mid: int | None) -> int:
    if s["result"] in ("yes", "no"):
        return MICRO_PER_UNIT_DOLLAR if s["result"] == side else 0
    mid = ONE_DOLLAR // 2 if mid is None else mid
    return mid if side == "yes" else ONE_DOLLAR - mid


def fill_rows(res: RunResult, start_ns: int | None) -> list[dict]:
    rows = markouts(res.fills, res.mids)
    for r in rows:
        s = res.settlement[r["market"]]
        mids = res.mids.get(r["market"])
        last_mid = mids[1][-1] if mids and mids[1] else None
        pay = _payout_per_unit(r["side"], s, last_mid)
        r["pnl_gross_micro"] = (pay - r["price"]) * r["count"]
        r["pnl_micro"] = r["pnl_gross_micro"] - r["fee_micro"]
        r["pnl_nomaker_micro"] = r["pnl_gross_micro"] - r["fee_nomaker_micro"]
        r["marked"] = s["marked"]
        r["phase"] = (
            "unknown" if start_ns is None else ("pregame" if r["t"] < start_ns else "in-game")
        )
        r["pbucket"] = r["price"] // 1000  # 10c buckets in the fill side's price
    return rows


def max_drawdown(equity: list[tuple[int, int]]) -> int:
    peak, worst = 0, 0
    for _, e in equity:
        peak = max(peak, e)
        worst = max(worst, peak - e)
    return worst


def game_summary(game: str, res: RunResult, rows: list[dict]) -> dict:
    contracts = sum(r["count"] for r in rows)
    maker = sum(r["count"] for r in rows if r["liquidity"] == "maker")
    out = {
        "game": game,
        "events": res.events,
        "fills": len(rows),
        "contracts": contracts,  # 1/100 contracts
        "maker_share": maker / contracts if contracts else None,
        "net_micro": sum(r["pnl_micro"] for r in rows),
        "gross_micro": sum(r["pnl_gross_micro"] for r in rows),
        "fees_micro": sum(r["fee_micro"] for r in rows),
        "net_nomaker_micro": sum(r["pnl_nomaker_micro"] for r in rows),
        "max_drawdown_micro": max_drawdown(res.equity),
        "max_abs_inventory": max((abs(n) for _, _, n in res.inventory), default=0),
        "marked_markets": sum(1 for s in res.settlement.values() if s["marked"]),
        "rejects": dict(res.rejects),
    }
    for h in HORIZONS_S:
        k = f"mo_{h}s"
        num = sum(r[k] * r["count"] for r in rows if r[k] is not None)
        den = sum(r["count"] for r in rows if r[k] is not None)
        out[f"{k}_mean"] = num / den if den else None  # price units (1e-4 $) per contract unit
    return out
