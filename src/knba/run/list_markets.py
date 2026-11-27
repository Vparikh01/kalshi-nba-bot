"""List open NBA markets from public data (M0 acceptance check).

uv run python -m knba.run.list_markets --env prod
uv run python -m knba.run.list_markets --env demo
"""

from __future__ import annotations

import argparse
import asyncio
import logging

from knba.clients.kalshi import KalshiRest
from knba.config import load_config
from knba.recorder.discovery import discover


async def main_async(env: str, config: str, show: int) -> int:
    cfg = load_config(config)
    async with KalshiRest.from_config(cfg, env) as rest:
        res = await discover(rest, cfg.settings.discovery)
    print(
        f"[{env}] {len(res.markets)} open NBA markets in {len(res.events)} events, "
        f"{len(res.series_meta)} series ({res.candidate_series} candidate series, "
        f"{res.calls} calls, {res.errors} errors, {res.elapsed_s:.1f}s)"
    )
    for series, n in list(res.series_counts().items())[:15]:
        fee = res.series_meta[series].get("fee_type")
        print(f"  {series:<28} {n:>6} markets  fee_type={fee}")
    games = sorted(
        (
            m
            for m in res.markets.values()
            if res.series_meta[m.series_ticker].get("product_metadata", {}).get("scope") == "Game"
        ),
        key=lambda m: m.ticker,
    )
    for m in games[:show]:
        print(f"  {m.ticker:<40} close={m.close_time}")
    return 0 if res.markets else 1


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--env", choices=["prod", "demo"], default="prod")
    ap.add_argument("--config", default="config/settings.yaml")
    ap.add_argument("--show", type=int, default=10)
    args = ap.parse_args()
    logging.basicConfig(level=logging.WARNING)
    raise SystemExit(asyncio.run(main_async(args.env, args.config, args.show)))


if __name__ == "__main__":
    main()
