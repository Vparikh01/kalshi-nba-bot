"""Live (production) broker: a disabled stub.

CLAUDE.md: this stays a stub that raises RuntimeError unless KALSHI_ENV=prod, ENABLE_LIVE=1
and a manual confirmation file exist. Live trading is M6 and out of scope for Claude Code;
even with every gate open this class does nothing but raise.
"""

from __future__ import annotations

import os
from pathlib import Path

# A human creates this file by hand when (and only when) live trading is approved.
CONFIRMATION_FILE = Path("config/LIVE_TRADING_CONFIRMED")


def check_live_gates(confirmation_file: Path = CONFIRMATION_FILE) -> None:
    """Raise RuntimeError unless every live-trading gate is open."""
    failures = []
    if os.environ.get("KALSHI_ENV") != "prod":
        failures.append("KALSHI_ENV is not 'prod'")
    if os.environ.get("ENABLE_LIVE") != "1":
        failures.append("ENABLE_LIVE is not '1'")
    if not confirmation_file.is_file():
        failures.append(f"confirmation file {confirmation_file} does not exist")
    if failures:
        raise RuntimeError("live trading is disabled: " + "; ".join(failures))


class LiveBroker:
    def __init__(self, *args, **kwargs) -> None:
        check_live_gates()
        raise NotImplementedError("live broker is out of scope (PLAN.md M6)")
