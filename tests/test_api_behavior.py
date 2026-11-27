"""Tests that pin real API behavior that differs from the docs (CLAUDE.md working conventions).

Network tests: run with KNBA_NETWORK_TESTS=1. They passed on 2026-11-27. If one starts
failing, Kalshi changed behavior; re-check the workaround it documents.
"""

import pytest

from knba.clients.kalshi import KalshiRest


@pytest.mark.network
async def test_milestones_competition_filter_returns_nothing(cfg):
    """Documented `competition` param on GET /milestones matches nothing for the NBA
    (2026-11-27). Workaround: look milestones up per event via related_event_ticker
    (recorder/pbp_poller.py)."""
    async with KalshiRest.from_config(cfg, "prod") as rest:
        by_comp = await rest.get(
            "/milestones", {"competition": "Pro Basketball (M)", "category": "Sports", "limit": 50}
        )
        by_type = await rest.get("/milestones", {"type": "basketball_game", "limit": 50})
    assert by_comp.get("milestones") in (None, [])
    assert by_type.get("milestones"), "type filter does work"


@pytest.mark.network
async def test_series_listing_has_no_competition_field(cfg):
    """include_product_metadata=true gives series `scope` only; `competition` lives on events,
    which is why discovery filters events (docs/decisions.md D5)."""
    async with KalshiRest.from_config(cfg, "prod") as rest:
        series = await rest.series(category="Sports", tags=["Basketball"])
    assert series
    assert not any("competition" in (s.get("product_metadata") or {}) for s in series)


@pytest.mark.network
async def test_websocket_requires_auth_even_for_public_channels(cfg):
    """docs/decisions.md D1: unauthenticated handshake is rejected with HTTP 401."""
    import websockets
    from websockets.asyncio.client import connect

    with pytest.raises(websockets.exceptions.InvalidStatus) as ei:
        async with connect(cfg.settings.kalshi.prod_ws, open_timeout=15):
            pass
    assert ei.value.response.status_code == 401
