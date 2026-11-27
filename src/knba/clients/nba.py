"""Thin wrapper over nba_api live endpoints (cdn.nba.com). Synchronous; call via a thread.

Uses nba_api's own HTTP layer and request headers unchanged, but skips its JSON parsing so a
non-JSON error page (e.g. an HTTP 403) is captured with its status instead of raising.
Whether the CDN serves the recorder VM is open (docs/decisions.md Q6).
"""

from __future__ import annotations

from dataclasses import dataclass

from nba_api.live.nba.endpoints import playbyplay, scoreboard
from nba_api.live.nba.library.http import NBALiveHTTP


@dataclass(frozen=True)
class LiveFetch:
    url: str
    status: int
    text: str


def _send(endpoint_path: str, timeout_s: float) -> LiveFetch:
    resp = NBALiveHTTP().send_api_request(endpoint=endpoint_path, parameters={}, timeout=timeout_s)
    return LiveFetch(url=resp.get_url(), status=int(resp._status_code), text=resp.get_response())


def fetch_scoreboard(timeout_s: float) -> LiveFetch:
    return _send(scoreboard.ScoreBoard.endpoint_url, timeout_s)


def fetch_playbyplay(game_id: str, timeout_s: float) -> LiveFetch:
    return _send(playbyplay.PlayByPlay.endpoint_url.format(game_id=game_id), timeout_s)


def live_game_ids(scoreboard_json: dict) -> list[str]:
    """gameStatus: 1 = scheduled, 2 = in progress, 3 = final."""
    games = (scoreboard_json.get("scoreboard") or {}).get("games") or []
    return [g["gameId"] for g in games if g.get("gameStatus") == 2 and g.get("gameId")]
