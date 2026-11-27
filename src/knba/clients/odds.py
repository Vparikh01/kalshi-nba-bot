"""Sportsbook odds sources (docs/decisions.md D8: free or under $5 total).

* ESPN public scoreboard JSON (free, unofficial): primary, one request covers all games.
* The Odds API v4 free plan (500 credits/month): sparse multi-book check, h2h only.

Neither client ever logs or records an API key; ``redact_url`` strips it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx

USER_AGENT = "knba-recorder/0.1 (+market-data research)"
SECRET_PARAMS = {"apikey", "api_key", "key", "token"}


def redact_url(url: str) -> str:
    parts = urlsplit(url)
    q = [(k, "REDACTED" if k.lower() in SECRET_PARAMS else v) for k, v in parse_qsl(parts.query)]
    return urlunsplit(parts._replace(query=urlencode(q)))


@dataclass(frozen=True)
class Game:
    id: str
    commence: datetime
    state: str  # "pre" | "in" | "post"
    home: str
    away: str


def parse_espn_games(data: dict) -> list[Game]:
    games = []
    for ev in data.get("events") or []:
        try:
            comp = ev["competitions"][0]
            teams = {c["homeAway"]: c["team"]["abbreviation"] for c in comp["competitors"]}
            state = ev["status"]["type"]["state"]
            commence = datetime.fromisoformat(ev["date"].replace("Z", "+00:00"))
        except (KeyError, IndexError, ValueError):
            continue
        games.append(
            Game(
                str(ev["id"]),
                commence.astimezone(UTC),
                state,
                teams.get("home", "?"),
                teams.get("away", "?"),
            )
        )
    return games


@dataclass(frozen=True)
class FetchResult:
    url: str  # redacted
    status: int
    text: str
    headers: dict[str, str]


class OddsHttp:
    def __init__(self, timeout_s: float = 20, transport: httpx.AsyncBaseTransport | None = None):
        self._http = httpx.AsyncClient(
            timeout=timeout_s, transport=transport, headers={"User-Agent": USER_AGENT}
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def fetch(self, url: str, params: dict | None = None) -> FetchResult:
        r = await self._http.get(url, params=params)
        keep = {k: v for k, v in r.headers.items() if k.lower().startswith(("x-requests", "date"))}
        return FetchResult(redact_url(str(r.url)), r.status_code, r.text, keep)


def odds_api_cost(markets: str, regions: str) -> int:
    """Live odds cost = markets x regions (https://the-odds-api.com/liveapi/guides/v4/)."""
    return len([m for m in markets.split(",") if m]) * len([r for r in regions.split(",") if r])
