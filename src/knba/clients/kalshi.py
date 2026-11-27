"""Kalshi API access for the recorder and research code.

Safety properties (CLAUDE.md, docs/decisions.md D1/D2):

* ``KalshiRest`` only issues HTTP GET. There are no order methods in this module.
* Production is used for market data only. Authenticated production calls are signed with a
  key that must hold only the ``read`` scope; ``assert_read_only_key`` verifies that with the
  exchange and the recorder refuses to start otherwise.
* Authenticated trading code may only target demo: ``demo_trading_client`` refuses anything else
  and is not used by M0/M1.
"""

from __future__ import annotations

import asyncio
import base64
import logging
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse

import httpx
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.asymmetric.rsa import RSAPrivateKey

from knba.config import AppConfig

log = logging.getLogger(__name__)

KalshiEnv = Literal["prod", "demo"]


class KalshiError(RuntimeError):
    pass


class UnsafeKeyError(KalshiError):
    """The configured production key can do more than read."""


# --------------------------------------------------------------------------- signing


class Signer:
    """Signs Kalshi requests: base64(sign(timestamp_ms + METHOD + path_without_query)).

    Supports RSA (RSA-PSS, SHA-256, salt = digest length) and Ed25519 keys, per
    https://docs.kalshi.com/getting_started/api_keys.md. Never logs key material.
    """

    def __init__(self, key_id: str, private_key_path: Path) -> None:
        self.key_id = key_id
        with open(private_key_path, "rb") as f:
            key = serialization.load_pem_private_key(f.read(), password=None)
        if not isinstance(key, RSAPrivateKey | Ed25519PrivateKey):
            raise KalshiError("unsupported private key type (need RSA or Ed25519)")
        self._key = key

    def __repr__(self) -> str:  # never expose the key
        return f"Signer(key_id={self.key_id[:4]}…)"

    def sign(self, message: bytes) -> bytes:
        if isinstance(self._key, Ed25519PrivateKey):
            return self._key.sign(message)
        return self._key.sign(
            message,
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
            hashes.SHA256(),
        )

    def headers(self, method: str, path: str, ts_ms: int | None = None) -> dict[str, str]:
        ts = str(ts_ms if ts_ms is not None else int(time.time() * 1000))
        path_only = path.split("?", 1)[0]
        sig = self.sign((ts + method.upper() + path_only).encode())
        return {
            "KALSHI-ACCESS-KEY": self.key_id,
            "KALSHI-ACCESS-TIMESTAMP": ts,
            "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
        }


def prod_read_signer(cfg: AppConfig) -> Signer | None:
    env = cfg.env
    if not env.kalshi_prod_read_api_key_id or not env.kalshi_prod_read_private_key_path:
        return None
    return Signer(env.kalshi_prod_read_api_key_id, env.kalshi_prod_read_private_key_path)


# --------------------------------------------------------------------------- REST


class _RateLimiter:
    def __init__(self, max_rps: float) -> None:
        self._interval = 1.0 / max_rps if max_rps > 0 else 0.0
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def wait(self) -> None:
        async with self._lock:
            now = time.monotonic()
            if self._next > now:
                await asyncio.sleep(self._next - now)
                now = self._next
            self._next = now + self._interval


@dataclass(frozen=True)
class Endpoints:
    rest: str
    ws: str

    @classmethod
    def for_env(cls, cfg: AppConfig, env: KalshiEnv) -> Endpoints:
        k = cfg.settings.kalshi
        return cls(k.prod_rest, k.prod_ws) if env == "prod" else cls(k.demo_rest, k.demo_ws)


class KalshiRest:
    """Read-only async REST client (GET only)."""

    def __init__(
        self,
        base_url: str,
        *,
        signer: Signer | None = None,
        timeout_s: float = 20,
        max_rps: float = 8,
        max_retries: int = 5,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._path_prefix = urlparse(self.base_url).path
        self.signer = signer
        self._limiter = _RateLimiter(max_rps)
        self._max_retries = max_retries
        self._http = httpx.AsyncClient(
            timeout=timeout_s,
            transport=transport,
            headers={"User-Agent": "knba-recorder/0.1 (+market-data research)"},
        )

    @classmethod
    def from_config(
        cls, cfg: AppConfig, env: KalshiEnv, *, signer: Signer | None = None, **kw
    ) -> KalshiRest:
        k = cfg.settings.kalshi
        return cls(
            Endpoints.for_env(cfg, env).rest,
            signer=signer,
            timeout_s=k.rest_timeout_s,
            max_rps=k.public_max_rps,
            **kw,
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> KalshiRest:
        return self

    async def __aexit__(self, *exc) -> None:
        await self.aclose()

    async def get(self, path: str, params: dict[str, Any] | None = None, *, auth=False) -> dict:
        if auth and self.signer is None:
            raise KalshiError(f"GET {path} needs a signer")
        params = {k: v for k, v in (params or {}).items() if v is not None}
        delay = 0.5
        for attempt in range(self._max_retries + 1):
            await self._limiter.wait()
            headers = self.signer.headers("GET", self._path_prefix + path) if auth else {}
            try:
                r = await self._http.get(self.base_url + path, params=params, headers=headers)
            except httpx.TransportError as e:
                if attempt == self._max_retries:
                    raise KalshiError(f"GET {path}: {e!r}") from e
                log.warning("GET %s transport error %r, retrying in %.1fs", path, e, delay)
            else:
                if r.status_code == 200:
                    return r.json()
                if r.status_code not in (429, 500, 502, 503, 504) or attempt == self._max_retries:
                    raise KalshiError(f"GET {path} -> {r.status_code}: {r.text[:300]}")
                log.warning("GET %s -> %s, retrying in %.1fs", path, r.status_code, delay)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 30)
        raise AssertionError("unreachable")

    async def paginate(
        self, path: str, key: str, params: dict[str, Any] | None = None, *, limit: int = 200
    ) -> AsyncIterator[dict]:
        params = dict(params or {}, limit=limit)
        cursor = None
        while True:
            data = await self.get(path, {**params, "cursor": cursor})
            for item in data.get(key) or []:
                yield item
            cursor = data.get("cursor")
            if not cursor:
                return

    # ---- public market data
    async def exchange_status(self) -> dict:
        return await self.get("/exchange/status")

    async def series(self, *, category: str, tags: list[str]) -> list[dict]:
        data = await self.get(
            "/series",
            {"category": category, "tags": ",".join(tags), "include_product_metadata": "true"},
        )
        return data.get("series") or []

    async def series_one(self, ticker: str) -> dict:
        return (await self.get(f"/series/{ticker}"))["series"]

    def events(self, *, series_ticker: str, status: str = "open") -> AsyncIterator[dict]:
        return self.paginate(
            "/events",
            "events",
            {"series_ticker": series_ticker, "status": status, "with_nested_markets": "true"},
        )

    async def orderbook(self, ticker: str, depth: int | None = None) -> dict:
        return await self.get(f"/markets/{ticker}/orderbook", {"depth": depth})

    def milestones(self, **params) -> AsyncIterator[dict]:
        return self.paginate("/milestones", "milestones", params, limit=200)

    async def live_data_batch(self, milestone_ids: list[str]) -> dict:
        return await self.get("/live_data/batch", {"milestone_ids": ",".join(milestone_ids)})

    async def game_stats(self, milestone_id: str) -> dict:
        return await self.get(f"/live_data/milestone/{milestone_id}/game_stats")

    # ---- authenticated reads
    async def api_keys(self) -> list[dict]:
        return (await self.get("/api_keys", auth=True)).get("api_keys") or []


async def assert_read_only_key(rest: KalshiRest) -> list[str]:
    """Raise UnsafeKeyError unless the signer's key exists and holds no write scope.

    Returns the key's scopes. Kalshi: a key created without ``scopes`` gets read+write.
    """
    if rest.signer is None:
        raise UnsafeKeyError("no production read key configured")
    keys = await rest.api_keys()
    mine = [k for k in keys if k.get("api_key_id") == rest.signer.key_id]
    if not mine:
        raise UnsafeKeyError("configured key id not found in GET /api_keys")
    scopes = list(mine[0].get("scopes") or [])
    if not scopes:
        raise UnsafeKeyError("key reports no scopes; refusing (default scopes are read+write)")
    writes = [s for s in scopes if s.startswith("write")]
    if writes:
        raise UnsafeKeyError(
            f"production key holds write scopes {writes}; create a key with scopes ['read'] only"
        )
    return scopes


# --------------------------------------------------------------------------- demo trading


def demo_trading_client(cfg: AppConfig):
    """Authenticated pykalshi client for the DEMO environment only (used from M5)."""
    if cfg.env.kalshi_env != "demo":
        raise KalshiError("authenticated trading clients may only target demo (CLAUDE.md)")
    if not cfg.env.kalshi_demo_api_key_id or not cfg.env.kalshi_demo_private_key_path:
        raise KalshiError("KALSHI_DEMO_API_KEY_ID / KALSHI_DEMO_PRIVATE_KEY_PATH not set")
    from pykalshi import KalshiClient

    client = KalshiClient(
        api_key_id=cfg.env.kalshi_demo_api_key_id,
        private_key_path=str(cfg.env.kalshi_demo_private_key_path),
        api_base=cfg.settings.kalshi.demo_rest,
    )
    if "demo" not in client.api_base:
        raise KalshiError(f"refusing non-demo base url {client.api_base}")
    return client
