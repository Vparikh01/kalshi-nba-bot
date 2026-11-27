import base64
import json

import httpx
import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa

from knba.clients import kalshi as k
from knba.config import Env, load_config
from tests.conftest import FIXTURES


def _write_key(tmp_path, key, name="key.pem"):
    p = tmp_path / name
    p.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return p


@pytest.fixture
def rsa_signer(tmp_path):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return k.Signer("abcd-key-id", _write_key(tmp_path, key)), key


def test_rsa_signature_verifies_and_strips_query(rsa_signer):
    signer, key = rsa_signer
    h = signer.headers("get", "/trade-api/v2/api_keys?limit=5", ts_ms=1700000000000)
    assert h["KALSHI-ACCESS-KEY"] == "abcd-key-id"
    assert h["KALSHI-ACCESS-TIMESTAMP"] == "1700000000000"
    key.public_key().verify(
        base64.b64decode(h["KALSHI-ACCESS-SIGNATURE"]),
        b"1700000000000GET/trade-api/v2/api_keys",
        padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
        hashes.SHA256(),
    )


def test_ed25519_signature_verifies(tmp_path):
    key = ed25519.Ed25519PrivateKey.generate()
    signer = k.Signer("id", _write_key(tmp_path, key))
    h = signer.headers("GET", "/trade-api/ws/v2", ts_ms=1)
    key.public_key().verify(base64.b64decode(h["KALSHI-ACCESS-SIGNATURE"]), b"1GET/trade-api/ws/v2")


def test_signer_repr_hides_key(rsa_signer):
    signer, _ = rsa_signer
    assert "PRIVATE" not in repr(signer) and "abcd-key-id" not in repr(signer)


def _rest(handler, signer=None):
    return k.KalshiRest(
        "https://x.test/trade-api/v2",
        signer=signer,
        max_rps=1000,
        transport=httpx.MockTransport(handler),
    )


async def test_public_get_sends_no_auth_headers():
    seen = {}

    def handler(req: httpx.Request):
        seen["headers"] = dict(req.headers)
        seen["url"] = str(req.url)
        return httpx.Response(200, json=json.loads((FIXTURES / "orderbook.json").read_text()))

    async with _rest(handler) as rest:
        ob = await rest.orderbook("T-1")
    assert "orderbook_fp" in ob
    assert not any(h.lower().startswith("kalshi-access") for h in seen["headers"])
    assert seen["url"] == "https://x.test/trade-api/v2/markets/T-1/orderbook"


async def test_client_only_issues_get():
    methods = []

    def handler(req):
        methods.append(req.method)
        return httpx.Response(200, json={"series": []})

    async with _rest(handler) as rest:
        await rest.series(category="Sports", tags=["Basketball"])
    assert methods == ["GET"]
    public = [m for m in dir(k.KalshiRest) if not m.startswith("_")]
    banned = {"post", "put", "delete", "order", "orders", "cancel", "amend", "create"}
    for m in public:
        assert not banned & set(m.split("_")), f"{m}: write-like method on read-only client"


async def test_retries_on_429_then_succeeds(monkeypatch):
    calls = {"n": 0}

    def handler(req):
        calls["n"] += 1
        if calls["n"] < 3:
            return httpx.Response(429, json={"error": "too_many_requests"})
        return httpx.Response(200, json={"ok": True})

    async def fast_sleep(_):
        return None

    monkeypatch.setattr(k.asyncio, "sleep", fast_sleep)
    async with _rest(handler) as rest:
        assert await rest.get("/exchange/status") == {"ok": True}
    assert calls["n"] == 3


async def test_non_retryable_error_raises():
    async with _rest(lambda req: httpx.Response(404, json={"error": "nf"})) as rest:
        with pytest.raises(k.KalshiError, match="404"):
            await rest.get("/markets/NOPE/orderbook")


async def test_paginate_follows_cursor():
    pages = {None: {"events": [{"id": 1}], "cursor": "c2"}, "c2": {"events": [{"id": 2}]}}

    def handler(req):
        return httpx.Response(200, json=pages[req.url.params.get("cursor")])

    async with _rest(handler) as rest:
        got = [e["id"] async for e in rest.events(series_ticker="S")]
    assert got == [1, 2]


@pytest.mark.parametrize(
    ("scopes", "ok"),
    [(["read"], True), (["read", "write"], False), (["write::trade"], False), ([], False)],
)
async def test_assert_read_only_key(rsa_signer, scopes, ok):
    signer, _ = rsa_signer

    def handler(req):
        assert req.headers["KALSHI-ACCESS-KEY"] == "abcd-key-id"
        return httpx.Response(
            200, json={"api_keys": [{"api_key_id": "abcd-key-id", "name": "rec", "scopes": scopes}]}
        )

    async with _rest(handler, signer) as rest:
        if ok:
            assert await k.assert_read_only_key(rest) == scopes
        else:
            with pytest.raises(k.UnsafeKeyError):
                await k.assert_read_only_key(rest)


async def test_assert_read_only_key_unknown_key(rsa_signer):
    signer, _ = rsa_signer
    async with _rest(lambda r: httpx.Response(200, json={"api_keys": []}), signer) as rest:
        with pytest.raises(k.UnsafeKeyError, match="not found"):
            await k.assert_read_only_key(rest)


def test_demo_trading_client_refuses_prod(cfg):
    prod_cfg = load_config(cfg.config_path, env=Env(_env_file=None, kalshi_env="prod"))
    with pytest.raises(k.KalshiError, match="only target demo"):
        k.demo_trading_client(prod_cfg)


def test_demo_trading_client_targets_demo(cfg, tmp_path):
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    env = Env(
        _env_file=None,
        kalshi_env="demo",
        kalshi_demo_api_key_id="demo-id",
        kalshi_demo_private_key_path=_write_key(tmp_path, key, "demo.pem"),
    )
    client = k.demo_trading_client(load_config(cfg.config_path, env=env))
    assert client.api_base == "https://external-api.demo.kalshi.co/trade-api/v2"


@pytest.mark.network
async def test_network_prod_public_exchange_status(cfg):
    async with k.KalshiRest.from_config(cfg, "prod") as rest:
        assert "exchange_active" in await rest.exchange_status()
