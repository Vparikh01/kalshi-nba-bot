import pytest

from knba.broker import live


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    monkeypatch.delenv("KALSHI_ENV", raising=False)
    monkeypatch.delenv("ENABLE_LIVE", raising=False)


def test_default_env_raises():
    with pytest.raises(RuntimeError, match="live trading is disabled"):
        live.LiveBroker()


def test_prod_env_alone_raises(monkeypatch):
    monkeypatch.setenv("KALSHI_ENV", "prod")
    with pytest.raises(RuntimeError, match="ENABLE_LIVE"):
        live.LiveBroker()


def test_enable_live_alone_raises(monkeypatch):
    monkeypatch.setenv("ENABLE_LIVE", "1")
    with pytest.raises(RuntimeError, match="KALSHI_ENV"):
        live.LiveBroker()


def test_env_gates_without_confirmation_file_raise(monkeypatch, tmp_path):
    monkeypatch.setenv("KALSHI_ENV", "prod")
    monkeypatch.setenv("ENABLE_LIVE", "1")
    with pytest.raises(RuntimeError, match="confirmation file"):
        live.check_live_gates(tmp_path / "does-not-exist")


def test_confirmation_file_absent_from_repo():
    assert not live.CONFIRMATION_FILE.exists()
