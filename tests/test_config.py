from decimal import Decimal

import pytest
from pydantic import ValidationError

from knba.config import Env, RecorderCfg, load_config, load_yaml
from tests.conftest import REPO


def test_repo_settings_load(env_empty):
    cfg = load_config(REPO / "config" / "settings.yaml", env=env_empty)
    s = cfg.settings
    assert s.discovery.competition == "Pro Basketball (M)"
    assert s.kalshi.prod_rest.startswith("https://")
    assert cfg.path("raw") == REPO / "data" / "raw"
    assert len(cfg.config_hash()) == 16


def test_paths_resolve_against_config_root(cfg, tmp_path):
    assert cfg.path("raw") == tmp_path / "data" / "raw"


def test_config_hash_is_stable(cfg, env_empty):
    again = load_config(cfg.config_path, env=env_empty)
    assert again.config_hash() == cfg.config_hash()


def test_unknown_keys_rejected(tmp_path):
    data = load_yaml(REPO / "config" / "settings.yaml")
    data["discovery"]["typo_key"] = 1
    import yaml

    (tmp_path / "config").mkdir()
    p = tmp_path / "config" / "settings.yaml"
    p.write_text(yaml.safe_dump(data))
    with pytest.raises(ValidationError):
        load_config(p, env=Env(_env_file=None))


def test_recorder_refuses_private_channels():
    with pytest.raises(ValidationError):
        RecorderCfg(channels=["orderbook_delta", "fill"])


def test_env_defaults_are_safe(monkeypatch):
    for k in ["KALSHI_ENV", "ENABLE_LIVE", "ODDS_API_KEY"]:
        monkeypatch.delenv(k, raising=False)
    env = Env(_env_file=None)
    assert env.kalshi_env == "demo"
    assert env.enable_live == 0
    assert env.odds_api_key is None


def test_env_empty_strings_become_none(monkeypatch):
    monkeypatch.setenv("KALSHI_PROD_READ_API_KEY_ID", "")
    assert Env(_env_file=None).kalshi_prod_read_api_key_id is None


def test_secret_not_in_repr(monkeypatch):
    monkeypatch.setenv("ODDS_API_KEY", "supersecret123")
    env = Env(_env_file=None)
    assert "supersecret123" not in repr(env)
    assert env.odds_api_key.get_secret_value() == "supersecret123"


def test_fees_yaml_has_cited_source_and_decimal_strings():
    fees = load_yaml(REPO / "config" / "fees.yaml")
    assert fees["source"].startswith("https://")
    assert "checked" in fees
    for ft in fees["fee_types"].values():
        for coef in ("taker_coef", "maker_coef"):
            assert isinstance(ft[coef], str), "fee constants must be decimal strings"
            Decimal(ft[coef])
