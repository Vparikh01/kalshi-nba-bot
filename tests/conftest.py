from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest

from knba.config import AppConfig, Env, load_config

REPO = Path(__file__).resolve().parent.parent
FIXTURES = Path(__file__).resolve().parent / "fixtures"


@pytest.fixture
def env_empty() -> Env:
    """An Env with no secrets, independent of the developer's .env."""
    return Env(_env_file=None, kalshi_env="demo")


@pytest.fixture
def cfg(tmp_path: Path, env_empty: Env) -> AppConfig:
    """Real settings.yaml, but rooted in a temp dir so data paths are isolated."""
    (tmp_path / "config").mkdir()
    shutil.copy(REPO / "config" / "settings.yaml", tmp_path / "config" / "settings.yaml")
    shutil.copy(REPO / "config" / "fees.yaml", tmp_path / "config" / "fees.yaml")
    return load_config(tmp_path / "config" / "settings.yaml", env=env_empty)


def pytest_collection_modifyitems(config, items):
    if os.environ.get("KNBA_NETWORK_TESTS") == "1":
        return
    skip = pytest.mark.skip(reason="network test; set KNBA_NETWORK_TESTS=1")
    for item in items:
        if "network" in item.keywords:
            item.add_marker(skip)
