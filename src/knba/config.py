"""Configuration: YAML settings (non-secret) + environment / .env (secrets).

Usage::

    cfg = load_config("config/settings.yaml")
    cfg.settings.discovery.competition
    cfg.env.kalshi_env
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class PathsCfg(_Strict):
    raw: Path
    spool: Path
    curated: Path
    state: Path
    external: Path


class KalshiCfg(_Strict):
    prod_rest: str
    demo_rest: str
    prod_ws: str
    demo_ws: str
    rest_timeout_s: float = 20
    public_max_rps: float = 8


class DiscoveryCfg(_Strict):
    category: str
    tags: list[str]
    series_title_include: str
    series_title_exclude: str = ""
    competition: str
    scopes_include: list[str] = Field(default_factory=list)
    refresh_seconds: int = 600


class RecorderCfg(_Strict):
    channels: list[str]
    subscribe_chunk: int = 250
    subscribe_chunk_delay_s: float = 0.25
    ping_interval_s: float = 20
    reconnect_backoff_initial_s: float = 1
    reconnect_backoff_max_s: float = 60
    fsync_interval_s: float = 2

    @field_validator("channels")
    @classmethod
    def _public_only(cls, v: list[str]) -> list[str]:
        allowed = {"orderbook_delta", "ticker", "trade", "market_lifecycle_v2"}
        bad = set(v) - allowed
        if bad:
            raise ValueError(f"recorder only records public market data channels, got {bad}")
        return v


class EspnCfg(_Strict):
    enabled: bool = True
    url: str
    interval_live_s: float = 25
    interval_near_s: float = 60
    interval_idle_s: float = 600
    near_window_hours: float = 6


class OddsApiCfg(_Strict):
    enabled: bool = True
    base_url: str
    sport: str
    regions: str
    markets: str
    daily_credit_budget: int
    min_interval_s: float = 3600
    only_when_games_within_hours: float = 6


class OddsCfg(_Strict):
    espn: EspnCfg
    odds_api: OddsApiCfg


class NbaApiCfg(_Strict):
    enabled: bool = True
    scoreboard_interval_s: float = 30
    pbp_interval_s: float = 8
    timeout_s: float = 15


class KalshiLiveCfg(_Strict):
    enabled: bool = True
    interval_idle_s: float = 300
    interval_live_s: float = 10
    game_stats: bool = True
    lookback_hours: float = 6
    lookahead_hours: float = 36


class PbpCfg(_Strict):
    nba_api: NbaApiCfg
    kalshi_live: KalshiLiveCfg


class HealthCfg(_Strict):
    heartbeat_interval_s: float = 30
    min_free_disk_gb: float = 2
    stop_below_free_gb: float = 0.5  # recorder exits cleanly (code 4) below this
    stale_after_s: dict[str, float] = Field(default_factory=dict)


class CurateCfg(_Strict):
    tob_window_ms: int = 1000


class BackfillCfg(_Strict):
    scopes: list[str] = Field(default_factory=lambda: ["Game"])


class BacktestCfg(_Strict):
    holdout_days: int = 14


class DevigCfg(_Strict):
    method: Literal["multiplicative", "additive", "power", "shin"] = "power"
    default_weight: float = Field(1.0, ge=0)
    # lower-case book key -> weight; sharper books weigh more, 0 drops a book
    book_weights: dict[str, float] = Field(default_factory=dict)

    @field_validator("book_weights")
    @classmethod
    def _nonneg_lower(cls, v: dict[str, float]) -> dict[str, float]:
        if any(w < 0 for w in v.values()):
            raise ValueError("book weights must be >= 0")
        if any(k != k.lower() for k in v):
            raise ValueError("book keys must be lower case")
        return v


class WpIngameCfg(_Strict):
    train_seasons: list[str]
    holdout_season: str
    prior_seasons: list[str] = Field(default_factory=list)  # game logs only, for team priors
    prior_games: float = Field(10.0, gt=0)  # shrinkage weight of the prior-season rating
    prior_carryover: float = Field(0.6, ge=0, le=1)  # fraction of last season's rating kept
    seed: int = 20261127
    hgb_max_iter: int = 300
    hgb_learning_rate: float = 0.08
    hgb_max_leaf_nodes: int = 31
    hgb_min_samples_leaf: int = 200
    eval_grid_s: int = Field(60, gt=0)  # holdout scored at every N game-clock seconds

    @model_validator(mode="after")
    def _disjoint_seasons(self) -> WpIngameCfg:
        seasons = [*self.prior_seasons, *self.train_seasons, self.holdout_season]
        if len(set(seasons)) != len(seasons):
            raise ValueError("prior, train and holdout seasons must be distinct")
        if seasons != sorted(seasons):
            raise ValueError("seasons must be chronological: prior < train < holdout")
        return self


class ModelsCfg(_Strict):
    devig: DevigCfg = Field(default_factory=DevigCfg)
    wp_ingame: WpIngameCfg | None = None


class Settings(_Strict):
    paths: PathsCfg
    kalshi: KalshiCfg
    discovery: DiscoveryCfg
    recorder: RecorderCfg
    odds: OddsCfg
    pbp: PbpCfg
    health: HealthCfg
    curate: CurateCfg
    backfill: BackfillCfg
    backtest: BacktestCfg
    models: ModelsCfg = Field(default_factory=ModelsCfg)


class Env(BaseSettings):
    """Secrets and switches from the process environment (and .env)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore", frozen=True)

    kalshi_env: Literal["demo", "prod"] = "demo"
    kalshi_demo_api_key_id: str | None = None
    kalshi_demo_private_key_path: Path | None = None
    kalshi_prod_read_api_key_id: str | None = None
    kalshi_prod_read_private_key_path: Path | None = None
    odds_api_key: SecretStr | None = None
    knba_alert_webhook: SecretStr | None = None
    enable_live: int = 0

    @field_validator(
        "kalshi_demo_api_key_id",
        "kalshi_prod_read_api_key_id",
        "kalshi_demo_private_key_path",
        "kalshi_prod_read_private_key_path",
        "odds_api_key",
        "knba_alert_webhook",
        mode="before",
    )
    @classmethod
    def _empty_is_none(cls, v):
        return None if v == "" else v


class AppConfig(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    settings: Settings
    env: Env
    root: Path
    config_path: Path

    def path(self, name: Literal["raw", "spool", "curated", "state", "external"]) -> Path:
        p = getattr(self.settings.paths, name)
        return p if p.is_absolute() else (self.root / p)

    def config_hash(self) -> str:
        """Stable hash of the non-secret settings (written into reports)."""
        blob = json.dumps(self.settings.model_dump(mode="json"), sort_keys=True)
        return hashlib.sha256(blob.encode()).hexdigest()[:16]


def load_yaml(path: str | Path) -> dict:
    with open(path) as f:
        data = yaml.safe_load(f)
    if not isinstance(data, dict):
        raise ValueError(f"{path}: expected a mapping at top level")
    return data


def load_config(path: str | Path = "config/settings.yaml", env: Env | None = None) -> AppConfig:
    path = Path(path).resolve()
    settings = Settings.model_validate(load_yaml(path))
    return AppConfig(
        settings=settings,
        env=env if env is not None else Env(),
        root=path.parent.parent,
        config_path=path,
    )
