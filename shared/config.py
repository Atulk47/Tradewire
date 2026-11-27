# =============================================================================
# shared/config.py  ·  LAYER: shared infrastructure
# WHAT: One typed Settings object (Pydantic) built from environment variables —
#       database URL, Kafka brokers, Redis URL, tick size, rate limits, etc.
#       Every service imports `settings` instead of reading os.environ directly.
# WHY: no secrets in code; all knobs in one validated place (.env.example lists
#       them). Changing a port or a limit is an env change, not a code change.
# =============================================================================
"""Central configuration, read from environment variables (see .env.example).

No secrets live in the repo; every service constructs :data:`settings` at import
time. Pydantic validates and coerces the values.
"""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # PostgreSQL (async URL used by services; a sync variant is derived for tools).
    database_url: str = "postgresql+asyncpg://tradewire:tradewire@localhost:5432/tradewire"

    # Kafka / Redis (used from Phase 3 on).
    kafka_bootstrap_servers: str = "localhost:29092"
    redis_url: str = "redis://localhost:6379/0"

    # Domain constants.
    tick_size_paise: int = 5
    market_collar_pct: int = 5

    log_level: str = "INFO"
    prometheus_port: int = 9100

    # Market data (Phase 7).
    marketdata_port: int = 8001
    ws_max_queue: int = 1000
    trades_cap: int = 200
    depth_levels: int = 10
    candle_history: int = 240

    @property
    def sync_database_url(self) -> str:
        """The same database over psycopg (sync), for Alembic and the seed script."""
        return self.database_url.replace("+asyncpg", "+psycopg")


settings = Settings()
