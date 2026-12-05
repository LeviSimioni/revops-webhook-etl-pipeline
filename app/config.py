"""Application configuration backed by environment variables."""

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings loaded from environment variables or .env file."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = "development"
    log_level: str = "INFO"

    # PostgreSQL connection & pool
    database_url: str = "postgresql://revops:revops_dev_password@localhost:5432/revops_etl"
    db_pool_min_size: int = 2
    db_pool_max_size: int = 20

    # HMAC-SHA256 secrets
    stripe_webhook_secret: str = "whsec_local_dev_stripe_secret_change_me"
    crm_webhook_secret: str = "whsec_local_dev_crm_secret_change_me"
    signature_tolerance_seconds: int = 300

    # Retry / backoff policy for transient failures
    retry_max_attempts: int = 3
    retry_base_delay_ms: int = 50
    allow_chaos_testing: bool = True

    # Alerting
    alert_webhook_url: str = ""
    alert_provider: Literal["slack", "discord"] = "slack"
    alert_dry_run: bool = True
    high_value_failure_threshold_usd: float = 500.0


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached settings instance."""
    return Settings()
