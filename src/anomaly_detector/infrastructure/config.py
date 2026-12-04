"""Configuration settings (pydantic-settings)."""

from __future__ import annotations

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment."""

    model_config = SettingsConfigDict(
        env_file=None,  # No .env file in production; use environment variables
        env_prefix="",  # Case-insensitive by default: REDIS_URL -> redis_url
        extra="ignore",
    )

    redis_url: str = "redis://localhost:6379/0"
    timescale_dsn: str = "postgresql://postgres:***@localhost:5432/anomalies"
    detector_window: int = 120

    # Derived constants
    @property
    def ticks_stream(self) -> str:
        return "ticks"

    @property
    def anomalies_stream(self) -> str:
        return "anomalies"

    @property
    def anomalies_channel(self) -> str:
        return "anomalies"

    @property
    def consumer_group(self) -> str:
        return "detectors"
