"""Runtime configuration loaded from environment variables or .env."""

from __future__ import annotations

from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

ProviderName = Literal["heuristic", "gemini", "openai-compat"]


class Settings(BaseSettings):
    """Pipeline, retry, rate-limit, storage, and provider configuration."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    db_path: str = Field(default="data/triage.db")
    provider: ProviderName = Field(default="heuristic")

    max_concurrency: int = Field(default=8, ge=1, le=128)
    rate_limit_rps: float = Field(default=20.0, gt=0.0)
    max_retries: int = Field(default=3, ge=0, le=10)
    base_backoff_s: float = Field(default=0.25, ge=0.0)
    max_backoff_s: float = Field(default=8.0, ge=0.0)
    max_repair_attempts: int = Field(default=2, ge=0, le=5)
    confidence_threshold: float = Field(default=0.70, ge=0.0, le=1.0)

    gemini_api_key: str | None = Field(default=None)
    gemini_model: str = Field(default="gemini-helium")

    openai_api_key: str | None = Field(default=None)
    openai_base_url: str = Field(default="http://localhost:11434/v1")
    openai_model: str = Field(default="llama3.2")
