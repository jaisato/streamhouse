"""Runtime settings loaded from ``STREAMHOUSE_*`` environment variables (and a local ``.env``)."""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

Environment = Literal["local", "ci", "production"]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR"]

REDACTED = "***"


class Settings(BaseSettings):
    """Configuration shared by every component.

    Secrets are declared as ``SecretStr`` without defaults, so a missing secret fails at startup
    with a validation error that names the field instead of failing later at first use.
    """

    model_config = SettingsConfigDict(
        env_prefix="STREAMHOUSE_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        frozen=True,
    )

    env: Environment = "local"
    log_level: LogLevel = "INFO"
    log_json: bool = True

    def redacted(self) -> dict[str, str]:
        """Return every setting as text, with secret values replaced by ``***``."""
        result: dict[str, str] = {}
        for name in type(self).model_fields:
            value = getattr(self, name)
            result[name] = REDACTED if isinstance(value, SecretStr) else str(value)
        return result


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings, built once from the environment."""
    return Settings()
