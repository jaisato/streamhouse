"""Runtime settings loaded from ``STREAMHOUSE_*`` environment variables (and a local ``.env``)."""

from __future__ import annotations

from functools import lru_cache
from typing import Any, Literal

from pydantic import SecretBytes, SecretStr, ValidationError, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

Environment = Literal["local", "ci", "production"]
LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR"]

REDACTED = "***"

#: Shared by every settings class. ``hide_input_in_errors`` keeps validation errors from echoing
#: the values read from the environment or ``.env`` (which may be other secrets).
BASE_SETTINGS_CONFIG = SettingsConfigDict(
    env_file=".env",
    env_file_encoding="utf-8",
    extra="ignore",
    frozen=True,
    hide_input_in_errors=True,
)


class Settings(BaseSettings):
    """Configuration shared by every component.

    Secrets are declared as ``SecretStr`` without defaults, so a missing secret fails at startup;
    :func:`describe_settings_error` turns that failure into the name of the missing variable.
    """

    model_config = SettingsConfigDict(**BASE_SETTINGS_CONFIG, env_prefix="STREAMHOUSE_")

    env: Environment = "local"
    log_level: LogLevel = "INFO"
    log_json: bool = True

    @field_validator("log_level", mode="before")
    @classmethod
    def _normalise_log_level(cls, value: object) -> object:
        return value.upper() if isinstance(value, str) else value

    def redacted(self) -> dict[str, Any]:
        """Return the settings as JSON-compatible values, with secrets replaced by ``***``."""
        data = self.model_dump(mode="json")
        for name in type(self).model_fields:
            if isinstance(getattr(self, name), SecretStr | SecretBytes):
                data[name] = REDACTED
        return data


def describe_settings_error(error: ValidationError, model: type[BaseSettings]) -> list[str]:
    """Explain a settings validation error as one line per environment variable."""
    prefix = str(model.model_config.get("env_prefix") or "")
    lines: list[str] = []
    for item in error.errors():
        field = str(item["loc"][0]) if item["loc"] else ""
        variable = f"{prefix}{field}".upper()
        if item["type"] == "missing":
            lines.append(f"Falta la variable {variable}")
        else:
            lines.append(f"Valor no válido en {variable}: {item['msg']}")
    return lines


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings, built once from the environment."""
    return Settings()
