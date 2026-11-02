import json

import pytest
from pydantic import SecretStr, ValidationError
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.config import Settings


class _SettingsWithSecret(Settings):
    api_token: SecretStr


def test_settings_defaults_without_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("STREAMHOUSE_ENV", raising=False)
    monkeypatch.delenv("STREAMHOUSE_LOG_LEVEL", raising=False)

    settings = Settings(_env_file=None)

    assert settings.env == "local"
    assert settings.log_level == "INFO"
    assert settings.log_json is True


def test_settings_reads_prefixed_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("STREAMHOUSE_LOG_JSON", "false")

    settings = Settings(_env_file=None)

    assert settings.log_level == "DEBUG"
    assert settings.log_json is False


def test_settings_rejects_unknown_environment_name(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_ENV", "prod")

    with pytest.raises(ValidationError, match="env"):
        Settings(_env_file=None)


def test_missing_secret_error_names_the_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("STREAMHOUSE_API_TOKEN", raising=False)

    with pytest.raises(ValidationError, match="api_token"):
        _SettingsWithSecret(_env_file=None)


def test_redacted_masks_secret_values(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_TOKEN", "valor-de-prueba")

    redacted = _SettingsWithSecret(_env_file=None).redacted()

    assert redacted["api_token"] == "***"
    assert "valor-de-prueba" not in json.dumps(redacted)
    assert redacted["log_level"] == "INFO"


def test_config_show_prints_settings_as_json(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_LOG_LEVEL", "WARNING")
    monkeypatch.chdir("/")  # no .env file is read from the working directory

    result = CliRunner().invoke(app, ["config", "show"])

    assert result.exit_code == 0
    assert json.loads(result.output)["log_level"] == "WARNING"


def test_get_settings_returns_one_cached_instance() -> None:
    from streamhouse.config import get_settings

    get_settings.cache_clear()

    assert get_settings() is get_settings()
