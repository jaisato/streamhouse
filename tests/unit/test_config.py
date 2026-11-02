import json
import logging
from pathlib import Path

import pytest
from pydantic import SecretStr, ValidationError
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.config import Settings, get_settings


class _SettingsWithSecret(Settings):
    api_token: SecretStr


def test_settings_defaults_without_environment() -> None:
    settings = Settings()

    assert settings.env == "local"
    assert settings.log_level == "INFO"
    assert settings.log_json is True


def test_settings_reads_prefixed_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_LOG_LEVEL", "DEBUG")
    monkeypatch.setenv("STREAMHOUSE_LOG_JSON", "false")

    settings = Settings()

    assert settings.log_level == "DEBUG"
    assert settings.log_json is False


def test_settings_rejects_unknown_environment_name(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_ENV", "prod")

    with pytest.raises(ValidationError, match="env"):
        Settings()


def test_missing_secret_error_names_the_field() -> None:
    with pytest.raises(ValidationError, match="api_token"):
        _SettingsWithSecret()


def test_redacted_masks_secret_values(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_TOKEN", "valor-de-prueba")

    redacted = _SettingsWithSecret().redacted()

    assert redacted["api_token"] == "***"
    assert "valor-de-prueba" not in json.dumps(redacted)
    assert redacted["log_level"] == "INFO"


def test_config_show_prints_settings_as_json(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_LOG_LEVEL", "WARNING")

    result = CliRunner().invoke(app, ["config", "show"])

    assert result.exit_code == 0
    assert json.loads(result.output)["log_level"] == "WARNING"


def test_get_settings_returns_one_cached_instance() -> None:
    assert get_settings() is get_settings()


class _SettingsWithTwoSecrets(Settings):
    api_token: SecretStr
    db_password: SecretStr


class _SettingsWithOptionalSecret(Settings):
    optional_token: SecretStr | None = None


def test_missing_secret_error_does_not_echo_secret_values(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text(
        "POSTGRES_PASSWORD=valor-del-dotenv\nSTREAMHOUSE_DB_PASSWORD=valor-con-prefijo\n"
    )

    with pytest.raises(ValidationError) as excinfo:
        _SettingsWithTwoSecrets()

    message = str(excinfo.value)
    assert "api_token" in message
    assert "valor-del-dotenv" not in message
    assert "valor-con-prefijo" not in message


def test_log_level_accepts_lowercase(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_LOG_LEVEL", "debug")

    assert Settings().log_level == "DEBUG"


def test_redacted_keeps_native_types_and_unset_optional_secrets() -> None:
    redacted = _SettingsWithOptionalSecret().redacted()

    assert redacted["log_json"] is True
    assert redacted["optional_token"] is None


def test_describe_settings_error_names_environment_variables(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from streamhouse.config import describe_settings_error

    monkeypatch.setenv("STREAMHOUSE_ENV", "prod")
    with pytest.raises(ValidationError) as excinfo:
        _SettingsWithSecret()

    lines = describe_settings_error(excinfo.value, _SettingsWithSecret)

    assert "Falta la variable STREAMHOUSE_API_TOKEN" in lines
    assert any(line.startswith("Valor no válido en STREAMHOUSE_ENV") for line in lines)


def test_cli_reports_invalid_variable_by_name_and_exits_1(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_ENV", "prod")

    result = CliRunner().invoke(app, ["config", "show"])

    assert result.exit_code == 1
    assert "STREAMHOUSE_ENV" in result.output


def test_cli_applies_log_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_LOG_LEVEL", "ERROR")

    result = CliRunner().invoke(app, ["config", "show"])

    assert result.exit_code == 0
    assert logging.getLogger().level == logging.ERROR
