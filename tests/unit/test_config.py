import json
import logging
from pathlib import Path

import pytest
from pydantic import SecretStr, ValidationError
from pydantic_settings import BaseSettings
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.config import (
    DEFAULT_REFERENCE_PREFIX,
    DEFAULT_STREAMING_BUCKET,
    PATH_SEGMENT_PATTERN,
    Settings,
    StreamingLocationSettings,
    StreamingSettings,
    get_settings,
)


class _SettingsWithSecret(Settings):
    api_token: SecretStr


def test_settings_defaults_without_environment() -> None:
    settings = Settings()

    assert settings.env == "local"
    assert settings.log_level == "INFO"
    assert settings.log_json is True
    assert settings.service == "cli"


def test_settings_rejects_an_invalid_service_name_naming_the_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from streamhouse.config import describe_settings_error

    monkeypatch.setenv("STREAMHOUSE_SERVICE", "API!")

    with pytest.raises(ValidationError) as excinfo:
        Settings()

    lines = describe_settings_error(excinfo.value, Settings)
    assert len(lines) == 1
    assert "STREAMHOUSE_SERVICE" in lines[0]
    assert "API!" not in lines[0]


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


# --- the reference prefix: StreamingSettings and StreamingLocationSettings share the variable ---

REFERENCE_PREFIXES = ["reference", "ref-2.b_c", "", ".", "..", "ref/2", "../bronze", "ref 2", "réf"]


def _accepts(model: type[BaseSettings], prefix: str) -> bool:
    try:
        model.model_validate({"reference_prefix": prefix, "control_token": "x"})
    except ValidationError:
        return False
    return True


@pytest.mark.parametrize("prefix", REFERENCE_PREFIXES)
def test_both_settings_accept_and_refuse_the_same_reference_prefixes(prefix: str) -> None:
    streaming, reference = (
        _accepts(StreamingSettings, prefix),
        _accepts(StreamingLocationSettings, prefix),
    )

    assert streaming == reference
    assert streaming == (prefix in {"reference", "ref-2.b_c"})


def test_both_settings_share_the_streaming_bucket_default() -> None:
    assert (
        StreamingSettings.model_fields["bucket"].default
        == StreamingLocationSettings.model_fields["bucket"].default
        == DEFAULT_STREAMING_BUCKET
    )
    assert StreamingLocationSettings(_env_file=None).bucket == DEFAULT_STREAMING_BUCKET


def test_both_settings_share_the_reference_prefix_default_and_pattern() -> None:
    def pattern(model: type[BaseSettings], name: str) -> str | None:
        return next((getattr(m, "pattern", None) for m in model.model_fields[name].metadata), None)

    assert (
        StreamingSettings.model_fields["reference_prefix"].default
        == StreamingLocationSettings.model_fields["reference_prefix"].default
        == DEFAULT_REFERENCE_PREFIX
    )
    assert (
        pattern(StreamingSettings, "reference_prefix")
        == pattern(StreamingLocationSettings, "reference_prefix")
        == pattern(StreamingSettings, "silver_checkpoint_name")
        == PATH_SEGMENT_PATTERN
    )


def test_api_metrics_token_is_optional_and_header_safe(monkeypatch: pytest.MonkeyPatch) -> None:
    from streamhouse.config import ApiSettings, describe_settings_error

    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", "a" * 32)
    monkeypatch.delenv("STREAMHOUSE_API_METRICS_TOKEN", raising=False)
    assert ApiSettings().metrics_token is None

    monkeypatch.setenv("STREAMHOUSE_API_METRICS_TOKEN", "   ")
    assert ApiSettings().metrics_token is None
    assert ApiSettings(metrics_token=SecretStr("")).metrics_token is None

    monkeypatch.setenv("STREAMHOUSE_API_METRICS_TOKEN", "tok-1234")
    token = ApiSettings().metrics_token
    assert token is not None
    assert token.get_secret_value() == "tok-1234"

    for invalid in (" tok-1234", "tok-1234\n", "café"):
        monkeypatch.setenv("STREAMHOUSE_API_METRICS_TOKEN", invalid)
        with pytest.raises(ValidationError) as excinfo:
            ApiSettings()
        lines = describe_settings_error(excinfo.value, ApiSettings)
        assert any("STREAMHOUSE_API_METRICS_TOKEN" in line for line in lines)
        assert all(invalid.strip() not in line for line in lines)
