"""Per-component settings: each process only has to provide the secrets it actually uses."""

import secrets
from pathlib import Path
from urllib.parse import unquote, urlsplit

import pytest
from psycopg.conninfo import conninfo_to_dict
from pydantic import ValidationError

from streamhouse.config import (
    PAGE_QUERY_MAX_ROWS,
    ApiSettings,
    DashboardDemoSettings,
    DashboardSettings,
    DatabaseSettings,
    KafkaSettings,
    ProducerSettings,
    S3Settings,
    StreamingSettings,
    describe_settings_error,
)


def test_kafka_settings_default_to_the_local_broker_and_need_no_secret() -> None:
    assert KafkaSettings().bootstrap_servers == "localhost:9092"


def test_kafka_settings_read_the_prefixed_variable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS", "kafka:19092,kafka2:19092")

    assert KafkaSettings().bootstrap_servers == "kafka:19092,kafka2:19092"


def test_s3_settings_defaults_and_buckets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "clave-de-acceso")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "clave-secreta")

    settings = S3Settings()

    assert settings.endpoint == "http://localhost:8333"
    assert settings.region == "us-east-1"
    assert settings.buckets == ("lakehouse", "exports", "quality")
    assert settings.access_key.get_secret_value() == "clave-de-acceso"
    assert settings.secret_key.get_secret_value() == "clave-secreta"


def test_s3_settings_buckets_follow_the_configured_names(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "a")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "b")
    monkeypatch.setenv("STREAMHOUSE_S3_LAKEHOUSE_BUCKET", "lago")
    monkeypatch.setenv("STREAMHOUSE_S3_EXPORTS_BUCKET", "salidas")
    monkeypatch.setenv("STREAMHOUSE_S3_QUALITY_BUCKET", "calidad")

    assert S3Settings().buckets == ("lago", "salidas", "calidad")


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://localhost:8333",
        "https://s3.eu-central-1.amazonaws.com",
        "http://objectstore:8333",
        "https://almacen.example.com:9000/prefijo",
        "https://almacen.example.com:9000/prefijo@v1",  # "@" in the path is not userinfo
        "HTTP://LOCALHOST:8333",
    ],
)
def test_s3_endpoint_accepts_http_and_https_urls_with_a_host(
    monkeypatch: pytest.MonkeyPatch, endpoint: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "a")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "b")
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", endpoint)

    assert S3Settings().endpoint == endpoint


@pytest.mark.parametrize(
    "endpoint",
    [
        "localhost:8333",
        "localhost",
        "//localhost:8333",
        "ftp://localhost:8333",
        "http://",
        "http://:8333",
        "https:///bucket",
        pytest.param("", id="empty"),
    ],
)
def test_s3_endpoint_without_http_scheme_or_host_is_reported_by_variable(
    monkeypatch: pytest.MonkeyPatch, endpoint: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "a")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "b")
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", endpoint)

    with pytest.raises(ValidationError) as excinfo:
        S3Settings()

    [line] = describe_settings_error(excinfo.value, S3Settings)
    assert line.startswith("Valor no válido en STREAMHOUSE_S3_ENDPOINT: ")
    assert "http://" in line  # says what a valid value looks like


def test_s3_endpoint_error_does_not_echo_the_value(monkeypatch: pytest.MonkeyPatch) -> None:
    # An endpoint can carry credentials (user:password@host); the report must not repeat it.
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "a")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "b")
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", "usuario:clave-secreta@localhost:8333")

    with pytest.raises(ValidationError) as excinfo:
        S3Settings()

    lines = describe_settings_error(excinfo.value, S3Settings)
    assert lines
    assert all("clave-secreta" not in text for text in [*lines, str(excinfo.value)])


CREDENTIAL_PARTS = ("ana-admin", "t0p-s3cr3t-clave", "AKIAEJEMPLO")
CREDENTIAL_ENDPOINTS = [
    pytest.param("http://ana-admin:t0p-s3cr3t-clave@objectstore:8333", id="user_and_password"),
    pytest.param("http://:t0p-s3cr3t-clave@objectstore:8333", id="password_only"),
    pytest.param("http://ana-admin@objectstore:8333", id="user_only"),
    pytest.param("https://AKIAEJEMPLO:t0p-s3cr3t-clave@s3.example.com", id="https_access_key"),
]


@pytest.mark.parametrize("endpoint", CREDENTIAL_ENDPOINTS)
def test_s3_endpoint_with_credentials_is_rejected_without_echoing_them(
    monkeypatch: pytest.MonkeyPatch, endpoint: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "a")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "b")
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", endpoint)

    with pytest.raises(ValidationError) as excinfo:
        S3Settings()

    [line] = describe_settings_error(excinfo.value, S3Settings)
    assert line.startswith("Valor no válido en STREAMHOUSE_S3_ENDPOINT: ")
    # It says where the credentials belong instead of repeating them.
    assert "STREAMHOUSE_S3_ACCESS_KEY" in line
    assert "STREAMHOUSE_S3_SECRET_KEY" in line
    everything = f"{line}\n{excinfo.value}\n{excinfo.value!r}"
    assert [part for part in CREDENTIAL_PARTS if part in everything] == []


def test_s3_endpoint_the_url_parser_rejects_is_reported_without_echoing_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # urlsplit raises ValueError for this netloc (the fullwidth "#" turns into a delimiter under
    # NFKC) and CPython's message quotes the whole netloc, credentials included.
    endpoint = "http://ana-admin:t0p-s3cr3t-clave@exa\uff03mple.com"
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "a")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "b")
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", endpoint)

    with pytest.raises(ValidationError) as excinfo:
        S3Settings()

    [line] = describe_settings_error(excinfo.value, S3Settings)
    everything = f"{line}\n{excinfo.value}\n{excinfo.value!r}"
    assert [part for part in (*CREDENTIAL_PARTS, "exa\uff03mple") if part in everything] == []
    assert line.startswith("Valor no válido en STREAMHOUSE_S3_ENDPOINT: ")
    assert "http://" in line  # the usual hint about what a valid value looks like


def test_s3_secrets_are_not_shown_in_the_repr(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "clave-de-acceso")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "clave-secreta")

    text = repr(S3Settings())

    assert "clave-de-acceso" not in text
    assert "clave-secreta" not in text


def test_database_settings_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", "clave")

    settings = DatabaseSettings()

    assert (settings.host, settings.port, settings.name, settings.user) == (
        "localhost",
        5432,
        "streamhouse",
        "streamhouse",
    )
    assert "clave" not in repr(settings)


def test_dsn_quotes_special_characters(monkeypatch: pytest.MonkeyPatch) -> None:
    password = "p@ss/w:rd#1?x%20 &="
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", password)
    monkeypatch.setenv("STREAMHOUSE_DB_HOST", "db.internal")
    monkeypatch.setenv("STREAMHOUSE_DB_PORT", "6543")

    dsn = DatabaseSettings().dsn()

    assert dsn == (
        "postgresql://streamhouse:p%40ss%2Fw%3Ard%231%3Fx%2520%20%26%3D@db.internal:6543/streamhouse"
    )
    parts = urlsplit(dsn)
    assert unquote(parts.password or "") == password
    assert (parts.username, parts.hostname, parts.port, parts.path) == (
        "streamhouse",
        "db.internal",
        6543,
        "/streamhouse",
    )


def test_dsn_quotes_user_and_database_name(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", "clave")
    monkeypatch.setenv("STREAMHOUSE_DB_USER", "ana:corp/x")
    monkeypatch.setenv("STREAMHOUSE_DB_NAME", "datos/2026")

    dsn = DatabaseSettings().dsn()

    assert dsn == "postgresql://ana%3Acorp%2Fx:clave@localhost:5432/datos%2F2026"
    parts = urlsplit(dsn)
    assert (unquote(parts.username or ""), parts.password) == ("ana:corp/x", "clave")
    assert unquote(parts.path) == "/datos/2026"


@pytest.mark.parametrize("host", ["::1", "[::1]"])
def test_dsn_puts_an_ipv6_host_in_brackets_once(monkeypatch: pytest.MonkeyPatch, host: str) -> None:
    # In a URI the colons of an IPv6 address would be read as the start of the port.
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", "clave")
    monkeypatch.setenv("STREAMHOUSE_DB_HOST", host)

    dsn = DatabaseSettings().dsn()

    assert dsn == "postgresql://streamhouse:clave@[::1]:5432/streamhouse"
    parts = urlsplit(dsn)
    assert (parts.hostname, parts.port) == ("::1", 5432)
    assert conninfo_to_dict(dsn)["host"] == "::1"
    assert conninfo_to_dict(dsn)["port"] == "5432"


@pytest.mark.parametrize("host", ["localhost", "db.internal", "10.0.0.5"])
def test_dsn_leaves_other_hosts_as_they_are(monkeypatch: pytest.MonkeyPatch, host: str) -> None:
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", "clave")
    monkeypatch.setenv("STREAMHOUSE_DB_HOST", host)

    assert DatabaseSettings().dsn() == f"postgresql://streamhouse:clave@{host}:5432/streamhouse"


@pytest.mark.parametrize(
    ("model", "variables"),
    [
        (S3Settings, ["STREAMHOUSE_S3_ACCESS_KEY", "STREAMHOUSE_S3_SECRET_KEY"]),
        (DatabaseSettings, ["STREAMHOUSE_DB_PASSWORD"]),
    ],
)
def test_component_settings_missing_secret_names_variable(
    model: type[S3Settings | DatabaseSettings], variables: list[str]
) -> None:
    with pytest.raises(ValidationError) as excinfo:
        model()

    lines = describe_settings_error(excinfo.value, model)

    assert lines == [f"Falta la variable {variable}" for variable in variables]


def test_invalid_value_is_reported_by_variable_without_echoing_secrets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DB_PASSWORD", "clave-que-no-debe-salir")
    monkeypatch.setenv("STREAMHOUSE_DB_PORT", "no-es-un-puerto")

    with pytest.raises(ValidationError) as excinfo:
        DatabaseSettings()

    lines = describe_settings_error(excinfo.value, DatabaseSettings)
    assert len(lines) == 1
    assert lines[0].startswith("Valor no válido en STREAMHOUSE_DB_PORT")
    assert "clave-que-no-debe-salir" not in str(excinfo.value)
    assert "no-es-un-puerto" not in str(excinfo.value)


def test_components_read_only_their_own_variables_from_a_shared_dotenv(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text(
        "POSTGRES_PASSWORD=ajena\n"
        "STREAMHOUSE_LOG_LEVEL=DEBUG\n"
        "STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS=kafka:19092\n"
        "STREAMHOUSE_S3_ACCESS_KEY=clave-de-acceso\n"
        "STREAMHOUSE_S3_SECRET_KEY=clave-secreta\n"
        "STREAMHOUSE_DB_PASSWORD=clave-de-la-base\n"
    )

    assert KafkaSettings().bootstrap_servers == "kafka:19092"
    assert S3Settings().access_key.get_secret_value() == "clave-de-acceso"
    assert DatabaseSettings().password.get_secret_value() == "clave-de-la-base"


def test_a_process_without_database_secret_can_still_use_kafka_and_s3(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "a")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "b")

    assert KafkaSettings().bootstrap_servers
    assert S3Settings().buckets
    with pytest.raises(ValidationError):
        DatabaseSettings()


# --- producer ---------------------------------------------------------------------------------


def test_producer_settings_require_the_pepper_and_name_its_variable() -> None:
    with pytest.raises(ValidationError) as excinfo:
        ProducerSettings()

    assert describe_settings_error(excinfo.value, ProducerSettings) == [
        "Falta la variable STREAMHOUSE_PRODUCER_PEPPER"
    ]


def test_producer_settings_read_the_pepper_and_default_the_producer_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pepper = "-".join(["pimienta", "de", "prueba"])
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PEPPER", pepper)

    settings = ProducerSettings()

    assert settings.pepper.get_secret_value() == pepper
    assert settings.producer_id == "streamhouse-simulator"
    assert pepper not in repr(settings)


@pytest.mark.parametrize("length", [0, 1, 15], ids=["empty", "one", "fifteen"])
def test_producer_settings_reject_a_short_pepper_naming_the_variable_not_the_value(
    monkeypatch: pytest.MonkeyPatch, length: int
) -> None:
    pepper = "".join(["q"] * length)
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PEPPER", pepper)

    with pytest.raises(ValidationError) as excinfo:
        ProducerSettings()

    [line] = describe_settings_error(excinfo.value, ProducerSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_PRODUCER_PEPPER: ")
    assert "16" in line
    if pepper:
        assert pepper not in line
        assert pepper not in str(excinfo.value)


def test_producer_settings_accept_the_pepper_that_make_env_generates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pepper = bytes(range(24)).hex()  # 48 hex digits, like `openssl rand -hex 24`
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PEPPER", pepper)

    assert ProducerSettings().pepper.get_secret_value() == pepper


def test_producer_settings_accept_a_pepper_of_exactly_16_characters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pepper = "".join(["k"] * 16)
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PEPPER", pepper)

    assert ProducerSettings().pepper.get_secret_value() == pepper


def test_producer_settings_read_the_producer_id(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PEPPER", bytes(range(24)).hex())
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PRODUCER_ID", "simulador-2")

    assert ProducerSettings().producer_id == "simulador-2"


def test_streaming_settings_defaults_and_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    token = secrets.token_hex(8)
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", token)

    settings = StreamingSettings()

    assert settings.master == "local[2]"
    assert settings.bucket == "lakehouse"
    assert settings.checkpoint_prefix == "_checkpoints"
    assert settings.trigger_seconds == 5
    assert settings.jars_baked is False
    assert settings.max_offsets_per_trigger == 50_000
    assert settings.silver_max_files_per_trigger == 200
    assert settings.silver_checkpoint_name == "silver"
    assert settings.watermark == "1 hour"
    assert settings.window_watermark == "10 minutes"
    assert settings.aggregation_watermark == "1 minute"
    assert settings.reference_prefix == "reference"
    assert settings.bronze_retention_days == 30
    assert settings.quarantine_retention_days == 90
    assert settings.control_port == 8090
    assert settings.driver_memory == "1500m"
    assert settings.shuffle_partitions == 4
    assert settings.heartbeat_path == Path("/tmp/heartbeat")  # noqa: S108
    assert settings.driver_host is None
    assert settings.executor_memory == "1500m"
    assert settings.executor_cores == 2
    assert settings.cores_max == 2
    assert settings.fail_on_data_loss is True
    assert settings.control_token.get_secret_value() == token


def test_streaming_settings_read_the_prefixed_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_MASTER", "local[4]")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_TRIGGER_SECONDS", "10")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_HEARTBEAT_PATH", "/run/heartbeat")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_JARS_BAKED", "true")

    settings = StreamingSettings()

    assert settings.master == "local[4]"
    assert settings.trigger_seconds == 10
    assert settings.jars_baked is True
    assert settings.heartbeat_path == Path("/run/heartbeat")


def test_streaming_settings_read_the_cluster_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_DRIVER_HOST", "streaming")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_EXECUTOR_MEMORY", "3g")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_EXECUTOR_CORES", "1")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CORES_MAX", "4")

    settings = StreamingSettings()

    assert settings.driver_host == "streaming"
    assert settings.executor_memory == "3g"
    assert settings.executor_cores == 1
    assert settings.cores_max == 4


def test_streaming_settings_can_turn_fail_on_data_loss_off(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_FAIL_ON_DATA_LOSS", "false")

    assert StreamingSettings().fail_on_data_loss is False


def test_an_empty_driver_host_means_none(monkeypatch: pytest.MonkeyPatch) -> None:
    # `.env.example` documents the variable as `STREAMHOUSE_STREAMING_DRIVER_HOST=`: uncommenting
    # it as is must not hand Spark an empty host name.
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_DRIVER_HOST", "")

    assert StreamingSettings().driver_host is None


def test_the_backup_state_directory_is_read_from_the_environment_and_empty_means_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Only production mounts the host's backup state: without it, no backup is watched.
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))

    assert StreamingSettings().backup_state_dir is None
    monkeypatch.setenv("STREAMHOUSE_STREAMING_BACKUP_STATE_DIR", "/host-state")
    assert StreamingSettings().backup_state_dir == Path("/host-state")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_BACKUP_STATE_DIR", "")
    assert StreamingSettings().backup_state_dir is None
    monkeypatch.delenv("STREAMHOUSE_STREAMING_BACKUP_STATE_DIR")
    assert StreamingSettings(backup_state_dir="").backup_state_dir is None


def test_the_silver_checkpoint_name_is_read_from_the_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME", "silver-2.b_c")

    assert StreamingSettings().silver_checkpoint_name == "silver-2.b_c"


@pytest.mark.parametrize("name", ["", ".", "..", "silver/2", "../bronze", "silver 2", "sílver"])
def test_the_silver_checkpoint_name_is_one_path_segment(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    # It is the last segment of the checkpoint URI: a slash could point Silver at Bronze's.
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME", name)

    with pytest.raises(ValidationError) as excinfo:
        StreamingSettings()

    assert "silver_checkpoint_name" in str(excinfo.value)


@pytest.mark.parametrize("name", ["bronze", "cp_metrics_1m", "site_power_15m", "charging_sessions"])
def test_the_silver_checkpoint_name_cannot_be_another_querys(
    monkeypatch: pytest.MonkeyPatch, name: str
) -> None:
    # `bronze` would point Silver at Bronze's checkpoint, under the same prefix; so would the
    # names of the aggregations.
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME", name)

    with pytest.raises(ValidationError) as excinfo:
        StreamingSettings()

    [line] = describe_settings_error(excinfo.value, StreamingSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME: ")
    assert "STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME" in line.split(": ", 1)[1]
    assert name in line


WATERMARK_FIELDS = ["watermark", "window_watermark", "aggregation_watermark"]


@pytest.mark.parametrize("name", WATERMARK_FIELDS)
@pytest.mark.parametrize("value", ["1 hour", "30 minutes", "45 second", "2 days"])
def test_the_watermark_accepts_a_count_and_a_unit(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv(f"STREAMHOUSE_STREAMING_{name.upper()}", value)

    assert getattr(StreamingSettings(), name) == value


@pytest.mark.parametrize("name", WATERMARK_FIELDS)
@pytest.mark.parametrize("value", ["1h", "", "hour", "1 week", "-1 hour", " 1 hour"])
def test_a_watermark_spark_would_reject_fails_at_start_up_naming_the_variable(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    # Without the check, `1h` only fails inside `withWatermark`: the query dies and restarts.
    variable = f"STREAMHOUSE_STREAMING_{name.upper()}"
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv(variable, value)

    with pytest.raises(ValidationError) as excinfo:
        StreamingSettings()

    [line] = describe_settings_error(excinfo.value, StreamingSettings)
    assert line.startswith(f"Valor no válido en {variable}: ")
    assert variable in line.split(": ", 1)[1]
    assert "'1 hour'" in line


@pytest.mark.parametrize("prefix", ["reference", "ref-2.b_c"])
def test_the_reference_prefix_is_read_from_the_environment(
    monkeypatch: pytest.MonkeyPatch, prefix: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_REFERENCE_PREFIX", prefix)

    assert StreamingSettings().reference_prefix == prefix


@pytest.mark.parametrize("prefix", ["", ".", "..", "ref/2", "../bronze", "ref 2", "référence"])
def test_the_reference_prefix_is_one_path_segment(
    monkeypatch: pytest.MonkeyPatch, prefix: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_REFERENCE_PREFIX", prefix)

    with pytest.raises(ValidationError) as excinfo:
        StreamingSettings()

    assert "reference_prefix" in str(excinfo.value)


POSITIVE_STREAMING_FIELDS = [
    "trigger_seconds",
    "max_offsets_per_trigger",
    "silver_max_files_per_trigger",
    "shuffle_partitions",
    "executor_cores",
    "cores_max",
    "bronze_retention_days",
    "quarantine_retention_days",
]


@pytest.mark.parametrize("field", POSITIVE_STREAMING_FIELDS)
@pytest.mark.parametrize("value", ["0", "-1"])
def test_streaming_counts_and_durations_must_be_positive(
    monkeypatch: pytest.MonkeyPatch, field: str, value: str
) -> None:
    variable = f"STREAMHOUSE_STREAMING_{field.upper()}"
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv(variable, value)

    with pytest.raises(ValidationError) as excinfo:
        StreamingSettings()

    [line] = describe_settings_error(excinfo.value, StreamingSettings)
    assert line.startswith(f"Valor no válido en {variable}: ")


@pytest.mark.parametrize(
    ("value", "valid"),
    [("-1", False), ("0", True), ("1", True), ("65535", True), ("65536", False)],
)
def test_the_control_port_is_a_tcp_port_or_zero_to_disable_the_control_plane(
    monkeypatch: pytest.MonkeyPatch, value: str, valid: bool
) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_PORT", value)

    if valid:
        assert StreamingSettings().control_port == int(value)
    else:
        with pytest.raises(ValidationError, match="control_port"):
            StreamingSettings()


def test_streaming_settings_need_the_control_token_and_name_the_variable() -> None:
    with pytest.raises(ValidationError) as excinfo:
        StreamingSettings()  # type: ignore[call-arg]

    assert describe_settings_error(excinfo.value, StreamingSettings) == [
        "Falta la variable STREAMHOUSE_STREAMING_CONTROL_TOKEN"
    ]


@pytest.mark.parametrize("value", ["", "   "])
def test_an_empty_control_token_is_refused_without_echoing_it(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", value)

    with pytest.raises(ValidationError) as excinfo:
        StreamingSettings()

    [line] = describe_settings_error(excinfo.value, StreamingSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_STREAMING_CONTROL_TOKEN: ")


#: What the clients refuse as a bearer token: blank around it, a line break, not printable ASCII.
MALFORMED_TOKENS = ["abc123 ", " abc123", "abc123\n", "abc\r\n123", "tóken-123", "tok\x7fen"]


@pytest.mark.parametrize("variable", ["CONTROL_TOKEN", "CONTROL_READ_TOKEN"])
@pytest.mark.parametrize("value", MALFORMED_TOKENS)
def test_a_control_token_the_clients_would_refuse_is_refused_naming_the_variable_only(
    monkeypatch: pytest.MonkeyPatch, variable: str, value: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv(f"STREAMHOUSE_STREAMING_{variable}", value)

    with pytest.raises(ValidationError) as excinfo:
        StreamingSettings()

    [line] = describe_settings_error(excinfo.value, StreamingSettings)
    assert line.startswith(f"Valor no válido en STREAMHOUSE_STREAMING_{variable}: ")
    everything = f"{line}\n{excinfo.value}\n{excinfo.value!r}"
    assert value.strip() not in everything


@pytest.mark.parametrize("variable", ["CONTROL_TOKEN", "CONTROL_READ_TOKEN"])
def test_the_hexadecimal_tokens_the_env_script_generates_are_valid(
    monkeypatch: pytest.MonkeyPatch, variable: str
) -> None:
    full, read = secrets.token_hex(32), secrets.token_hex(32)
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", full)
    monkeypatch.setenv(f"STREAMHOUSE_STREAMING_{variable}", read)

    settings = StreamingSettings()

    assert settings.control_token.get_secret_value() == (
        read if variable == "CONTROL_TOKEN" else full
    )
    if variable == "CONTROL_READ_TOKEN":
        assert settings.control_read_token is not None
        assert settings.control_read_token.get_secret_value() == read


def test_silver_retention_must_exceed_bronze_s(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    assert StreamingSettings().silver_retention_days == 0

    monkeypatch.setenv("STREAMHOUSE_STREAMING_BRONZE_RETENTION_DAYS", "30")
    for bad in ("-1", "15", "30"):
        monkeypatch.setenv("STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS", bad)
        with pytest.raises(ValidationError) as excinfo:
            StreamingSettings()
        [line] = describe_settings_error(excinfo.value, StreamingSettings)
        assert line.startswith("Valor no válido en STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS: ")

    monkeypatch.setenv("STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS", "31")
    assert StreamingSettings().silver_retention_days == 31

    monkeypatch.setenv("STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS", "0")
    assert StreamingSettings().silver_retention_days == 0


def test_streaming_settings_hide_the_token_in_their_repr(monkeypatch: pytest.MonkeyPatch) -> None:
    token = secrets.token_hex(8)
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", token)

    settings = StreamingSettings()

    assert token not in repr(settings)
    assert token not in str(settings)


@pytest.mark.parametrize("value", [None, "", "   "])
def test_the_read_only_control_token_is_optional_and_an_empty_one_is_none(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    if value is not None:
        monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN", value)

    assert StreamingSettings().control_read_token is None


def test_the_read_only_control_token_is_read_and_kept_out_of_the_repr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    read_token = secrets.token_hex(8)
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN", read_token)

    settings = StreamingSettings()

    assert settings.control_read_token is not None
    assert settings.control_read_token.get_secret_value() == read_token
    assert read_token not in repr(settings)
    assert read_token not in str(settings)


def test_a_read_only_token_equal_to_the_full_one_is_refused_without_echoing_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    token = secrets.token_hex(8)
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", token)
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN", token)

    with pytest.raises(ValidationError) as excinfo:
        StreamingSettings()

    [line] = describe_settings_error(excinfo.value, StreamingSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN: ")
    assert "STREAMHOUSE_STREAMING_CONTROL_TOKEN" in line
    assert token not in line
    assert token not in str(excinfo.value)


# --- api --------------------------------------------------------------------------------------


def test_api_settings_require_the_key_pepper_and_name_its_variable() -> None:
    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()

    assert describe_settings_error(excinfo.value, ApiSettings) == [
        "Falta la variable STREAMHOUSE_API_KEY_PEPPER"
    ]


def test_api_settings_defaults_and_a_pepper_kept_out_of_the_repr(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pepper = secrets.token_hex(24)
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", pepper)

    settings = ApiSettings()

    assert settings.key_pepper.get_secret_value() == pepper
    assert settings.model_dump(exclude={"key_pepper"}) == {
        "bind_host": "127.0.0.1",
        "port": 8000,
        "rate_limit_per_minute": 120,
        "rate_limit_burst": 30,
        "default_page_size": 1000,
        "max_page_size": 4_000,
        "settle_seconds": 7200,
        "max_concurrent_queries": 4,
        "duckdb_memory_limit": "256MB",
        "duckdb_threads": 2,
        "request_threads": 16,
        "export_url_ttl_seconds": 900,
        "export_retention_days": 7,
        "max_open_exports": 3,
        "max_exports_per_day": 10,
        "max_grants_per_day": 20,
        "max_in_flight_per_key": 2,
        "limit_concurrency": 48,
        "forwarded_allow_ips": "127.0.0.1",
        "auth_failures_per_minute": 20,
        "auth_failures_burst": 10,
        "export_worker_enabled": True,
        "export_poll_seconds": 5.0,
        "export_duckdb_memory_limit": "256MB",
        "export_duckdb_temp_directory": "",
        "export_duckdb_max_temp_directory_size": "8GB",
        "quality_max_concurrent": 4,
        "quality_max_object_bytes": 10_485_760,
        "public_s3_endpoint": None,
        "signing_access_key": None,
        "signing_secret_key": None,
        "metrics_token": None,
    }
    assert pepper not in repr(settings)
    assert pepper not in str(settings)


def test_api_metrics_token_is_kept_out_of_the_repr_and_blank_counts_as_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pepper = secrets.token_hex(24)
    token = secrets.token_hex(24)
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", pepper)
    monkeypatch.setenv("STREAMHOUSE_API_METRICS_TOKEN", token)

    settings = ApiSettings()
    assert settings.metrics_token is not None
    assert settings.metrics_token.get_secret_value() == token
    assert token not in repr(settings)
    assert token not in str(settings)

    monkeypatch.setenv("STREAMHOUSE_API_METRICS_TOKEN", "   ")
    assert ApiSettings().metrics_token is None


def test_api_settings_read_the_prefixed_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_BIND_HOST", "10.0.0.5")
    monkeypatch.setenv("STREAMHOUSE_API_PORT", "9000")
    monkeypatch.setenv("STREAMHOUSE_API_RATE_LIMIT_PER_MINUTE", "60")
    monkeypatch.setenv("STREAMHOUSE_API_RATE_LIMIT_BURST", "5")
    monkeypatch.setenv("STREAMHOUSE_API_PUBLIC_S3_ENDPOINT", "https://s3.example.com")

    settings = ApiSettings()

    assert (settings.bind_host, settings.port) == ("10.0.0.5", 9000)
    assert (settings.rate_limit_per_minute, settings.rate_limit_burst) == (60, 5)
    assert settings.public_s3_endpoint == "https://s3.example.com"


def test_the_api_reads_no_gold_prefix(monkeypatch: pytest.MonkeyPatch) -> None:
    # The holder's data come from Silver and the sessions aggregate: nothing in the API
    # reads Gold, so a leftover variable is ignored like any unknown one.
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_GOLD_PREFIX", "oro")

    assert "gold_prefix" not in ApiSettings().model_dump()


@pytest.mark.parametrize("length", [0, 15], ids=["empty", "fifteen"])
def test_a_short_api_key_pepper_gets_the_producers_message_without_its_value(
    monkeypatch: pytest.MonkeyPatch, length: int
) -> None:
    pepper = secrets.token_hex(8)[:length]
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", pepper)
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PEPPER", pepper)

    with pytest.raises(ValidationError) as api_error:
        ApiSettings()
    with pytest.raises(ValidationError) as producer_error:
        ProducerSettings()

    [line] = describe_settings_error(api_error.value, ApiSettings)
    [producer_line] = describe_settings_error(producer_error.value, ProducerSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_API_KEY_PEPPER: ")
    assert line.split(": ", 1)[1] == producer_line.split(": ", 1)[1]
    if pepper:
        assert pepper not in f"{line}\n{api_error.value}\n{api_error.value!r}"


def test_api_settings_accept_a_key_pepper_of_exactly_16_characters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pepper = secrets.token_hex(8)
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", pepper)

    assert ApiSettings().key_pepper.get_secret_value() == pepper


@pytest.mark.parametrize("value", ["", "   "], ids=["empty", "blank"])
def test_an_empty_public_s3_endpoint_means_none(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    # Like the streaming driver's host: a variable set to nothing means none, not an invalid URL.
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_PUBLIC_S3_ENDPOINT", value)

    assert ApiSettings().public_s3_endpoint is None


@pytest.mark.parametrize("endpoint", ["localhost:8333", "ftp://objectstore:8333", "https:///b"])
def test_a_public_s3_endpoint_without_http_scheme_or_host_is_reported_by_variable(
    monkeypatch: pytest.MonkeyPatch, endpoint: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_PUBLIC_S3_ENDPOINT", endpoint)

    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()

    [line] = describe_settings_error(excinfo.value, ApiSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_API_PUBLIC_S3_ENDPOINT: ")
    assert "http://" in line  # the same hint as STREAMHOUSE_S3_ENDPOINT's


@pytest.mark.parametrize(
    "endpoint",
    [
        *CREDENTIAL_ENDPOINTS,
        # urlsplit itself refuses this netloc, and its message would quote it (see the S3 test).
        pytest.param("http://ana-admin:t0p-s3cr3t-clave@exa\uff03mple.com", id="unparsable"),
    ],
)
def test_a_public_s3_endpoint_with_credentials_is_rejected_without_echoing_them(
    monkeypatch: pytest.MonkeyPatch, endpoint: str
) -> None:
    # The presigned links carry this host to the clients: a user or a password must not ride along.
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_PUBLIC_S3_ENDPOINT", endpoint)

    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()

    [line] = describe_settings_error(excinfo.value, ApiSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_API_PUBLIC_S3_ENDPOINT: ")
    everything = f"{line}\n{excinfo.value}\n{excinfo.value!r}"
    assert [part for part in (*CREDENTIAL_PARTS, "exa\uff03mple") if part in everything] == []


@pytest.mark.parametrize(
    "field", ["rate_limit_per_minute", "rate_limit_burst", "export_url_ttl_seconds"]
)
@pytest.mark.parametrize("value", ["0", "-1"])
def test_the_api_rate_limit_and_the_link_lifetime_must_be_positive(
    monkeypatch: pytest.MonkeyPatch, field: str, value: str
) -> None:
    variable = f"STREAMHOUSE_API_{field.upper()}"
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv(variable, value)

    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()

    [line] = describe_settings_error(excinfo.value, ApiSettings)
    assert line.startswith(f"Valor no válido en {variable}: ")


@pytest.mark.parametrize(("value", "valid"), [("604800", True), ("604801", False)])
def test_an_export_link_lives_at_most_the_seven_days_sigv4_allows(
    monkeypatch: pytest.MonkeyPatch, value: str, valid: bool
) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_EXPORT_URL_TTL_SECONDS", value)

    if valid:
        assert ApiSettings().export_url_ttl_seconds == int(value)
    else:
        with pytest.raises(ValidationError, match="export_url_ttl_seconds"):
            ApiSettings()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("max_concurrent_queries", "0"),
        ("duckdb_threads", "0"),
        ("request_threads", "3"),
        ("request_threads", "65"),
        ("default_page_size", "0"),
        ("max_page_size", "0"),
        ("settle_seconds", "-1"),
        ("duckdb_memory_limit", "256"),
        ("duckdb_memory_limit", "256 MB"),
        ("duckdb_memory_limit", "256mb"),
        ("duckdb_memory_limit", "1.5GB"),
        ("duckdb_memory_limit", "0MB"),
        ("duckdb_memory_limit", "-1GB"),
        ("duckdb_memory_limit", "2TB"),
        ("duckdb_memory_limit", "256MB "),
        ("export_poll_seconds", "0"),
        ("export_poll_seconds", "-1"),
        ("export_duckdb_memory_limit", "256"),
        ("export_duckdb_memory_limit", "1.5GB"),
        ("export_duckdb_memory_limit", "0MB"),
        ("export_worker_enabled", "maybe"),
        ("max_open_exports", "0"),
        ("max_exports_per_day", "0"),
        ("max_grants_per_day", "0"),
        ("max_in_flight_per_key", "0"),
        ("limit_concurrency", "7"),
        ("auth_failures_per_minute", "0"),
        ("auth_failures_burst", "0"),
        ("export_retention_days", "0"),
    ],
)
def test_the_query_settings_fail_at_start_not_in_every_request(
    monkeypatch: pytest.MonkeyPatch, field: str, value: str
) -> None:
    variable = f"STREAMHOUSE_API_{field.upper()}"
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv(variable, value)

    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()

    [line] = describe_settings_error(excinfo.value, ApiSettings)
    assert line.startswith(f"Valor no válido en {variable}: ")


def test_in_flight_per_key_cannot_exceed_concurrent_queries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_MAX_CONCURRENT_QUERIES", "3")
    monkeypatch.setenv("STREAMHOUSE_API_MAX_IN_FLIGHT_PER_KEY", "4")

    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()

    [line] = describe_settings_error(excinfo.value, ApiSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_API_MAX_IN_FLIGHT_PER_KEY: ")
    assert "STREAMHOUSE_API_MAX_CONCURRENT_QUERIES (3)" in line


def test_forwarded_allow_ips_accepts_addresses_and_networks_and_refuses_wildcards(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv(
        "STREAMHOUSE_API_FORWARDED_ALLOW_IPS", " 127.0.0.1 , 10.231.18.0/24, ::1, fd00::/64 "
    )

    assert ApiSettings().forwarded_allow_ips == "127.0.0.1,10.231.18.0/24,::1,fd00::/64"

    for bad in (
        "",
        "   ",
        "*",
        "127.0.0.1,*",
        "127.0.0.1,,::1",
        "not-an-ip-secret",
        "10.0.0.1/99",
        "10.231.18.5/24",
    ):
        monkeypatch.setenv("STREAMHOUSE_API_FORWARDED_ALLOW_IPS", bad)
        with pytest.raises(ValidationError) as excinfo:
            ApiSettings()
        [line] = describe_settings_error(excinfo.value, ApiSettings)
        assert line.startswith("Valor no válido en STREAMHOUSE_API_FORWARDED_ALLOW_IPS: ")
        assert "not-an-ip-secret" not in f"{line}\n{excinfo.value}\n{excinfo.value!r}"


def test_the_largest_page_is_at_least_the_default_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_DEFAULT_PAGE_SIZE", "500")
    monkeypatch.setenv("STREAMHOUSE_API_MAX_PAGE_SIZE", "499")

    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()

    [line] = describe_settings_error(excinfo.value, ApiSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_API_MAX_PAGE_SIZE: ")
    assert "STREAMHOUSE_API_DEFAULT_PAGE_SIZE (500)" in line


def test_the_largest_page_may_be_one_row_less_than_a_page_s_query_may_ask_for(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The query of a page asks for one row more than the page: up to PAGE_QUERY_MAX_ROWS, DuckDB
    answers it with a Top-N (its plan is read in tests/unit/api/portability/test_query_plan.py)."""
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_MAX_PAGE_SIZE", str(PAGE_QUERY_MAX_ROWS - 1))

    assert ApiSettings().max_page_size == PAGE_QUERY_MAX_ROWS - 1


@pytest.mark.parametrize("value", [str(PAGE_QUERY_MAX_ROWS), "10000"])
def test_a_larger_page_is_refused_naming_its_variable_and_why_without_its_value(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_MAX_PAGE_SIZE", value)

    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()

    [line] = describe_settings_error(excinfo.value, ApiSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_API_MAX_PAGE_SIZE: ")
    assert "Top-N" in line
    assert "every row of the holder" in line
    assert value not in line


def test_the_query_settings_accept_their_bounds(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    for variable, value in {
        "MAX_CONCURRENT_QUERIES": "1",
        "MAX_IN_FLIGHT_PER_KEY": "1",
        "DUCKDB_THREADS": "1",
        "DUCKDB_MEMORY_LIMIT": "1KB",
        "DEFAULT_PAGE_SIZE": "1",
        "MAX_PAGE_SIZE": "1",
        "SETTLE_SECONDS": "0",
    }.items():
        monkeypatch.setenv(f"STREAMHOUSE_API_{variable}", value)

    settings = ApiSettings()

    assert (settings.max_concurrent_queries, settings.duckdb_threads) == (1, 1)
    assert (settings.default_page_size, settings.max_page_size) == (1, 1)
    assert (settings.duckdb_memory_limit, settings.settle_seconds) == ("1KB", 0)


@pytest.mark.parametrize("value", ["512KB", "256MB", "16GB"])
def test_the_duckdb_memory_limit_takes_kb_mb_or_gb(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_DUCKDB_MEMORY_LIMIT", value)

    assert ApiSettings().duckdb_memory_limit == value


def test_the_export_worker_reads_its_prefixed_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    monkeypatch.setenv("STREAMHOUSE_API_EXPORT_WORKER_ENABLED", "false")
    monkeypatch.setenv("STREAMHOUSE_API_EXPORT_POLL_SECONDS", "0.5")
    monkeypatch.setenv("STREAMHOUSE_API_EXPORT_DUCKDB_MEMORY_LIMIT", "512MB")
    monkeypatch.setenv("STREAMHOUSE_API_EXPORT_DUCKDB_TEMP_DIRECTORY", "/var/lib/streamhouse/spill")
    monkeypatch.setenv("STREAMHOUSE_API_EXPORT_DUCKDB_MAX_TEMP_DIRECTORY_SIZE", "4GB")

    settings = ApiSettings()

    assert settings.export_worker_enabled is False
    assert (settings.export_poll_seconds, settings.export_duckdb_memory_limit) == (0.5, "512MB")
    assert settings.export_duckdb_temp_directory == "/var/lib/streamhouse/spill"
    assert settings.export_duckdb_max_temp_directory_size == "4GB"


def test_signing_needs_both_halves(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_API_KEY_PEPPER", secrets.token_hex(24))
    access_key = secrets.token_hex(12)
    secret_key = secrets.token_hex(24)

    defaults = ApiSettings()
    assert (defaults.signing_access_key, defaults.signing_secret_key) == (None, None)
    assert defaults.export_duckdb_temp_directory == ""
    assert defaults.export_duckdb_max_temp_directory_size == "8GB"
    assert defaults.quality_max_concurrent == 4
    assert defaults.quality_max_object_bytes == 10_485_760

    monkeypatch.setenv("STREAMHOUSE_API_SIGNING_ACCESS_KEY", access_key)
    monkeypatch.setenv("STREAMHOUSE_API_SIGNING_SECRET_KEY", "   ")
    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()
    [line] = describe_settings_error(excinfo.value, ApiSettings)
    assert "STREAMHOUSE_API_SIGNING_SECRET_KEY" in line
    assert access_key not in f"{line}\n{excinfo.value}\n{excinfo.value!r}"

    monkeypatch.setenv("STREAMHOUSE_API_SIGNING_ACCESS_KEY", "")
    monkeypatch.setenv("STREAMHOUSE_API_SIGNING_SECRET_KEY", secret_key)
    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()
    [line] = describe_settings_error(excinfo.value, ApiSettings)
    assert "STREAMHOUSE_API_SIGNING_ACCESS_KEY" in line
    assert secret_key not in f"{line}\n{excinfo.value}\n{excinfo.value!r}"

    monkeypatch.setenv("STREAMHOUSE_API_SIGNING_ACCESS_KEY", "bad\nkey")
    monkeypatch.setenv("STREAMHOUSE_API_SIGNING_SECRET_KEY", secret_key)
    with pytest.raises(ValidationError) as excinfo:
        ApiSettings()
    [line] = describe_settings_error(excinfo.value, ApiSettings)
    assert "STREAMHOUSE_API_SIGNING_ACCESS_KEY" in line

    monkeypatch.setenv("STREAMHOUSE_API_SIGNING_ACCESS_KEY", access_key)
    monkeypatch.setenv("STREAMHOUSE_API_SIGNING_SECRET_KEY", secret_key)
    configured = ApiSettings()
    assert configured.signing_access_key is not None
    assert configured.signing_secret_key is not None
    assert configured.signing_access_key.get_secret_value() == access_key
    assert configured.signing_secret_key.get_secret_value() == secret_key


# --- dashboard --------------------------------------------------------------------------------


def test_dashboard_settings_need_no_secret_and_default_to_the_compose_network() -> None:
    assert DashboardSettings().model_dump() == {
        "api_url": "http://api:8000",
        "public_api_url": "",
        "gold_uri": "",
        "quality_uri": "",
        "data_docs_url": "",
        "bind_host": "127.0.0.1",
        "port": 8501,
        "duckdb_memory_limit": "256MB",
        "duckdb_temp_directory": "",
        "duckdb_max_temp_directory_size": "2GB",
        "max_concurrent_queries": 4,
    }


def test_dashboard_settings_read_the_prefixed_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    for variable, value in {
        "API_URL": "http://localhost:8000",
        "PUBLIC_API_URL": "https://api.example.test",
        "GOLD_URI": "s3://oro/marts",
        "QUALITY_URI": "/srv/calidad",
        "DATA_DOCS_URL": "https://calidad.example.com/",
        "BIND_HOST": "10.0.0.5",
        "PORT": "8600",
        "DUCKDB_MEMORY_LIMIT": "1GB",
        "DUCKDB_TEMP_DIRECTORY": "/var/lib/streamhouse/spill/dashboard",
        "DUCKDB_MAX_TEMP_DIRECTORY_SIZE": "4GB",
        "MAX_CONCURRENT_QUERIES": "6",
    }.items():
        monkeypatch.setenv(f"STREAMHOUSE_DASHBOARD_{variable}", value)

    assert DashboardSettings().model_dump() == {
        "api_url": "http://localhost:8000",
        "public_api_url": "https://api.example.test",
        "gold_uri": "s3://oro/marts",
        "quality_uri": "/srv/calidad",
        "data_docs_url": "https://calidad.example.com/",
        "bind_host": "10.0.0.5",
        "port": 8600,
        "duckdb_memory_limit": "1GB",
        "duckdb_temp_directory": "/var/lib/streamhouse/spill/dashboard",
        "duckdb_max_temp_directory_size": "4GB",
        "max_concurrent_queries": 6,
    }


@pytest.mark.parametrize(("value", "valid"), [("1", True), ("0", False), ("-1", False)])
def test_the_dashboard_runs_at_least_one_query_at_a_time(
    monkeypatch: pytest.MonkeyPatch, value: str, valid: bool
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES", value)

    if valid:
        assert DashboardSettings().max_concurrent_queries == int(value)
        return
    with pytest.raises(ValidationError) as excinfo:
        DashboardSettings()
    [line] = describe_settings_error(excinfo.value, DashboardSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_DASHBOARD_MAX_CONCURRENT_QUERIES: ")


@pytest.mark.parametrize(
    ("value", "valid"),
    [("1", True), ("65535", True), ("0", False), ("65536", False), ("70000", False), ("-1", False)],
)
def test_the_dashboard_listens_on_a_port_from_1_to_65535(
    monkeypatch: pytest.MonkeyPatch, value: str, valid: bool
) -> None:
    # Out of range, Streamlit died with a traceback (70000) or listened on a random port (0).
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_PORT", value)

    if valid:
        assert DashboardSettings().port == int(value)
        return
    with pytest.raises(ValidationError) as excinfo:
        DashboardSettings()
    [line] = describe_settings_error(excinfo.value, DashboardSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_DASHBOARD_PORT: ")


@pytest.mark.parametrize("variable", ["GOLD_URI", "QUALITY_URI"])
@pytest.mark.parametrize("value", ["s3://lakehouse/gold*", "/srv/calidad?", "s3://q[1]", "/srv/**"])
def test_a_gold_or_quality_root_with_a_wildcard_fails_at_start_naming_its_variable(
    monkeypatch: pytest.MonkeyPatch, variable: str, value: str
) -> None:
    # DuckDB would take it for a pattern: a root such as gold* also read gold-old/ beside it.
    monkeypatch.setenv(f"STREAMHOUSE_DASHBOARD_{variable}", value)

    with pytest.raises(ValidationError) as excinfo:
        DashboardSettings()

    [line] = describe_settings_error(excinfo.value, DashboardSettings)
    assert line.startswith(f"Valor no válido en STREAMHOUSE_DASHBOARD_{variable}: ")


@pytest.mark.parametrize("value", ["256", "256 MB", "256mb", "1.5GB", "0MB", "2TB"])
def test_a_dashboard_duckdb_memory_limit_duckdb_would_refuse_fails_at_start(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT", value)

    with pytest.raises(ValidationError) as excinfo:
        DashboardSettings()

    [line] = describe_settings_error(excinfo.value, DashboardSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_DASHBOARD_DUCKDB_MEMORY_LIMIT: ")


@pytest.mark.parametrize(
    ("buckets", "expected"),
    [
        ({}, ("s3://lakehouse/gold", "s3://quality")),
        (
            {"LAKEHOUSE_BUCKET": "lago", "QUALITY_BUCKET": "calidad"},
            ("s3://lago/gold", "s3://calidad"),
        ),
    ],
    ids=["default-buckets", "configured-buckets"],
)
def test_empty_gold_and_quality_uris_are_those_of_the_buckets_of_the_store(
    monkeypatch: pytest.MonkeyPatch, buckets: dict[str, str], expected: tuple[str, str]
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))
    for variable, value in buckets.items():
        monkeypatch.setenv(f"STREAMHOUSE_S3_{variable}", value)
    s3 = S3Settings()
    settings = DashboardSettings()

    assert (settings.resolved_gold_uri(s3), settings.resolved_quality_uri(s3)) == expected


def test_gold_and_quality_uris_that_are_given_are_kept_as_they_are(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_GOLD_URI", "/srv/gold")
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_QUALITY_URI", "s3://otro/calidad")
    s3 = S3Settings()
    settings = DashboardSettings()

    assert settings.resolved_gold_uri(s3) == "/srv/gold"
    assert settings.resolved_quality_uri(s3) == "s3://otro/calidad"


@pytest.mark.parametrize("value", ["", "   "], ids=["empty", "blank"])
def test_blank_gold_and_quality_uris_count_as_empty(
    monkeypatch: pytest.MonkeyPatch, value: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_GOLD_URI", value)
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_QUALITY_URI", value)
    s3 = S3Settings()
    settings = DashboardSettings()

    assert settings.resolved_gold_uri(s3) == "s3://lakehouse/gold"
    assert settings.resolved_quality_uri(s3) == "s3://quality"


@pytest.mark.parametrize(
    "api_url",
    ["localhost:8000", "ftp://api:8000", "https:///me", "http://api:abc/", "http://api:99999/"],
)
def test_an_api_url_without_http_scheme_or_host_is_reported_by_variable(
    monkeypatch: pytest.MonkeyPatch, api_url: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_API_URL", api_url)

    with pytest.raises(ValidationError) as excinfo:
        DashboardSettings()

    [line] = describe_settings_error(excinfo.value, DashboardSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_DASHBOARD_API_URL: ")
    assert api_url not in f"{line}\n{excinfo.value}\n{excinfo.value!r}"


def test_the_example_of_an_invalid_api_url_is_the_apis_not_the_stores() -> None:
    with pytest.raises(ValidationError) as excinfo:
        DashboardSettings(api_url="localhost:8000")

    [line] = describe_settings_error(excinfo.value, DashboardSettings)
    assert "http://api:8000" in line
    assert "8333" not in line


@pytest.mark.parametrize(
    "api_url",
    [
        *CREDENTIAL_ENDPOINTS,
        # urlsplit's own error quotes the whole netloc, credentials included.
        pytest.param("http://ana-admin:t0p-s3cr3t-clave@exa\uff03mple.com", id="parser_error"),
    ],
)
def test_an_api_url_with_credentials_is_rejected_without_echoing_them(
    monkeypatch: pytest.MonkeyPatch, api_url: str
) -> None:
    # It would end up in a log or in the curl the portability page shows.
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_API_URL", api_url)

    with pytest.raises(ValidationError) as excinfo:
        DashboardSettings()

    [line] = describe_settings_error(excinfo.value, DashboardSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_DASHBOARD_API_URL: ")
    everything = f"{line}\n{excinfo.value}\n{excinfo.value!r}"
    assert [part for part in (*CREDENTIAL_PARTS, "exa\uff03mple") if part in everything] == []
    # It says where the API's credential goes (the demo key, never the store's keys), or, when
    # the URL does not even parse, what a valid one looks like.
    assert ("http://" if "\uff03" in api_url else "STREAMHOUSE_DASHBOARD_DEMO_API_KEY") in line
    assert "STREAMHOUSE_S3_ACCESS_KEY" not in line


@pytest.mark.parametrize(
    "data_docs_url",
    [
        "",
        "   ",
        "/data_docs/index.html",
        "/",
        "http://localhost:9000/data_docs/index.html",
        "https://calidad.example.com/",
    ],
)
def test_a_data_docs_url_that_is_empty_a_path_or_an_http_url_is_accepted(
    monkeypatch: pytest.MonkeyPatch, data_docs_url: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DATA_DOCS_URL", data_docs_url)

    assert DashboardSettings().data_docs_url == data_docs_url


@pytest.mark.parametrize(
    "data_docs_url",
    [
        "docs/index.html",
        "localhost:9000/data_docs",
        "ftp://calidad.example.com/",
        "javascript:alert(1)",
        "https:///data_docs",
        "//calidad.example.com/data_docs",
        "/\\calidad.example.com/data_docs",
        # A browser drops tabs and line breaks from a URL: ``/\t/host`` is ``//host`` to it.
        "/\t/calidad.example.com",
        "/\n/calidad.example.com",
        "/\r/calidad.example.com",
        "https://calidad .example.com/",
        "https://calidad.example.com/\x01x",
        "https://calidad.example.com:abc/",
    ],
)
def test_a_data_docs_url_that_is_neither_a_path_nor_an_http_url_is_reported_by_variable(
    monkeypatch: pytest.MonkeyPatch, data_docs_url: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DATA_DOCS_URL", data_docs_url)

    with pytest.raises(ValidationError) as excinfo:
        DashboardSettings()

    [line] = describe_settings_error(excinfo.value, DashboardSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_DASHBOARD_DATA_DOCS_URL: ")
    assert data_docs_url not in f"{line}\n{excinfo.value}\n{excinfo.value!r}"


@pytest.mark.parametrize(
    "data_docs_url",
    [
        *CREDENTIAL_ENDPOINTS,
        pytest.param("http://ana-admin:t0p-s3cr3t-clave@exa\uff03mple.com", id="parser_error"),
    ],
)
def test_a_data_docs_url_with_credentials_is_rejected_without_echoing_them(
    monkeypatch: pytest.MonkeyPatch, data_docs_url: str
) -> None:
    # Anyone who opens the quality page sees the link.
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DATA_DOCS_URL", data_docs_url)

    with pytest.raises(ValidationError) as excinfo:
        DashboardSettings()

    [line] = describe_settings_error(excinfo.value, DashboardSettings)
    assert line.startswith("Valor no válido en STREAMHOUSE_DASHBOARD_DATA_DOCS_URL: ")
    everything = f"{line}\n{excinfo.value}\n{excinfo.value!r}"
    assert [part for part in (*CREDENTIAL_PARTS, "exa\uff03mple") if part in everything] == []


@pytest.mark.parametrize("value", [None, "", "   "], ids=["unset", "empty", "blank"])
def test_the_demo_api_key_is_required_and_an_empty_one_counts_as_missing(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    # Compose passes the variable as ${STREAMHOUSE_DASHBOARD_DEMO_API_KEY:-}: empty when unset.
    if value is not None:
        monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DEMO_API_KEY", value)

    with pytest.raises(ValidationError) as excinfo:
        DashboardDemoSettings()

    assert describe_settings_error(excinfo.value, DashboardDemoSettings) == [
        "Falta la variable STREAMHOUSE_DASHBOARD_DEMO_API_KEY"
    ]


def test_an_empty_demo_api_key_in_the_dotenv_counts_as_missing(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("STREAMHOUSE_DASHBOARD_DEMO_API_KEY=\n")

    with pytest.raises(ValidationError) as excinfo:
        DashboardDemoSettings()

    assert describe_settings_error(excinfo.value, DashboardDemoSettings) == [
        "Falta la variable STREAMHOUSE_DASHBOARD_DEMO_API_KEY"
    ]


def test_the_demo_api_key_is_read_and_kept_out_of_the_repr(monkeypatch: pytest.MonkeyPatch) -> None:
    key = secrets.token_hex(16)
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DEMO_API_KEY", key)

    settings = DashboardDemoSettings()

    assert settings.demo_api_key.get_secret_value() == key
    assert key not in repr(settings)
    assert key not in str(settings)


def test_the_dashboard_settings_never_carry_the_demo_api_key(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DEMO_API_KEY", secrets.token_hex(16))

    assert "demo_api_key" not in DashboardSettings().model_dump()


@pytest.mark.parametrize("endpoint", ["http://objectstore:abc", "http://objectstore:99999"])
def test_an_s3_endpoint_with_a_port_that_is_not_one_is_rejected(
    monkeypatch: pytest.MonkeyPatch, endpoint: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "a")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "b")
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", endpoint)

    with pytest.raises(ValidationError) as excinfo:
        S3Settings()

    [line] = describe_settings_error(excinfo.value, S3Settings)
    assert line.startswith("Valor no válido en STREAMHOUSE_S3_ENDPOINT: ")


@pytest.mark.parametrize(
    "api_url",
    ["http://api", "http://api:8000", "https://api.example.com:443/x", "http://[::1]:8000"],
)
def test_service_urls_with_or_without_a_port_and_with_ipv6_stay_valid(
    monkeypatch: pytest.MonkeyPatch, api_url: str
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_API_URL", api_url)
    monkeypatch.setenv("STREAMHOUSE_DASHBOARD_DATA_DOCS_URL", api_url)

    settings = DashboardSettings()

    assert (settings.api_url, settings.data_docs_url) == (api_url, api_url)
