"""Runtime settings loaded from ``STREAMHOUSE_*`` environment variables (and a local ``.env``)."""

from __future__ import annotations

import ipaddress
import re
from functools import lru_cache
from pathlib import Path
from typing import Any, Literal
from urllib.parse import quote, urlsplit

from pydantic import (
    Field,
    SecretBytes,
    SecretStr,
    ValidationError,
    ValidationInfo,
    field_validator,
)
from pydantic_core import PydanticCustomError
from pydantic_settings import BaseSettings, SettingsConfigDict

from streamhouse.http import header_safe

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
    service: str = Field(default="cli", pattern=r"^[a-z0-9][a-z0-9-]{0,62}$")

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


class KafkaSettings(BaseSettings):
    """Kafka connection (``STREAMHOUSE_KAFKA_*``)."""

    model_config = SettingsConfigDict(**BASE_SETTINGS_CONFIG, env_prefix="STREAMHOUSE_KAFKA_")

    bootstrap_servers: str = "localhost:9092"


#: Shortest pepper accepted: 16 characters; ``make env`` generates 48 hex digits.
_MIN_PEPPER_LENGTH = 16


def _require_a_long_pepper(value: SecretStr) -> SecretStr:
    """Reject a pepper shorter than 16 characters (an empty one keys the HMAC with nothing).

    The message is fixed text: it never repeats the value nor its length.
    """
    if len(value.get_secret_value()) < _MIN_PEPPER_LENGTH:
        raise PydanticCustomError(
            "pepper_too_short",
            "debe tener al menos 16 caracteres; make env genera 48 con openssl rand -hex 24",
        )
    return value


class ProducerSettings(BaseSettings):
    """The event simulator (``STREAMHOUSE_PRODUCER_*``).

    ``pepper`` is the secret of the HMAC that pseudonymises the drivers' identifiers; it has no
    default, must have at least 16 characters, and changing it changes every pseudonym the
    simulator produces. ``producer_id`` is the
    Kafka ``client.id`` and the origin the events carry (default ``streamhouse-simulator``).
    """

    model_config = SettingsConfigDict(**BASE_SETTINGS_CONFIG, env_prefix="STREAMHOUSE_PRODUCER_")

    pepper: SecretStr
    producer_id: str = "streamhouse-simulator"

    @field_validator("pepper")
    @classmethod
    def _pepper_is_long_enough(cls, value: SecretStr) -> SecretStr:
        return _require_a_long_pepper(value)


_ENDPOINT_FORMAT = "debe ser una URL http:// o https:// con host, por ejemplo http://localhost:8333"
_API_URL_FORMAT = "debe ser una URL http:// o https:// con host, por ejemplo http://api:8000"
_DATA_DOCS_URL_FORMAT = (
    "debe estar vacía, ser una ruta que empiece por / o una URL http:// o https:// con host, "
    "por ejemplo https://calidad.example.com/"
)


def _require_http_url_without_credentials(value: str) -> str:
    """Reject an endpoint boto3 cannot use, or one that carries a user or a password.

    ``localhost:8333`` parses as scheme ``localhost``, which boto3 refuses. The credentials
    belong in ``STREAMHOUSE_S3_ACCESS_KEY`` and ``STREAMHOUSE_S3_SECRET_KEY``: an endpoint gets
    printed (the smoke check) and handed out (in presigned links), so a ``user:password@`` would
    travel with it. No message repeats ``value``, nor the text of the parser's own error, which
    quotes the whole netloc.
    """
    try:
        parts = urlsplit(value)
    except ValueError:
        raise PydanticCustomError("endpoint_url", _ENDPOINT_FORMAT) from None
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise PydanticCustomError("endpoint_url", _ENDPOINT_FORMAT)
    try:
        parts.port  # noqa: B018 - reading it checks that a port is a number from 0 to 65535
    except ValueError:
        raise PydanticCustomError("endpoint_url", _ENDPOINT_FORMAT) from None
    if "@" in parts.netloc:
        raise PydanticCustomError(
            "endpoint_credentials",
            "no debe incluir usuario ni contraseña: las credenciales van en "
            "STREAMHOUSE_S3_ACCESS_KEY y STREAMHOUSE_S3_SECRET_KEY",
        )
    return value


class S3Settings(BaseSettings):
    """S3-compatible object store (``STREAMHOUSE_S3_*``): endpoint, credentials and buckets."""

    model_config = SettingsConfigDict(**BASE_SETTINGS_CONFIG, env_prefix="STREAMHOUSE_S3_")

    endpoint: str = "http://localhost:8333"
    access_key: SecretStr
    secret_key: SecretStr
    region: str = "us-east-1"
    lakehouse_bucket: str = "lakehouse"
    exports_bucket: str = "exports"
    quality_bucket: str = "quality"

    @field_validator("endpoint")
    @classmethod
    def _endpoint_is_an_http_url_without_credentials(cls, value: str) -> str:
        return _require_http_url_without_credentials(value)

    @property
    def buckets(self) -> tuple[str, ...]:
        """Every bucket the platform expects to find in the store."""
        return (self.lakehouse_bucket, self.exports_bucket, self.quality_bucket)


#: Checkpoint names other queries own under ``checkpoint_prefix``: Bronze's is the literal
#: ``"bronze"`` in :func:`streamhouse.streaming.bronze.start_bronze`, the aggregations' their
#: ``QUERY_NAME`` (:mod:`streamhouse.streaming.aggregations`).
RESERVED_CHECKPOINT_NAMES = frozenset(
    {"bronze", "cp_metrics_1m", "site_power_15m", "charging_sessions"}
)
#: What ``withWatermark`` takes and the settings accept: ``<count> <unit>``, e.g. ``1 hour``.
_WATERMARK_PATTERN = re.compile(r"^\d+ (second|minute|hour|day)s?$")
#: One path segment under a prefix of the bucket: a checkpoint name or the reference prefix.
#: ``.`` and ``..`` match it too; :func:`_not_only_dots` refuses them.
PATH_SEGMENT_PATTERN = r"^[A-Za-z0-9._-]+$"
#: Where the producer exports the reference tables unless told otherwise (``<prefix>/<table>``).
DEFAULT_REFERENCE_PREFIX = "reference"
#: The bucket of the streaming driver (checkpoints and Delta tables) unless told otherwise.
DEFAULT_STREAMING_BUCKET = "lakehouse"


def _control_token_is_header_safe(token: str, value: SecretStr) -> SecretStr:
    """``value`` if its clients can send it as a bearer token; the error never quotes it."""
    if not header_safe(token):
        raise ValueError("must be printable ASCII, without spaces or line breaks around it")
    return value


def _not_only_dots(value: str) -> str:
    """``.`` and ``..`` match :data:`PATH_SEGMENT_PATTERN` but point at the prefix or above it."""
    if set(value) == {"."}:
        raise ValueError("must not be only dots")
    return value


class StreamingSettings(BaseSettings):
    """The Spark streaming job and its control plane (``STREAMHOUSE_STREAMING_*``).

    ``control_token`` has no default and must not be blank: the driver's control plane
    (:mod:`streamhouse.streaming.control`, on ``control_port``; 0 turns it off) refuses every
    request without it. ``control_read_token`` is optional (empty means none) and must differ from
    it: the control plane takes it for its ``GET`` routes only, so the dashboard reads the health
    of the queries without being able to run the maintenance. ``driver_memory`` only takes effect
    when the session starts the JVM (see :func:`streamhouse.streaming.session.build_spark_session`).
    ``fail_on_data_loss`` is the ``failOnDataLoss`` of the Kafka source: turn it off only for the
    one restart after Kafka retention deleted offsets the job had not read (``docs/streaming.md``).
    Counts and durations must be positive, and an empty ``driver_host`` means none.
    ``trigger_seconds`` also sets Spark's idle progress-event interval (``spark.sql.streaming.
    noDataProgressEventInterval``), so an idle query reports at the pace of its trigger and the
    driver's health window of ``3 x trigger_seconds`` does not flag it. ``jars_baked`` says the
    Kafka, S3A and Delta jars are already in the Spark distribution (the container image sets it);
    otherwise the driver resolves them through Ivy on start.
    """

    model_config = SettingsConfigDict(**BASE_SETTINGS_CONFIG, env_prefix="STREAMHOUSE_STREAMING_")

    master: str = "local[2]"
    bucket: str = DEFAULT_STREAMING_BUCKET
    checkpoint_prefix: str = "_checkpoints"
    trigger_seconds: int = Field(default=5, gt=0)
    jars_baked: bool = False
    max_offsets_per_trigger: int = Field(default=50_000, gt=0)
    # Files each Delta streaming source reads per micro-batch (its ``maxFilesPerTrigger``): Bronze
    # for Silver, ``silver_meter_values`` for ``cp_metrics_1m``. The site query reads whole
    # ``cp_metrics_1m`` commits with its own cap (``AGGREGATION_MAX_FILES_PER_TRIGGER``).
    silver_max_files_per_trigger: int = Field(default=200, gt=0)
    # Last segment of the Silver checkpoint (``<checkpoint_prefix>/<name>``) and of its txnAppId:
    # renaming it resets Silver alone, without touching Bronze's checkpoint.
    silver_checkpoint_name: str = Field(default="silver", pattern=PATH_SEGMENT_PATTERN)
    # How late an event may be: Silver's dedup (``watermark``), the 1-minute buckets
    # (``window_watermark``, which also delays each bucket) and the 15-minute site windows, which
    # read the 1-minute rows in time order (``aggregation_watermark``).
    watermark: str = "1 hour"
    window_watermark: str = "10 minutes"
    aggregation_watermark: str = "1 minute"
    # Where the producer exports the reference tables in the bucket (``<prefix>/<table>``).
    reference_prefix: str = Field(default=DEFAULT_REFERENCE_PREFIX, pattern=PATH_SEGMENT_PATTERN)
    bronze_retention_days: int = Field(default=30, gt=0)
    quarantine_retention_days: int = Field(default=90, gt=0)
    # 0 leaves Silver and the aggregates without time-based deletion (local default); positive must
    # exceed bronze_retention_days so Bronze never outlives the Silver partitions built from it.
    silver_retention_days: int = Field(default=0, ge=0)
    fail_on_data_loss: bool = True
    control_port: int = Field(default=8090, ge=0, le=65535)
    control_token: SecretStr
    # After control_token: its validator compares the two.
    control_read_token: SecretStr | None = None
    driver_memory: str = "1500m"
    shuffle_partitions: int = Field(default=4, gt=0)
    ui: bool = False
    # Cluster mode (a ``spark://`` master): the name the executors use to reach the driver, and the
    # size of the executors. Ignored, except ``driver_host``, with a ``local[*]`` master.
    driver_host: str | None = None
    executor_memory: str = "1500m"
    # No ``spark.executor.pyspark.memory``: PySpark turns it into an address-space cap on each
    # Python worker, which breaks the imports of the decoder (ADR-0006). The worker container's
    # memory limit bounds the Python workers instead.
    executor_cores: int = Field(default=2, gt=0)
    cores_max: int = Field(default=2, gt=0)
    # The container's own filesystem: the file only has to be touched, never read back elsewhere.
    heartbeat_path: Path | None = Path("/tmp/heartbeat")  # noqa: S108
    # The host's backup state, mounted read-only in production: /health then reports the age of
    # the last nightly backup. None (empty) where no backup runs, as in the local stack.
    backup_state_dir: Path | None = None

    @field_validator("silver_checkpoint_name", "reference_prefix")
    @classmethod
    def _segment_is_not_a_relative_path(cls, value: str) -> str:
        return _not_only_dots(value)

    @field_validator("silver_checkpoint_name")
    @classmethod
    def _checkpoint_name_is_not_another_querys(cls, value: str) -> str:
        """Silver must not share a checkpoint with another query under the same prefix."""
        if value in RESERVED_CHECKPOINT_NAMES:
            raise ValueError(
                f"STREAMHOUSE_STREAMING_SILVER_CHECKPOINT_NAME must not be {value!r}: "
                "another query keeps its checkpoint under that name"
            )
        return value

    @field_validator("watermark", "window_watermark", "aggregation_watermark")
    @classmethod
    def _watermark_is_a_count_and_a_unit(cls, value: str, info: ValidationInfo) -> str:
        """Checked here: a value ``withWatermark`` rejects would fail the query on every start."""
        if not _WATERMARK_PATTERN.fullmatch(value):
            variable = f"STREAMHOUSE_STREAMING_{(info.field_name or '').upper()}"
            raise ValueError(
                f"{variable} must be '<count> <second|minute|hour|day>[s]', "
                "e.g. '1 hour' or '30 minutes'"
            )
        return value

    @field_validator("control_token")
    @classmethod
    def _control_token_is_not_blank(cls, value: SecretStr) -> SecretStr:
        """A blank token would let ``Authorization: Bearer`` (with nothing after it) through."""
        token = value.get_secret_value()
        if not token.strip():
            raise ValueError("must not be empty")
        return _control_token_is_header_safe(token, value)

    @field_validator("control_read_token", mode="before")
    @classmethod
    def _empty_control_read_token_is_none(cls, value: object) -> object:
        """Compose passes ``${STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN:-}``: empty when unset."""
        text = value.get_secret_value() if isinstance(value, SecretStr) else value
        return None if isinstance(text, str) and not text.strip() else value

    @field_validator("control_read_token")
    @classmethod
    def _control_read_token_is_header_safe(cls, value: SecretStr | None) -> SecretStr | None:
        """The same rule as ``control_token``'s: the read-only clients refuse what breaks it."""
        if value is None:
            return None
        return _control_token_is_header_safe(value.get_secret_value(), value)

    @field_validator("control_read_token")
    @classmethod
    def _control_read_token_is_another_token(
        cls, value: SecretStr | None, info: ValidationInfo
    ) -> SecretStr | None:
        """The same value would give the read-only clients the right to run the maintenance."""
        full = info.data.get("control_token")
        if value is not None and full is not None and value == full:
            raise ValueError("must differ from STREAMHOUSE_STREAMING_CONTROL_TOKEN")
        return value

    @field_validator("driver_host", "backup_state_dir", mode="before")
    @classmethod
    def _empty_is_none(cls, value: object) -> object:
        """An empty variable means none.

        ``STREAMHOUSE_STREAMING_DRIVER_HOST=`` (as ``.env.example`` shows it) means no host, and
        an empty state directory means no backup to watch, not the working directory.
        """
        return None if isinstance(value, str) and not value.strip() else value

    @field_validator("silver_retention_days")
    @classmethod
    def _silver_retention_exceeds_bronze_or_is_zero(cls, value: int, info: ValidationInfo) -> int:
        bronze = info.data.get("bronze_retention_days")
        if value != 0 and bronze is not None and value <= bronze:
            raise ValueError(
                f"must be 0 or greater than STREAMHOUSE_STREAMING_BRONZE_RETENTION_DAYS ({bronze})"
            )
        return value


class StreamingLocationSettings(BaseSettings):
    """Only where the streaming job and the producer put their data (``STREAMHOUSE_STREAMING_*``).

    The bucket of the Delta tables the driver writes (:attr:`StreamingSettings.bucket`) and the
    prefix of the reference tables the producer exports
    (:attr:`StreamingSettings.reference_prefix`), with the same variables, defaults and rules, for
    readers that are not the streaming job (``streamhouse gold build``) and so have none of its
    required settings, such as the control token.
    """

    model_config = SettingsConfigDict(**BASE_SETTINGS_CONFIG, env_prefix="STREAMHOUSE_STREAMING_")

    bucket: str = DEFAULT_STREAMING_BUCKET
    reference_prefix: str = Field(default=DEFAULT_REFERENCE_PREFIX, pattern=PATH_SEGMENT_PATTERN)

    @field_validator("reference_prefix")
    @classmethod
    def _segment_is_not_a_relative_path(cls, value: str) -> str:
        return _not_only_dots(value)


class DatabaseSettings(BaseSettings):
    """Postgres connection of the application database (``STREAMHOUSE_DB_*``)."""

    model_config = SettingsConfigDict(**BASE_SETTINGS_CONFIG, env_prefix="STREAMHOUSE_DB_")

    host: str = "localhost"
    port: int = 5432
    name: str = "streamhouse"
    user: str = "streamhouse"
    password: SecretStr

    def dsn(self) -> str:
        """Return the ``postgresql://`` URI of the database, with every part percent-encoded.

        ``quote`` leaves ``/`` alone unless told otherwise, so ``safe=""`` is what keeps a password
        containing ``/``, ``@``, ``:`` or ``#`` from changing the meaning of the URI. An IPv6 host
        goes in brackets, or its colons would be read as the start of the port.
        """
        user = quote(self.user, safe="")
        password = quote(self.password.get_secret_value(), safe="")
        name = quote(self.name, safe="")
        host = f"[{self.host}]" if ":" in self.host and not self.host.startswith("[") else self.host
        return f"postgresql://{user}:{password}@{host}:{self.port}/{name}"


#: A memory limit of DuckDB as the settings take one: a positive whole number of KB, MB or GB.
MEMORY_LIMIT_PATTERN = r"^[1-9][0-9]*(KB|MB|GB)$"
#: The most rows the query of a page may ask DuckDB for, the one row more than the page included
#: (:mod:`streamhouse.api.portability.query`), and still be answered with a Top-N, which keeps only
#: those rows while it reads. It is DuckDB's own bound (1.5.6), which no setting moves: above it,
#: unless the limit is within 0.7 % of the rows it expects, DuckDB sorts every row of the holder,
#: and the memory of that sort grows with the holder (with four pages at once, a holder of about
#: 250 000 readings filled the 256MB of the queries' DuckDB). A test reads the plan of the query of
#: the largest page, so a version of DuckDB that lowers the bound is found.
PAGE_QUERY_MAX_ROWS = 5_000


_FORWARDED_ALLOW_IPS_FORMAT = (
    "debe ser una lista separada por comas de direcciones IP o redes CIDR sin comodines, "
    "por ejemplo 127.0.0.1,10.231.18.0/24"
)


def _normalise_forwarded_allow_ips(value: str) -> str:
    """Validate and normalise a comma-separated list of IP addresses or strict CIDR networks.

    Wildcards (``*``) and empty items are rejected, and the error never echoes ``value``.
    """
    parts = [item.strip() for item in value.split(",")]
    if not parts or any(not part or part == "*" for part in parts):
        raise PydanticCustomError("forwarded_allow_ips", _FORWARDED_ALLOW_IPS_FORMAT)
    for part in parts:
        try:
            if "/" in part:
                ipaddress.ip_network(part)
            else:
                ipaddress.ip_address(part)
        except ValueError:
            raise PydanticCustomError("forwarded_allow_ips", _FORWARDED_ALLOW_IPS_FORMAT) from None
    return ",".join(parts)


class ApiSettings(BaseSettings):
    """The data portability API (``STREAMHOUSE_API_*``).

    ``key_pepper`` keys the HMAC subkeys of :mod:`streamhouse.api.security` (API key hashes and
    cursors): it has no default, follows the producer pepper's rule, and changing it invalidates
    every API key issued. The rate limit is a token bucket per key that holds
    ``rate_limit_burst`` requests and earns ``rate_limit_per_minute``. ``export_url_ttl_seconds``
    is the lifetime of a presigned export link, at most the 7 days SigV4 allows.
    ``public_s3_endpoint`` is the address of the store those links point at (the signature
    covers the host): it follows the rule of ``STREAMHOUSE_S3_ENDPOINT``, and empty means none.
    ``metrics_token`` guards ``GET /metrics`` (empty or unset leaves ``/metrics`` answering 404).
    The settings of the holder's queries are checked here, so a bad value stops the service at
    start instead of failing every request: at least one query at a time and one DuckDB thread,
    a DuckDB memory limit of a positive whole number of ``KB``, ``MB`` or ``GB``, pages of at
    least one row and a largest page no smaller than the default one and smaller than
    :data:`PAGE_QUERY_MAX_ROWS` (its query asks for one row more), and a settling time that is
    not negative. ``request_threads`` (4 to 64) are the threads that run the synchronous routes
    and dependencies, each of which may hold a page: anyio's default of 40 is too many for the
    memory of ``api``. An export is kept ``export_retention_days`` (at least 1) once written, and
    a holder may have ``max_open_exports`` (at least 1) pending or running. Unless
    ``export_worker_enabled`` is false, a thread of the process runs the exports, on a DuckDB of
    its own within ``export_duckdb_memory_limit`` (the same form as the queries'), and looks for a
    new one every ``export_poll_seconds`` (more than 0) while there is none.
    """

    model_config = SettingsConfigDict(**BASE_SETTINGS_CONFIG, env_prefix="STREAMHOUSE_API_")

    key_pepper: SecretStr
    bind_host: str = "127.0.0.1"
    port: int = 8000
    rate_limit_per_minute: int = Field(default=120, gt=0)
    rate_limit_burst: int = Field(default=30, gt=0)
    default_page_size: int = Field(default=1000, ge=1)
    max_page_size: int = Field(default=4_000, ge=1)
    settle_seconds: int = Field(default=7200, ge=0)
    max_concurrent_queries: int = Field(default=4, ge=1)
    duckdb_memory_limit: str = Field(default="256MB", pattern=MEMORY_LIMIT_PATTERN)
    duckdb_threads: int = Field(default=2, ge=1)
    request_threads: int = Field(default=16, ge=4, le=64)
    export_url_ttl_seconds: int = Field(default=900, gt=0, le=604_800)
    export_retention_days: int = Field(default=7, ge=1)
    max_open_exports: int = Field(default=3, ge=1)
    max_exports_per_day: int = Field(default=10, ge=1)
    max_grants_per_day: int = Field(default=20, ge=1)
    max_in_flight_per_key: int = Field(default=2, ge=1)
    limit_concurrency: int = Field(default=48, ge=8)
    forwarded_allow_ips: str = "127.0.0.1"
    auth_failures_per_minute: int = Field(default=20, gt=0)
    auth_failures_burst: int = Field(default=10, gt=0)
    export_worker_enabled: bool = True
    export_poll_seconds: float = Field(default=5.0, gt=0)
    export_duckdb_memory_limit: str = Field(default="256MB", pattern=MEMORY_LIMIT_PATTERN)
    export_duckdb_temp_directory: str = ""
    export_duckdb_max_temp_directory_size: str = Field(default="8GB", pattern=MEMORY_LIMIT_PATTERN)
    signing_access_key: SecretStr | None = None
    signing_secret_key: SecretStr | None = Field(default=None, validate_default=True)
    quality_max_concurrent: int = Field(default=4, ge=1)
    quality_max_object_bytes: int = Field(default=10_485_760, ge=1)
    public_s3_endpoint: str | None = None
    metrics_token: SecretStr | None = None

    @field_validator("key_pepper")
    @classmethod
    def _key_pepper_is_long_enough(cls, value: SecretStr) -> SecretStr:
        return _require_a_long_pepper(value)

    @field_validator("max_page_size")
    @classmethod
    def _largest_page_holds_the_default_one(cls, value: int, info: ValidationInfo) -> int:
        """Checked on this field so the error names its variable (a model check would not)."""
        default = info.data.get("default_page_size")
        if default is not None and value < default:
            raise ValueError(f"must be at least STREAMHOUSE_API_DEFAULT_PAGE_SIZE ({default})")
        return value

    @field_validator("max_page_size")
    @classmethod
    def _largest_page_is_read_with_a_top_n(cls, value: int) -> int:
        """The query of a page asks for one row more than the page (:data:`PAGE_QUERY_MAX_ROWS`)."""
        if value + 1 > PAGE_QUERY_MAX_ROWS:
            raise ValueError(
                f"must be at most {PAGE_QUERY_MAX_ROWS - 1}: DuckDB reads a larger page without a "
                "Top-N, sorting every row of the holder, so its memory grows with the holder"
            )
        return value

    @field_validator("max_in_flight_per_key")
    @classmethod
    def _in_flight_per_key_within_concurrent_queries(cls, value: int, info: ValidationInfo) -> int:
        queries = info.data.get("max_concurrent_queries")
        if queries is not None and value > queries:
            raise ValueError(f"must be at most STREAMHOUSE_API_MAX_CONCURRENT_QUERIES ({queries})")
        return value

    @field_validator("forwarded_allow_ips")
    @classmethod
    def _forwarded_allow_ips_are_ips_or_networks(cls, value: str) -> str:
        return _normalise_forwarded_allow_ips(value)

    @field_validator("public_s3_endpoint", mode="before")
    @classmethod
    def _empty_public_s3_endpoint_is_none(cls, value: object) -> object:
        return None if isinstance(value, str) and not value.strip() else value

    @field_validator("public_s3_endpoint")
    @classmethod
    def _public_s3_endpoint_is_an_http_url_without_credentials(
        cls, value: str | None
    ) -> str | None:
        return None if value is None else _require_http_url_without_credentials(value)

    @field_validator("metrics_token", mode="before")
    @classmethod
    def _empty_metrics_token_is_none(cls, value: object) -> object:
        """Compose passes ``${STREAMHOUSE_API_METRICS_TOKEN:-}``: empty when unset."""
        text = value.get_secret_value() if isinstance(value, SecretStr) else value
        return None if isinstance(text, str) and not text.strip() else value

    @field_validator("metrics_token")
    @classmethod
    def _metrics_token_is_header_safe(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        return _control_token_is_header_safe(value.get_secret_value(), value)

    @field_validator("signing_access_key", "signing_secret_key", mode="before")
    @classmethod
    def _empty_signing_credential_is_none(cls, value: object) -> object:
        text = value.get_secret_value() if isinstance(value, SecretStr) else value
        return None if isinstance(text, str) and not text.strip() else value

    @field_validator("signing_access_key", "signing_secret_key")
    @classmethod
    def _signing_credential_is_header_safe(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        return _control_token_is_header_safe(value.get_secret_value(), value)

    @field_validator("signing_secret_key")
    @classmethod
    def _signing_credentials_come_in_a_pair(
        cls, value: SecretStr | None, info: ValidationInfo
    ) -> SecretStr | None:
        if "signing_access_key" not in info.data:
            return value
        access = info.data["signing_access_key"]
        if access is not None and value is None:
            raise ValueError("must be set together with STREAMHOUSE_API_SIGNING_ACCESS_KEY")
        if access is None and value is not None:
            raise ValueError("requires STREAMHOUSE_API_SIGNING_ACCESS_KEY to be set")
        return value


class DashboardSettings(BaseSettings):
    """The Streamlit dashboard (``STREAMHOUSE_DASHBOARD_*``).

    ``api_url`` is where it reaches the portability API (the ``api`` service of compose unless
    told otherwise): an ``http://`` or ``https://`` URL with a host and without a user or a
    password, which would travel to the logs and to the ``curl`` the portability page shows.
    ``gold_uri`` is the root of the Gold marts (``<gold_uri>/<mart>.parquet``) and
    ``quality_uri`` that of the quality checks' artefacts; empty or blank, they are
    ``s3://<lakehouse bucket>/gold`` and ``s3://<quality bucket>`` of :class:`S3Settings`
    (:meth:`resolved_gold_uri` and :meth:`resolved_quality_uri`). Neither may hold ``*``, ``?``
    or ``[``: DuckDB reads a path with one as a pattern, so a root such as ``…/gold*`` would read
    the root beside it too. ``data_docs_url`` is the link
    to the Great Expectations Data Docs; empty or blank (the default), the quality page shows no
    link, as nothing serves them unless told where (they are published in the quality bucket,
    under ``data_docs/``). The server listens on ``bind_host`` and ``port`` (1 to 65535), and its
    DuckDB keeps within ``duckdb_memory_limit``, a positive whole number of ``KB``, ``MB`` or
    ``GB`` checked at start, as the API's. At most ``max_concurrent_queries`` queries (at least 1)
    run on that DuckDB at a time, whatever the number of browser sessions: the others wait their
    turn instead of sharing out the memory limit until one fails. The two go together: a query of
    the sessions table takes about 46 MiB with a month of Gold, so more queries at a time need a
    larger ``duckdb_memory_limit``, and the container's memory limit raised with it. Nothing here
    is secret: the key of the portability demo lives apart, in :class:`DashboardDemoSettings`.
    """

    model_config = SettingsConfigDict(**BASE_SETTINGS_CONFIG, env_prefix="STREAMHOUSE_DASHBOARD_")

    api_url: str = "http://api:8000"
    public_api_url: str = ""
    gold_uri: str = ""
    quality_uri: str = ""
    data_docs_url: str = ""
    bind_host: str = "127.0.0.1"
    port: int = Field(default=8501, ge=1, le=65535)
    duckdb_memory_limit: str = Field(default="256MB", pattern=MEMORY_LIMIT_PATTERN)
    duckdb_temp_directory: str = ""
    duckdb_max_temp_directory_size: str = Field(default="2GB", pattern=MEMORY_LIMIT_PATTERN)
    max_concurrent_queries: int = Field(default=4, ge=1)

    @field_validator("gold_uri", "quality_uri")
    @classmethod
    def _root_is_not_a_pattern(cls, value: str) -> str:
        """No ``*``, ``?`` nor ``[``, which DuckDB's ``read_parquet`` and ``glob`` take for a
        pattern: the root itself and its siblings (``gold-old``, ``q1``...) would be read."""
        if any(char in value for char in "*?["):
            raise PydanticCustomError(
                "root_pattern",
                "no debe llevar *, ? ni [: DuckDB la leería como un patrón y leería también "
                "otras raíces",
            )
        return value

    @field_validator("api_url")
    @classmethod
    def _api_url_is_an_http_url_without_credentials(cls, value: str) -> str:
        """The rule of the store's endpoints, saying where the API's credential goes instead."""
        try:
            return _require_http_url_without_credentials(value)
        except PydanticCustomError as error:
            if error.type == "endpoint_credentials":
                raise PydanticCustomError(
                    "endpoint_credentials",
                    "no debe incluir usuario ni contraseña: la clave de la API va en "
                    "STREAMHOUSE_DASHBOARD_DEMO_API_KEY",
                ) from None
            # The shared text's example is the store's port; the API's is another.
            raise PydanticCustomError("endpoint_url", _API_URL_FORMAT) from None

    @field_validator("public_api_url")
    @classmethod
    def _public_api_url_is_empty_or_an_http_url_without_credentials(cls, value: str) -> str:
        clean = value.strip()
        if not clean:
            return ""
        return cls._api_url_is_an_http_url_without_credentials(clean)

    @field_validator("data_docs_url")
    @classmethod
    def _data_docs_url_is_empty_a_path_or_an_http_url_without_credentials(cls, value: str) -> str:
        """Empty (no link), a path of this host (``/...``) or an http(s) URL with a host.

        Whoever opens the quality page sees the link, so it must not carry a user or a password. A
        path that starts with ``//`` or ``/\\`` is a host for a browser, not a path.
        """
        link = value.strip()
        if not link:
            return value
        # A browser drops tabs and line breaks from a URL (``/<tab>/host`` becomes ``//host``).
        if any(char <= " " or char == "\x7f" for char in link):
            raise PydanticCustomError("data_docs_url", _DATA_DOCS_URL_FORMAT)
        if link.startswith("/"):
            if link.startswith(("//", "/\\")):
                raise PydanticCustomError("data_docs_url", _DATA_DOCS_URL_FORMAT)
            return link
        try:
            _require_http_url_without_credentials(link)
        except PydanticCustomError as error:
            if error.type == "endpoint_credentials":
                raise PydanticCustomError(
                    "endpoint_credentials", "no debe incluir usuario ni contraseña"
                ) from None
            raise PydanticCustomError("data_docs_url", _DATA_DOCS_URL_FORMAT) from None
        return link

    def resolved_gold_uri(self, s3: S3Settings) -> str:
        """``gold_uri``; if blank, ``s3://<lakehouse bucket>/gold``, where ``gold build`` writes."""
        return self.gold_uri.strip() or f"s3://{s3.lakehouse_bucket}/gold"

    def resolved_quality_uri(self, s3: S3Settings) -> str:
        """``quality_uri``; if blank, ``s3://<quality bucket>``, where the quality checks write."""
        return self.quality_uri.strip() or f"s3://{s3.quality_bucket}"


class DashboardDemoSettings(BaseSettings):
    """The API key of the dashboard's portability demo (``STREAMHOUSE_DASHBOARD_DEMO_API_KEY``).

    Apart from :class:`DashboardSettings`, so the dashboard starts without it. It has no default,
    and an empty or blank value counts as missing (compose passes
    ``${STREAMHOUSE_DASHBOARD_DEMO_API_KEY:-}``, empty when unset): :func:`describe_settings_error`
    names the variable as missing in every case.
    """

    model_config = SettingsConfigDict(**BASE_SETTINGS_CONFIG, env_prefix="STREAMHOUSE_DASHBOARD_")

    demo_api_key: SecretStr

    @field_validator("demo_api_key", mode="before")
    @classmethod
    def _empty_key_is_missing(cls, value: object) -> object:
        text = value.get_secret_value() if isinstance(value, SecretStr) else value
        if isinstance(text, str) and not text.strip():
            raise PydanticCustomError("missing", "Field required")
        return value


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


def load_settings[T: BaseSettings](model: type[T], errors: list[str]) -> T | None:
    """Build ``model`` from the environment; on failure add one line per variable to ``errors``."""
    try:
        return model()
    except ValidationError as error:
        errors.extend(describe_settings_error(error, model))
        return None


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the process-wide settings, built once from the environment."""
    return Settings()
