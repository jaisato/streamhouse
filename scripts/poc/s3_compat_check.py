"""S3 compatibility proof of concept for the object store behind ``STREAMHOUSE_S3_ENDPOINT``.

The design lists "SeaweedFS fails with S3A, Delta or DuckDB" as a risk and asks for a proof of
concept before building on it (spec, section 13). This script exercises, against the store that
``.env`` points to, the three things the platform will depend on:

1. ``delta-spark``: Spark in local mode creates a partitioned Delta table through S3A and appends
   to it 12 times, which makes Delta write a checkpoint at version 10.
2. ``duckdb``: DuckDB reads that table with ``delta_scan`` and gets the same figures.
3. ``url-firmada``: a ``GetObject`` URL presigned by boto3 downloads, with plain ``urllib``, the
   object that was uploaded.

Everything is written under ``_poc/<run id>/`` and deleted before exiting. The exit code is 1 when
a check fails or when anything is left behind. No line carries a credential: every message goes
through :func:`scrub`, and the keys reach Spark through its runtime configuration, not through the
command line of the JVM (where ``ps`` would show them).

Run it with ``make s3-compat`` (it needs ``make up`` and a Java 17 or 21). PySpark, delta-spark
and DuckDB are ephemeral ``uv run --with`` packages, not project dependencies yet.
"""

from __future__ import annotations

import importlib.metadata
import os
import re
import shutil
import sys
import time
import urllib.request
import uuid
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from pydantic import ValidationError

from streamhouse.config import REDACTED, S3Settings, describe_settings_error
from streamhouse.storage.s3 import make_s3_client

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from types_boto3_s3 import S3Client

ROOT = Path(__file__).resolve().parents[2]

# Versions fixed by the design (section 8). `make s3-compat` pins the same ones with --with.
DELTA_VERSION = "4.4.1"
DELTA_PACKAGE = f"io.delta:delta-spark_4.1_2.13:{DELTA_VERSION}"
HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.4.2"  # brings the AWS SDK v2 bundle

# What keeps the table readable by DuckDB (spec, section 3, decision 4).
TABLE_PROPERTIES = {
    "delta.enableDeletionVectors": "false",
    "delta.columnMapping.mode": "none",
    "delta.checkpointPolicy": "classic",
}

COMMITS = 12  # appends after CREATE TABLE (version 0); Delta checkpoints every 10th commit
CHECKPOINT_VERSION = 10
ROWS_PER_COMMIT = 250
DAYS = 3  # the batches rotate through this many event dates (the partition column)
FIRST_DAY = date(2026, 11, 2)
FIRST_DAY_EPOCH = int(datetime(2026, 11, 2, tzinfo=UTC).timestamp())

POC_ROOT = "_poc/"
RUN_PREFIX = re.compile(r"_poc/[0-9a-f]{12}/")
DELETE_BATCH = 1000  # the limit of one DeleteObjects request
MAX_DETAIL = 400  # characters of an error message kept in the report
DOWNLOAD_TIMEOUT_S = 30
PRESIGNED_TTL_S = 60


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Outcome of one check. ``detail`` is safe to print: it has been through :func:`scrub`."""

    name: str
    ok: bool
    detail: str
    duration_ms: float


@dataclass(frozen=True, slots=True)
class TableStats:
    """The figures both engines must agree on."""

    rows: int
    energy_wh: int
    days: int


ENERGY_STEP = 7  # coprime with ENERGY_RANGE, so consecutive ids walk the whole range
ENERGY_RANGE = 1000


def _energy_wh(event_id: int) -> int:
    return event_id * ENERGY_STEP % ENERGY_RANGE


EXPECTED = TableStats(
    rows=COMMITS * ROWS_PER_COMMIT,
    energy_wh=sum(_energy_wh(event_id) for event_id in range(COMMITS * ROWS_PER_COMMIT)),
    days=DAYS,
)


@dataclass(frozen=True, slots=True)
class Run:
    """What the checks share: the store, the client and the prefix this run owns."""

    settings: S3Settings
    client: S3Client
    run_id: str

    @property
    def prefix(self) -> str:
        """Key prefix (in every bucket) of everything this run writes."""
        return f"{POC_ROOT}{self.run_id}/"

    @property
    def secrets(self) -> tuple[str, ...]:
        return (
            self.settings.access_key.get_secret_value(),
            self.settings.secret_key.get_secret_value(),
        )

    def table_uri(self, scheme: str) -> str:
        """Location of the Delta table: ``s3a`` for Spark, ``s3`` for DuckDB."""
        return f"{scheme}://{self.settings.lakehouse_bucket}/{self.prefix}events"


def scrub(text: str, secrets: Iterable[str]) -> str:
    """Replace every occurrence of every secret in ``text`` by ``***``."""
    for secret in secrets:
        if secret:
            text = text.replace(secret, REDACTED)
    return text


def describe(error: BaseException, secrets: Iterable[str]) -> str:
    """Return ``Type: message`` on one line, cut at ``MAX_DETAIL`` characters and without secrets.

    The secrets come out of the whole message before it is cut: cut first and a key that straddles
    the cut would leave its head behind, which :func:`scrub` could no longer recognise.

    A Py4J error carries the whole Java stack trace; its Java exception is what names the cause.
    """
    java_exception = getattr(error, "java_exception", None)
    message = scrub(str(java_exception if java_exception is not None else error), secrets)
    message = " ".join(message.split())
    if len(message) > MAX_DETAIL:
        message = f"{message[:MAX_DETAIL]}…"
    return f"{type(error).__name__}: {message}" if message else type(error).__name__


def _elapsed_ms(start: float) -> float:
    return (time.perf_counter() - start) * 1000


def _list_keys(client: S3Client, bucket: str, prefix: str) -> list[str]:
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    return [item["Key"] for page in pages for item in page.get("Contents", [])]


def _child_dirs(client: S3Client, bucket: str, prefix: str) -> list[str]:
    """The "directories" (common prefixes) directly below ``prefix``, which ends in a slash."""
    pages = client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=prefix, Delimiter="/"
    )
    return [common["Prefix"] for page in pages for common in page.get("CommonPrefixes", [])]


def _list_dirs(client: S3Client, bucket: str, prefix: str) -> list[str]:
    """Every "directory" below ``prefix``, however deep, shallowest first."""
    found: list[str] = []
    pending = [prefix]
    while pending:
        children = _child_dirs(client, bucket, pending.pop(0))
        found += children
        pending += children
    return found


def delete_prefix(client: S3Client, bucket: str, prefix: str) -> int:
    """Delete everything under ``prefix`` and return how many objects there were.

    Only ``_poc/<run id>/`` is accepted: the bucket is the lakehouse, and an empty or short
    prefix here would empty it. Fails when the store refuses a delete or still lists something
    afterwards, because the proof of concept must leave the store as it found it.
    """
    if not RUN_PREFIX.fullmatch(prefix):
        raise ValueError(f"prefijo no permitido: {prefix!r}")
    keys = _list_keys(client, bucket, prefix)
    for start in range(0, len(keys), DELETE_BATCH):
        objects = [{"Key": key} for key in keys[start : start + DELETE_BATCH]]
        response = client.delete_objects(Bucket=bucket, Delete={"Objects": objects, "Quiet": True})
        if errors := response.get("Errors"):
            first = errors[0]
            raise RuntimeError(
                f"{len(errors)} objeto(s) sin borrar en {bucket}, "
                f"p. ej. {first.get('Key')}: {first.get('Code')}"
            )
    # SeaweedFS keeps the empty "directories" of deleted keys and lists them as prefixes until it
    # drops them on its own, about two minutes later. Deleting the key with the trailing slash
    # removes one at once (on a store without directories it does nothing, and a non-empty one is
    # left alone), so: the ones below the run's, deepest first, then the run's own, which no
    # listing by its name finds once it is empty, and `_poc/` last if no other run uses it.
    for directory in reversed(_list_dirs(client, bucket, prefix)):
        client.delete_object(Bucket=bucket, Key=directory)
    client.delete_object(Bucket=bucket, Key=prefix)
    client.delete_object(Bucket=bucket, Key=POC_ROOT)
    if objects_left := _list_keys(client, bucket, prefix):
        raise RuntimeError(f"quedan {len(objects_left)} objeto(s) en {bucket}/{prefix}")
    dirs_left = _list_dirs(client, bucket, prefix)
    if prefix in _child_dirs(client, bucket, POC_ROOT):
        dirs_left.append(prefix)
    if dirs_left:
        raise RuntimeError(f"quedan {len(dirs_left)} prefijo(s) vacío(s) en {bucket}/{prefix}")
    return len(keys)


def clean_up(run: Run) -> CheckResult:
    """Delete what the run wrote in the lakehouse and exports buckets."""
    start = time.perf_counter()
    lakehouse, exports = run.settings.lakehouse_bucket, run.settings.exports_bucket
    removed: dict[str, int] = {}
    problems: list[str] = []
    for bucket in (lakehouse, exports):
        try:
            removed[bucket] = delete_prefix(run.client, bucket, run.prefix)
        except Exception as error:
            problems.append(f"{bucket}: {describe(error, run.secrets)}")
    if problems:
        detail = "; ".join(problems)
    else:
        detail = (
            f"borrados {removed[lakehouse]} objeto(s) en {lakehouse} y {removed[exports]} en "
            f"{exports} (prefijo {run.prefix}); no queda nada"
        )
    return CheckResult("limpieza", not problems, scrub(detail, run.secrets), _elapsed_ms(start))


def preflight(client: S3Client, settings: S3Settings) -> None:
    """Fail in seconds if the store cannot be used, not after the minutes S3A spends retrying."""
    for bucket in (settings.lakehouse_bucket, settings.exports_bucket):
        client.head_bucket(Bucket=bucket)


def _require_java() -> None:
    if not os.environ.get("JAVA_HOME") and shutil.which("java") is None:
        raise RuntimeError("no hay Java: instala un JDK 17 o 21, o define JAVA_HOME")


def _spark_session(settings: S3Settings) -> SparkSession:
    """A local-mode session with Delta and S3A pointed at the store.

    The keys are not set here: ``SparkConf`` entries become ``--conf`` arguments of the JVM
    process, readable in ``ps``. They go in later through the runtime configuration.
    """
    from pyspark.sql import SparkSession

    # Loopback: a hostname that resolves to 127.0.1.1 (the Debian default) makes Spark warn and
    # pick another address for nothing.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    tls = urlsplit(settings.endpoint).scheme == "https"
    return (
        SparkSession.builder.master("local[2]")
        .appName("streamhouse-s3-compat")
        .config("spark.jars.packages", f"{DELTA_PACKAGE},{HADOOP_AWS_PACKAGE}")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.hadoop.fs.s3a.endpoint", settings.endpoint)
        .config("spark.hadoop.fs.s3a.endpoint.region", settings.region)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(tls).lower())
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        # A single machine: no web UI or progress bar, and few partitions (the defaults are sized
        # for a cluster).
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .getOrCreate()
    )


def _batch(spark: SparkSession, index: int) -> DataFrame:
    """The rows of commit ``index``: consecutive ids, all on one of the ``DAYS`` event dates."""
    from pyspark.sql import functions as F

    first = index * ROWS_PER_COMMIT
    event_id = F.col("id")
    return spark.range(first, first + ROWS_PER_COMMIT).select(
        event_id.alias("event_id"),
        F.format_string("CP-ES-MAD-%04d", (event_id % 20).cast("int")).alias("charge_point_id"),
        F.timestamp_seconds(F.lit(FIRST_DAY_EPOCH) + event_id).alias("event_time"),
        (event_id * ENERGY_STEP % ENERGY_RANGE).alias("energy_wh"),
        F.date_add(F.lit(FIRST_DAY), index % DAYS).alias("event_date"),
    )


def _create_table(spark: SparkSession, uri: str) -> None:
    from delta.tables import DeltaTable

    builder = (
        DeltaTable.create(spark)
        .location(uri)
        .addColumn("event_id", "BIGINT")
        .addColumn("charge_point_id", "STRING")
        .addColumn("event_time", "TIMESTAMP")
        .addColumn("energy_wh", "BIGINT")
        .addColumn("event_date", "DATE")
        .partitionedBy("event_date")
    )
    for name, value in TABLE_PROPERTIES.items():
        builder = builder.property(name, value)
    builder.execute()


def _check_delta_log(run: Run) -> int:
    """Check the log the store holds and return its number of versions.

    Every commit must be there (version 0 is the CREATE TABLE), and so must the checkpoint a
    reader starts from and the ``_last_checkpoint`` file that points to it.
    """
    log = f"{run.prefix}events/_delta_log/"
    names = {
        key.removeprefix(log) for key in _list_keys(run.client, run.settings.lakehouse_bucket, log)
    }
    for name in (f"{CHECKPOINT_VERSION:020d}.checkpoint.parquet", "_last_checkpoint"):
        if name not in names:
            raise RuntimeError(f"falta {name} en el log de Delta")
    versions = [name for name in names if re.fullmatch(r"\d{20}\.json", name)]
    if len(versions) != COMMITS + 1:
        raise RuntimeError(f"el log tiene {len(versions)} versiones, se esperaban {COMMITS + 1}")
    return len(versions)


def check_delta_write(run: Run) -> str:
    """Create the table, append ``COMMITS`` batches through S3A and read them back with Spark."""
    from pyspark.sql import functions as F

    _require_java()
    installed = importlib.metadata.version("delta-spark")
    if installed != DELTA_VERSION:
        raise RuntimeError(f"delta-spark {installed} no coincide con el jar {DELTA_PACKAGE}")
    settings = run.settings
    uri = run.table_uri("s3a")
    spark = _spark_session(settings)
    try:
        spark.conf.set("fs.s3a.access.key", settings.access_key.get_secret_value())
        spark.conf.set("fs.s3a.secret.key", settings.secret_key.get_secret_value())
        _create_table(spark, uri)
        for index in range(COMMITS):
            _batch(spark, index).write.format("delta").mode("append").save(uri)
        row = (
            spark.read.format("delta")
            .load(uri)
            .agg(
                F.count("*"),
                F.sum("energy_wh"),
                F.countDistinct("event_date"),
            )
            .first()
        )
        detail = spark.sql(f"DESCRIBE DETAIL delta.`{uri}`").first()
        spark_version = spark.version
    finally:
        spark.stop()
    if row is None or detail is None:
        raise RuntimeError("Spark no devolvió filas al releer la tabla")
    stats = TableStats(rows=row[0], energy_wh=row[1], days=row[2])
    if stats != EXPECTED:
        raise RuntimeError(f"Spark lee {stats}, se esperaba {EXPECTED}")
    missing = {
        name: value
        for name, value in TABLE_PROPERTIES.items()
        if detail.properties.get(name) != value
    }
    if missing:
        raise RuntimeError(f"propiedades de la tabla sin fijar: {missing}")
    versions = _check_delta_log(run)
    return (
        f"Spark {spark_version} + Delta {installed} por S3A: {versions} versiones, "
        f"{stats.rows} filas en {detail.numFiles} ficheros, checkpoint en la versión "
        f"{CHECKPOINT_VERSION}; protocolo lector {detail.minReaderVersion} / "
        f"escritor {detail.minWriterVersion}"
    )


def _quote(value: str) -> str:
    """``value`` as a SQL string literal."""
    return "'" + value.replace("'", "''") + "'"


def _duckdb_s3_secret(settings: S3Settings) -> str:
    """``CREATE SECRET`` for the store: ENDPOINT without scheme, path style, TLS as the URL says."""
    endpoint = urlsplit(settings.endpoint)
    return (
        "CREATE OR REPLACE TEMPORARY SECRET streamhouse_poc ("
        "TYPE S3, "
        f"KEY_ID {_quote(settings.access_key.get_secret_value())}, "
        f"SECRET {_quote(settings.secret_key.get_secret_value())}, "
        f"REGION {_quote(settings.region)}, "
        f"ENDPOINT {_quote(endpoint.netloc)}, "
        "URL_STYLE 'path', "
        f"USE_SSL {str(endpoint.scheme == 'https').lower()})"
    )


def check_duckdb_read(run: Run) -> str:
    """Read the table back with DuckDB's ``delta`` extension and compare it with the figures."""
    import duckdb

    connection = duckdb.connect()
    try:
        for extension in ("delta", "httpfs"):
            connection.execute(f"INSTALL {extension}")
            connection.execute(f"LOAD {extension}")
        connection.execute(_duckdb_s3_secret(run.settings))
        row = connection.execute(
            "SELECT count(*), sum(energy_wh), count(DISTINCT event_date) FROM delta_scan(?)",
            [run.table_uri("s3")],
        ).fetchone()
        version = duckdb.__version__
    finally:
        connection.close()
    if row is None:
        raise RuntimeError("DuckDB no devolvió filas")
    stats = TableStats(rows=row[0], energy_wh=row[1], days=row[2])
    if stats != EXPECTED:
        raise RuntimeError(f"DuckDB lee {stats}, se esperaba {EXPECTED}")
    return (
        f"DuckDB {version} (delta_scan sobre el checkpoint y el log): {stats.rows} filas, "
        f"suma de energy_wh {stats.energy_wh} y {stats.days} días, como Spark"
    )


def _download(url: str) -> bytes:
    """Fetch ``url`` with plain urllib, refusing anything that is not http or https."""
    if urlsplit(url).scheme not in ("http", "https"):
        raise ValueError("la URL firmada no es http ni https")
    with urllib.request.urlopen(url, timeout=DOWNLOAD_TIMEOUT_S) as response:  # noqa: S310
        return response.read()


def check_presigned_url(run: Run) -> str:
    """Upload an object, presign a GET for it with boto3 and download it with plain urllib.

    The URL (it holds the access key id and the signature) is never printed.
    """
    bucket = run.settings.exports_bucket
    key = f"{run.prefix}presigned.txt"
    payload = f"streamhouse s3-compat {run.run_id} {uuid.uuid4().hex}".encode()
    run.client.put_object(Bucket=bucket, Key=key, Body=payload)
    url = run.client.generate_presigned_url(
        "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=PRESIGNED_TTL_S
    )
    body = _download(url)
    if body != payload:
        raise ValueError(f"el contenido descargado ({len(body)} bytes) no coincide con el subido")
    return (
        f"GetObject firmado con boto3 sobre el bucket {bucket} ({PRESIGNED_TTL_S} s de validez): "
        f"{len(body)} bytes idénticos"
    )


def _timed(position: int, name: str, run: Run, check: Callable[[Run], str]) -> CheckResult:
    """Run one check, announce it on stderr and turn what it raises into a failed result."""
    print(f"[{position}/3] {name}...", file=sys.stderr, flush=True)
    start = time.perf_counter()
    try:
        detail = check(run)
    except Exception as error:
        return CheckResult(name, False, describe(error, run.secrets), _elapsed_ms(start))
    return CheckResult(name, True, scrub(detail, run.secrets), _elapsed_ms(start))


def run_checks(run: Run) -> list[CheckResult]:
    """Run the three checks in order; DuckDB has nothing to read if Spark did not write."""
    delta = _timed(1, "delta-spark", run, check_delta_write)
    if delta.ok:
        duckdb_result = _timed(2, "duckdb", run, check_duckdb_read)
    else:
        duckdb_result = CheckResult("duckdb", False, "omitida: la tabla Delta no se escribió", 0.0)
    presigned = _timed(3, "url-firmada", run, check_presigned_url)
    return [delta, duckdb_result, presigned]


def format_result(result: CheckResult) -> str:
    """One line of the report: status, name, duration and detail."""
    status = "OK" if result.ok else "FALLO"
    return f"{status:<5}  {result.name:<12}  {result.duration_ms:>7.0f} ms  {result.detail}"


def main() -> int:
    """Run the checks against the store in ``.env``; return the exit code (0 only if all passed)."""
    try:
        settings = S3Settings(_env_file=ROOT / ".env")
    except ValidationError as error:
        for line in describe_settings_error(error, S3Settings):
            print(line, file=sys.stderr)
        return 1
    secrets = (settings.access_key.get_secret_value(), settings.secret_key.get_secret_value())
    try:
        client = make_s3_client(settings)
    except Exception as error:
        message = describe(error, secrets)
        print(f"No se puede crear el cliente S3 de {settings.endpoint}: {message}", file=sys.stderr)
        return 1

    try:
        preflight(client, settings)
    except Exception as error:
        print(
            f"No se puede usar el almacén S3 de {settings.endpoint}: "
            f"{describe(error, secrets)}. ¿Ha terminado `make up`? Prueba `make smoke`.",
            file=sys.stderr,
        )
        return 1

    run = Run(settings=settings, client=client, run_id=uuid.uuid4().hex[:12])
    print(f"Compatibilidad S3 de {settings.endpoint} (ejecución {run.run_id})", flush=True)
    try:
        checks = run_checks(run)
    finally:
        cleanup = clean_up(run)

    for result in (*checks, cleanup):
        print(format_result(result))
    passed = sum(result.ok for result in checks)
    print(f"{passed}/{len(checks)} OK")
    return 0 if passed == len(checks) and cleanup.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
