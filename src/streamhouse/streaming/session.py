"""The configured Spark session: Delta, S3A against the object store, and the streaming defaults."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path
from urllib.parse import urlsplit

from pyspark.sql import SparkSession

from streamhouse.config import S3Settings, StreamingSettings

#: Table features that DuckDB and other Delta readers cannot handle. Delta's own defaults already
#: leave them off; the session says so explicitly so a Delta upgrade cannot switch one on silently.
DELTA_COMPATIBILITY_DEFAULTS: Mapping[str, str] = {
    "spark.databricks.delta.properties.defaults.enableDeletionVectors": "false",
    "spark.databricks.delta.properties.defaults.columnMapping.mode": "none",
    "spark.databricks.delta.properties.defaults.checkpointPolicy": "classic",
    "spark.databricks.delta.properties.defaults.enableInCommitTimestamps": "false",
}

ROCKSDB_PROVIDER = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"


def spark_conf(
    settings: StreamingSettings,
    s3: S3Settings,
    *,
    packages: Sequence[str] = (),
    ui: bool = False,
    warehouse: Path | None = None,
) -> dict[str, str]:
    """Return the Spark properties the builder receives.

    The S3 credentials are not among them: builder properties become ``--conf`` arguments of the
    JVM launcher, readable in the process list. :func:`build_spark_session` sets them at runtime.
    """
    tls = urlsplit(s3.endpoint).scheme == "https"
    conf = {
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.hadoop.fs.s3a.endpoint": s3.endpoint,
        "spark.hadoop.fs.s3a.endpoint.region": s3.region,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(tls).lower(),
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
        "spark.sql.shuffle.partitions": str(settings.shuffle_partitions),
        # Delta rebuilds a table's snapshot (the log replay) with a shuffle of 50 partitions by
        # default, on every commit and every read: for the small logs of a micro-batch that is
        # mostly task overhead on a two-core worker. The session's shuffle size is enough.
        "spark.databricks.delta.snapshotPartitions": str(settings.shuffle_partitions),
        "spark.driver.memory": settings.driver_memory,
        **DELTA_COMPATIBILITY_DEFAULTS,
        "spark.scheduler.mode": "FAIR",
        # Spark reports an idle query only every 10 s by default; the driver's health window is a
        # few triggers, so idle events must keep pace with the trigger.
        "spark.sql.streaming.noDataProgressEventInterval": str(settings.trigger_seconds * 1000),
        "spark.sql.streaming.stateStore.providerClass": ROCKSDB_PROVIDER,
        "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled": "true",
    }
    if settings.driver_host is not None:
        # In a container the executors cannot reach the driver through the hostname the JVM picks
        # for itself; they use this one, and the driver listens on every interface.
        conf["spark.driver.host"] = settings.driver_host
        conf["spark.driver.bindAddress"] = "0.0.0.0"  # noqa: S104
    if not settings.master.startswith("local"):
        conf["spark.executor.memory"] = settings.executor_memory
        # No spark.executor.pyspark.memory: it becomes RLIMIT_AS on every Python worker, too small
        # for the decoder's imports (see ADR-0006, Consecuencias).
        conf["spark.executor.cores"] = str(settings.executor_cores)
        conf["spark.cores.max"] = str(settings.cores_max)
        conf["spark.executor.logs.rolling.strategy"] = "size"
        conf["spark.executor.logs.rolling.maxSize"] = "20971520"
        conf["spark.executor.logs.rolling.maxRetainedFiles"] = "5"
    if not ui:
        conf["spark.ui.enabled"] = "false"
        conf["spark.ui.showConsoleProgress"] = "false"
    if packages:
        conf["spark.jars.packages"] = ",".join(packages)
        conf["spark.jars.ivy"] = str(Path.home() / ".ivy2")
    if warehouse is not None:
        conf["spark.sql.warehouse.dir"] = str(warehouse)
    return conf


def build_spark_session(
    settings: StreamingSettings,
    s3: S3Settings,
    app_name: str,
    *,
    packages: Sequence[str] = (),
    ui: bool = False,
    warehouse: Path | None = None,
) -> SparkSession:
    """Create (or reuse) the session; it starts no streaming query.

    ``packages`` are Maven coordinates resolved through Ivy into ``~/.ivy2`` (the first run
    downloads them); the container image bakes the jars in and passes none. ``ui`` turns the web UI
    and the console progress bar back on; they are off by default because the job runs headless.
    The S3 keys are set after the session exists, so they never appear in the launcher's command
    line. ``spark.driver.memory`` only counts when this call starts the JVM: once a session
    exists in the process, ``getOrCreate`` returns it and the memory it started with stays.
    """
    builder = SparkSession.builder.master(settings.master).appName(app_name)
    for key, value in spark_conf(
        settings, s3, packages=packages, ui=ui, warehouse=warehouse
    ).items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    # Runtime configuration, not builder configuration: it never reaches the launcher's command
    # line. The SQL conf feeds DataSource reads and writes, Delta and streaming checkpoints; the
    # Hadoop configuration covers the paths that use the file system directly.
    for name, secret in (("access.key", s3.access_key), ("secret.key", s3.secret_key)):
        value = secret.get_secret_value()
        session.conf.set(f"fs.s3a.{name}", value)
        session.sparkContext._jsc.hadoopConfiguration().set(f"fs.s3a.{name}", value)
    return session
