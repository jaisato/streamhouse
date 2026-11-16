"""Parquet manifest of what the simulator emitted, for the reconciler.

Every record the sink handled becomes a :class:`ManifestEntry`; :class:`ManifestWriter` buffers
them and writes ``<base>/<run_id>/part-NNNNN.parquet`` files, so a later reconciler can prove zero
loss and zero duplicates against the lakehouse. The schema is fixed (see :data:`_SCHEMA`).
"""

import re
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime
from urllib.parse import urlsplit
from uuid import UUID

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from streamhouse.config import S3Settings
from streamhouse.logging import get_logger
from streamhouse.producer.faults import FaultKind

S3_MAX_ATTEMPTS = 10

_FIELDS: dict[str, pa.DataType] = {
    "run_id": pa.string(),
    "event_id": pa.string(),
    "event_type": pa.string(),
    "topic": pa.string(),
    "fault": pa.string(),
    "delivered": pa.bool_(),
    "emitted_at": pa.timestamp("us", tz="UTC"),
}
_SCHEMA = pa.schema(_FIELDS)
_PART = re.compile(r"part-.*\.parquet")
_DEFAULT_PORTS = {"http": 80, "https": 443}
_log = get_logger(__name__)


class ManifestExistsError(ValueError):
    """The run directory of the manifest already holds parts of an earlier run."""


@dataclass(frozen=True, slots=True)
class ManifestEntry:
    """One emitted record: what it was, where it went and whether the broker confirmed it.

    ``event_id`` and ``event_type`` are those of the source event; ``emitted_at`` is aware UTC.
    """

    run_id: str
    event_id: UUID | None
    event_type: str | None
    topic: str
    fault: FaultKind
    delivered: bool
    emitted_at: datetime


class ManifestWriter:
    """Buffers entries and writes them as Parquet parts of one run.

    A part is written every ``flush_every`` entries and at :meth:`close`. When ``filesystem`` is
    None the filesystem is resolved from ``base_uri`` (a local path or any URI pyarrow knows);
    when given, ``base_uri`` is the path inside it (``bucket/prefix`` for S3, without scheme).

    A run id is used once: before the first part is written (or on :meth:`ensure_unused`) the run
    directory is listed and, if a ``part-*.parquet`` is already there, :class:`ManifestExistsError`
    is raised. Nothing is ever deleted or renumbered.
    """

    def __init__(
        self,
        run_id: str,
        base_uri: str,
        filesystem: pafs.FileSystem | None = None,
        flush_every: int = 10_000,
        retry_delays_s: Sequence[float] = (5.0, 15.0, 30.0),
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if flush_every < 1:
            raise ValueError(f"flush_every must be at least 1, got {flush_every}")
        if filesystem is None:
            filesystem, base_uri = pafs.FileSystem.from_uri(base_uri)
        self._run_id = run_id
        self._filesystem = filesystem
        self._directory = f"{base_uri.rstrip('/')}/{run_id}"
        self._flush_every = flush_every
        self._retry_delays_s = tuple(float(d) for d in retry_delays_s)
        self._sleep = sleep
        self._buffer: list[ManifestEntry] = []
        self._paths: list[str] = []
        self._checked = False

    def ensure_unused(self) -> None:
        """Raise :class:`ManifestExistsError` if the run directory already holds a part.

        Idempotent and free after the first call; :meth:`_write_part` calls it too, so callers
        use it only to fail early, before producing anything.
        """
        if self._checked:
            return
        selector = pafs.FileSelector(self._directory, allow_not_found=True)
        for info in self._filesystem.get_file_info(selector):
            if info.type == pafs.FileType.File and _PART.fullmatch(info.base_name):
                raise ManifestExistsError(
                    f"el manifiesto de la ejecución {self._run_id} ya existe en "
                    f"{self._directory}; usa otro --run-id"
                )
        self._checked = True

    def record(self, entry: ManifestEntry) -> None:
        """Buffer ``entry``; write a part when ``flush_every`` entries have accumulated."""
        self._buffer.append(entry)
        if len(self._buffer) >= self._flush_every:
            self._write_part()

    def close(self) -> list[str]:
        """Write what is left and return the paths of every part written (none if no entries)."""
        if self._buffer:
            self._write_part()
        return list(self._paths)

    def _write_part(self) -> None:
        attempt = 0
        while True:
            try:
                self._write_part_once()
                return
            except OSError as error:
                if attempt >= len(self._retry_delays_s):
                    raise
                delay_s = self._retry_delays_s[attempt]
                attempt += 1
                _log.warning(
                    "manifest_part_retry",
                    run_id=self._run_id,
                    attempt=attempt,
                    wait_s=delay_s,
                    error_type=type(error).__name__,
                )
                self._sleep(delay_s)

    def _write_part_once(self) -> None:
        self.ensure_unused()
        columns = {
            "run_id": [e.run_id for e in self._buffer],
            "event_id": [None if e.event_id is None else str(e.event_id) for e in self._buffer],
            "event_type": [e.event_type for e in self._buffer],
            "topic": [e.topic for e in self._buffer],
            "fault": [e.fault.value for e in self._buffer],
            "delivered": [e.delivered for e in self._buffer],
            "emitted_at": [e.emitted_at for e in self._buffer],
        }
        table = pa.table(columns, schema=_SCHEMA)
        # Only a local filesystem needs the directory to exist; object stores (S3) have no
        # directories, and creating one there would only write an empty marker object.
        if isinstance(self._filesystem, pafs.LocalFileSystem):
            self._filesystem.create_dir(self._directory, recursive=True)
        path = f"{self._directory}/part-{len(self._paths):05d}.parquet"
        pq.write_table(table, path, filesystem=self._filesystem, compression="zstd")
        self._paths.append(path)
        self._buffer.clear()


def s3_filesystem(
    settings: S3Settings,
    factory: Callable[..., pafs.S3FileSystem] = pafs.S3FileSystem,
) -> pafs.S3FileSystem:
    """Build a pyarrow S3 filesystem for ``settings``, never creating or deleting buckets.

    The credentials are read from the ``SecretStr`` fields only to hand them to ``factory``.
    """
    parts = urlsplit(settings.endpoint)
    scheme = parts.scheme
    port = parts.port or _DEFAULT_PORTS[scheme]
    return factory(
        endpoint_override=f"{parts.hostname}:{port}",
        scheme=scheme,
        access_key=settings.access_key.get_secret_value(),
        secret_key=settings.secret_key.get_secret_value(),
        region=settings.region,
        allow_bucket_creation=False,
        allow_bucket_deletion=False,
        retry_strategy=pafs.AwsStandardS3RetryStrategy(max_attempts=S3_MAX_ATTEMPTS),
    )
