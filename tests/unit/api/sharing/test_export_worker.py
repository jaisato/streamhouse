"""The work of an export over the fixtures of the lakehouse, written to a local directory.

An export holds, for each type asked for, one file with every row of its holder up to its cut:
the rows, columns, order and types of the holder's own routes, and in CSV the very text of their
CSV. Its manifest gives each file's rows and the SHA-256 of the file as the store holds it. The
queue is run one job after another: a job that fails leaves no files and stops none of the rest,
and an attempt overtaken by another deletes what it wrote and counts as no success.
"""

from __future__ import annotations

import csv
import hashlib
import io
import itertools
import json
import secrets
import sqlite3
import tempfile
import threading
import time
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any
from uuid import UUID

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from hypothesis import given, settings
from hypothesis import strategies as st
from sqlalchemy import Engine, event
from sqlalchemy.exc import (
    DataError,
    IntegrityError,
    InterfaceError,
    InternalError,
    OperationalError,
    ProgrammingError,
)
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from structlog.testing import capture_logs

from streamhouse.api.audit import AuditLog
from streamhouse.api.auth import Principal
from streamhouse.api.context import ApiContext
from streamhouse.api.portability.duckpool import DuckPool
from streamhouse.api.portability.records import GRANT_SCOPES, RECORD_SPECS, SESSIONS, RecordType
from streamhouse.api.portability.schema import SCHEMA_VERSION
from streamhouse.api.portability.sources import DataSources
from streamhouse.api.portability.utc import utc_text
from streamhouse.api.sharing import export_worker
from streamhouse.api.sharing.export_worker import (
    COMPLETE_RETRY_WAITS,
    HEARTBEAT_INTERVAL_S,
    TOO_LARGE,
    ExportWorker,
    RunSummary,
    clear_spill,
    run_job,
    run_pending,
)
from streamhouse.api.sharing.exports import ExportJob, ExportJobStore, ExportRequest
from streamhouse.config import ApiSettings, S3Settings
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.duck import DuckDBSetupError
from tests.conftest import isolated_settings
from tests.unit.api.support import (
    HOLDERS,
    LAKEHOUSE_FIXTURES,
    LARGEST_PAGE,
    START,
    FakeClock,
    LocalExportObjects,
    LockNotAvailable,
    bearer,
    thread_safe_engine,
)

HOLDER_A: str = HOLDERS["HOLDER_A"]
HOLDER_B: str = HOLDERS["HOLDER_B"]
ROWS: dict[str, dict[str, int]] = HOLDERS["rows"]
SESSIONS_OF: dict[str, list[str]] = HOLDERS["sessions"]
RECORD_TYPES = [str(record_type) for record_type in RecordType]
#: The cut of a settled page asked for at START: the clock minus two hours of settling.
SETTLE_SECONDS = 7200
AS_OF = START - timedelta(seconds=SETTLE_SECONDS)
#: The start of the second day of the fixtures: before it, A has a single session's readings.
SECOND_DAY = datetime.fromisoformat("2026-11-02T00:00:00+00:00")
JOB_ID = UUID("01a19bb3-9500-7000-8000-00000000e4e4")
ACTOR = Principal(key_id="0123456789abcdef", role="holder", subject=HOLDER_A)
SOURCES = DataSources.from_root(LAKEHOUSE_FIXTURES)


def a_job(
    holder: str = HOLDER_A,
    export_format: str = "parquet",
    types: tuple[str, ...] = GRANT_SCOPES,
    attempts: int = 1,
) -> ExportJob:
    """An export as a worker holds it once claimed."""
    return ExportJob(
        id=JOB_ID,
        holder=holder,
        requested_by=ACTOR.key_id,
        format=export_format,  # type: ignore[arg-type]
        record_types=types,
        status="running",
        attempts=attempts,
        created_at=START,
        started_at=START,
        finished_at=None,
        expires_at=None,
        object_prefix=None,
        manifest=None,
        error=None,
        files_deleted_at=None,
    )


@pytest.fixture(scope="module")
def pool() -> Iterator[DuckPool]:
    pool = DuckPool(duck.connect, 1)
    yield pool
    pool.close()


@pytest.fixture
def con(pool: DuckPool) -> Iterator[duckdb.DuckDBPyConnection]:
    with pool.cursor() as cursor:
        yield cursor


@pytest.fixture
def objects(tmp_path: Path) -> LocalExportObjects:
    return LocalExportObjects(tmp_path / "exports")


def export(
    con: duckdb.DuckDBPyConnection,
    objects: LocalExportObjects,
    job: ExportJob,
    as_of: datetime = AS_OF,
    sources: DataSources = SOURCES,
) -> tuple[dict[str, Any], str]:
    """The manifest of ``job`` written by :func:`run_job`, and the prefix it wrote under."""
    prefix = objects.prefix(job.holder, job.id, job.attempts)
    return run_job(con, job, sources, prefix=prefix, as_of=as_of, objects=objects), prefix


def route_page(client: TestClient, ctx: ApiContext, holder: str, name: str, fmt: str) -> bytes:
    """The whole of ``holder``'s ``name`` in one settled page of their own route, in ``fmt``."""
    key, _ = ctx.keys.create("holder", holder, "phone")
    params = {"format": fmt, "limit": LARGEST_PAGE}
    path = "/me/sessions" if name == SESSIONS else "/me/data"
    if name != SESSIONS:
        params["type"] = name
    response = client.get(path, params=params, headers=bearer(key))
    assert response.status_code == 200, response.text
    assert "x-next-cursor" not in response.headers  # all in one page
    return response.content


# --- one export -------------------------------------------------------------------------------


def test_an_export_writes_one_file_per_type_and_its_manifest_beside_them(
    con: duckdb.DuckDBPyConnection, objects: LocalExportObjects
) -> None:
    manifest, prefix = export(con, objects, a_job())

    written = {Path(name).name: data for name, data in objects.files().items()}
    assert sorted(written) == sorted(
        [*(f"{name}.parquet" for name in GRANT_SCOPES), "manifest.json"]
    )
    assert json.loads(written["manifest.json"]) == manifest
    assert manifest == {
        "export_id": str(JOB_ID),
        "format": "parquet",
        "as_of": utc_text(AS_OF),
        "schema_version": SCHEMA_VERSION,
        "types": {
            name: {
                "object": f"{name}.parquet",
                "rows": len(SESSIONS_OF[HOLDER_A]) if name == SESSIONS else ROWS[HOLDER_A][name],
                "sha256": hashlib.sha256(written[f"{name}.parquet"]).hexdigest(),
            }
            for name in GRANT_SCOPES
        },
    }
    assert list(manifest["types"]) == list(GRANT_SCOPES)  # in the order asked for
    assert prefix == f"{objects.root}/holders/{HOLDER_A}/{JOB_ID}/1/"


def test_an_export_holds_only_the_types_asked_for(
    con: duckdb.DuckDBPyConnection, objects: LocalExportObjects
) -> None:
    manifest, _ = export(con, objects, a_job(types=("sessions", "meter_values")))

    assert list(manifest["types"]) == ["sessions", "meter_values"]
    assert sorted(Path(name).name for name in objects.files()) == [
        "manifest.json",
        "meter_values.parquet",
        "sessions.parquet",
    ]


def test_an_export_holds_its_holder_s_rows_alone_and_every_one_of_them(
    con: duckdb.DuckDBPyConnection, objects: LocalExportObjects
) -> None:
    _, prefix = export(con, objects, a_job())

    for name in GRANT_SCOPES:
        table = pq.read_table(f"{prefix}{name}.parquet")
        assert set(table["driver_pseudo_id"].to_pylist()) == {HOLDER_A}, name
    sessions = pq.read_table(f"{prefix}sessions.parquet")
    assert sessions["session_id"].to_pylist() == SESSIONS_OF[HOLDER_A]


@pytest.mark.parametrize("name", GRANT_SCOPES)
def test_the_parquet_of_an_export_is_the_parquet_of_the_holder_s_route(
    con: duckdb.DuckDBPyConnection,
    objects: LocalExportObjects,
    client: TestClient,
    ctx: ApiContext,
    name: str,
) -> None:
    """The same columns in the same order and of the same types, the same rows in the same order:
    the cut of a settled page asked for now is the export's ``as_of``."""
    _, prefix = export(con, objects, a_job(types=(name,)))
    route = pq.read_table(io.BytesIO(route_page(client, ctx, HOLDER_A, name, "parquet")))

    exported = pq.read_table(f"{prefix}{name}.parquet")

    assert [(field.name, field.type) for field in exported.schema] == [
        (field.name, field.type) for field in route.schema
    ]
    assert exported.equals(route)
    assert exported.num_rows > 0
    if name != SESSIONS:
        assert exported.column_names == list(RECORD_SPECS[RecordType(name)].columns)


@pytest.mark.parametrize("name", GRANT_SCOPES)
def test_the_csv_of_an_export_is_the_csv_of_the_holder_s_route(
    con: duckdb.DuckDBPyConnection,
    objects: LocalExportObjects,
    client: TestClient,
    ctx: ApiContext,
    name: str,
) -> None:
    """Byte for byte: the header, each value's text (times in UTC with six digits and ``Z``,
    amounts with their scale, booleans as ``true``/``false``, nulls empty), the quoting and the
    ``\\r\\n`` at the end of each line."""
    _, prefix = export(con, objects, a_job(export_format="csv", types=(name,)))

    exported = Path(f"{prefix}{name}.csv").read_bytes()

    assert exported == route_page(client, ctx, HOLDER_A, name, "csv")
    assert exported.count(b"\r\n") > 1


@pytest.mark.parametrize("export_format", ["parquet", "csv"])
def test_a_type_without_rows_gives_an_empty_file_with_its_columns(
    con: duckdb.DuckDBPyConnection, objects: LocalExportObjects, export_format: str
) -> None:
    nobody = secrets.token_hex(32)

    manifest, prefix = export(con, objects, a_job(nobody, export_format, ("meter_values",)))

    assert manifest["types"]["meter_values"]["rows"] == 0
    columns = list(RECORD_SPECS[RecordType.meter_values].columns)
    path = f"{prefix}meter_values.{export_format}"
    if export_format == "parquet":
        table = pq.read_table(path)
        assert (table.column_names, table.num_rows) == (columns, 0)
        assert table.schema.field("event_time").type == pa.timestamp("us", tz="UTC")
    else:
        assert Path(path).read_bytes() == ",".join(columns).encode() + b"\r\n"


def test_an_export_cuts_at_its_as_of(
    con: duckdb.DuckDBPyConnection, objects: LocalExportObjects
) -> None:
    manifest, prefix = export(con, objects, a_job(), as_of=SECOND_DAY)

    readings = pq.read_table(f"{prefix}meter_values.parquet")
    assert 0 < readings.num_rows < ROWS[HOLDER_A]["meter_values"]
    assert max(readings["event_time"].to_pylist()) < SECOND_DAY
    sessions = pq.read_table(f"{prefix}sessions.parquet")
    starts = [start for start in sessions["started_at"].to_pylist() if start is not None]
    assert starts
    assert all(start < SECOND_DAY for start in starts)
    assert manifest["as_of"] == "2026-11-02T00:00:00.000000Z"


def test_an_export_of_a_table_that_is_not_there_fails(
    con: duckdb.DuckDBPyConnection, objects: LocalExportObjects, tmp_path: Path
) -> None:
    with pytest.raises(duckdb.Error):
        export(con, objects, a_job(), sources=DataSources.from_root(tmp_path / "nothing"))


@settings(max_examples=25, deadline=None)  # DuckDB on a loaded machine: no deadline
@given(
    holder=st.sampled_from([HOLDER_A, HOLDER_B]),
    types=st.lists(st.sampled_from(GRANT_SCOPES), min_size=1, unique=True),
    export_format=st.sampled_from(["parquet", "csv"]),
)
def test_no_export_of_one_holder_holds_a_row_of_another(
    pool: DuckPool, holder: str, types: list[str], export_format: str
) -> None:
    """Whatever the types and the format, each file holds every row of its holder up to the cut,
    and only theirs."""
    with tempfile.TemporaryDirectory() as root, pool.cursor() as con:
        objects = LocalExportObjects(Path(root))
        manifest, prefix = export(con, objects, a_job(holder, export_format, tuple(types)))

        assert list(manifest["types"]) == types
        for name in types:
            path = f"{prefix}{name}.{export_format}"
            if export_format == "parquet":
                owners = pq.read_table(path)["driver_pseudo_id"].to_pylist()
            else:
                text = Path(path).read_text(encoding="utf-8")
                owners = [row["driver_pseudo_id"] for row in csv.DictReader(io.StringIO(text))]
            expected = len(SESSIONS_OF[holder]) if name == SESSIONS else ROWS[holder][name]
            assert (set(owners), len(owners)) == ({holder}, expected), name
            assert manifest["types"][name]["rows"] == expected


# --- the queue --------------------------------------------------------------------------------


@pytest.fixture
def store(engine: Engine, clock: FakeClock) -> ExportJobStore:
    return ExportJobStore(engine, AuditLog(clock), clock)


def requested(
    store: ExportJobStore, holder: str = HOLDER_A, types: list[str] | None = None
) -> ExportJob:
    actor = replace(ACTOR, subject=holder)
    return store.request(holder, ExportRequest(types=types), actor)


def run(
    store: ExportJobStore,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    *,
    sources: DataSources = SOURCES,
    max_jobs: int = 10,
) -> RunSummary:
    return run_pending(
        store,
        pool,
        sources,
        objects,
        clock=clock,
        settle_seconds=SETTLE_SECONDS,
        retention_days=7,
        max_jobs=max_jobs,
    )


def without_table(name: RecordType, root: Path) -> DataSources:
    """The fixtures, but the table of ``name`` is missing."""
    return replace(SOURCES, silver={**SOURCES.silver, name: str(root / "missing")})


class Untouchable(LocalExportObjects):
    """Objects that fail the test if anything is asked of them."""

    def prefix(self, holder: str, job_id: UUID, attempt: int) -> str:
        raise AssertionError("the store of the exports was reached")


def test_an_empty_queue_claims_nothing_and_opens_no_duckdb_nor_store(
    store: ExportJobStore, clock: FakeClock, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An API at rest asks the database alone, every few seconds; never DuckDB nor the store."""
    opened: list[None] = []
    idle = DuckPool(lambda: opened.append(None) or duckdb.connect(), 1)  # type: ignore[func-returns-value]
    monkeypatch.setattr(export_worker, "check_reachable", never_asked)

    summary = run(store, idle, Untouchable(tmp_path), clock)

    assert summary == RunSummary(claimed=0, succeeded=0, failed=0)
    assert summary.store_answered is True
    assert opened == []


class Raced(ExportJobStore):
    """A queue whose last pending job another worker claims between the question and the claim."""

    def has_pending(self) -> bool:
        return True


def test_a_job_another_worker_claimed_first_ends_the_run(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    store = Raced(engine, AuditLog(clock), clock)

    assert run(store, pool, objects, clock) == RunSummary(claimed=0, succeeded=0, failed=0)
    assert objects.files() == {}


def never_asked(con: duckdb.DuckDBPyConnection, uri: str) -> None:
    raise AssertionError("the store was asked")


def store_down(con: duckdb.DuckDBPyConnection, uri: str) -> None:
    raise duckdb.IOException("IO Error: Timeout was reached error for HTTP GET to 'http://x:8333/'")


def test_with_the_store_not_answering_nothing_is_claimed(
    store: ExportJobStore,
    pool: DuckPool,
    clock: FakeClock,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Asked as the routes ask it, with the same short waits, before each claim: the jobs wait
    in the queue instead of failing one after another."""
    jobs = [requested(store, types=["sessions"]) for _ in range(2)]
    asked: list[str] = []

    def down(con: duckdb.DuckDBPyConnection, uri: str) -> None:
        asked.append(uri)
        store_down(con, uri)

    monkeypatch.setattr(export_worker, "check_reachable", down)

    with capture_logs() as logs:
        summary = run(store, pool, Untouchable(tmp_path), clock)

    assert summary == RunSummary(claimed=0, succeeded=0, failed=0, store_answered=False)
    assert asked == [SOURCES.sessions]
    for job in jobs:
        waiting = store.get(job.id, HOLDER_A)
        assert waiting is not None
        assert (waiting.status, waiting.attempts) == ("pending", 0)
    [line] = [log for log in logs if log["event"] == "export_store_unavailable"]
    assert (line["error"], line["log_level"]) == ("IOException", "warning")
    assert "x:8333" not in json.dumps(logs, default=str)


def test_with_a_duckdb_that_cannot_be_set_up_nothing_is_claimed(
    store: ExportJobStore, clock: FakeClock, tmp_path: Path
) -> None:
    job = requested(store, types=["sessions"])

    def cannot(*args: object) -> duckdb.DuckDBPyConnection:
        raise DuckDBSetupError("objectstore:8333", "IOException")

    with capture_logs() as logs:
        summary = run(store, DuckPool(cannot, 1), Untouchable(tmp_path), clock)

    assert (summary.claimed, summary.store_answered) == (0, False)
    waiting = store.get(job.id, HOLDER_A)
    assert waiting is not None
    assert waiting.status == "pending"
    [line] = [log for log in logs if log["event"] == "export_store_unavailable"]
    assert (line["error"], line["cause"]) == ("DuckDBSetupError", "IOException")


def test_a_store_that_stops_answering_between_two_jobs_stops_the_run(
    store: ExportJobStore,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first, second = (requested(store, types=["sessions"]) for _ in range(2))
    answers = iter([None, None])  # before the first claim, and before its table is read

    def once(con: duckdb.DuckDBPyConnection, uri: str) -> None:
        if next(answers, "down") == "down":
            store_down(con, uri)

    monkeypatch.setattr(export_worker, "check_reachable", once)

    summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=1, failed=0, store_answered=False)
    left = store.get(second.id, HOLDER_A)
    assert left is not None
    assert left.status == "pending"
    done = store.get(first.id, HOLDER_A)
    assert done is not None
    assert done.status == "succeeded"


def test_a_job_that_fails_stops_none_of_the_rest_and_leaves_no_files(
    store: ExportJobStore,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    tmp_path: Path,
) -> None:
    failing = requested(store, types=["sessions", "meter_values"])  # sessions, then a failure
    working = requested(store, HOLDER_B, ["sessions"])

    summary = run(
        store, pool, objects, clock, sources=without_table(RecordType.meter_values, tmp_path)
    )

    assert summary == RunSummary(claimed=2, succeeded=1, failed=1)
    failed = store.get(failing.id, HOLDER_A)
    assert failed is not None
    assert failed.status == "failed"
    assert failed.error is not None
    assert failed.error.startswith(("IOException:", "InvalidInputException:")), failed.error
    assert str(tmp_path) not in failed.error  # no place of the store
    assert objects.deleted == [objects.prefix(HOLDER_A, failing.id, 1)]
    done = store.get(working.id, HOLDER_B)
    assert done is not None
    assert done.status == "succeeded"
    assert [Path(name).name for name in objects.files()] == ["manifest.json", "sessions.parquet"]


def test_a_completed_export_says_where_its_files_are_until_its_retention_ends(
    store: ExportJobStore, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    job = requested(store, types=["sessions"])

    run(store, pool, objects, clock)

    done = store.get(job.id, HOLDER_A)
    assert done is not None
    assert done.status == "succeeded"
    assert done.object_prefix == objects.prefix(HOLDER_A, job.id, 1)
    assert done.expires_at == START + timedelta(days=7)
    assert done.manifest is not None
    assert done.manifest["as_of"] == utc_text(AS_OF)  # settled data only
    assert done.manifest == json.loads(Path(f"{done.object_prefix}manifest.json").read_bytes())


def test_the_queue_is_run_up_to_max_jobs(
    store: ExportJobStore, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    jobs = [requested(store, types=["sessions"]) for _ in range(3)]

    assert run(store, pool, objects, clock, max_jobs=2) == RunSummary(2, 2, 0)
    left = store.get(jobs[2].id, HOLDER_A)
    assert left is not None
    assert left.status == "pending"


class Overtaking(LocalExportObjects):
    """Local objects that, while the first file is read back, let the job be taken back as stale
    and claimed again by another worker: the attempt under way has been overtaken."""

    def __init__(self, root: Path, store: ExportJobStore, clock: FakeClock) -> None:
        super().__init__(root)
        self._store, self._clock = store, clock
        self.claimed_again: list[ExportJob] = []

    def sha256(self, uri: str) -> str:
        if not self.claimed_again:
            self._clock.advance(timedelta(hours=1))
            self._store.requeue_stale(self._clock.now(), timedelta(minutes=30))
            again = self._store.claim_next()
            assert again is not None
            self.claimed_again.append(again)
        return super().sha256(uri)


def test_an_overtaken_attempt_deletes_what_it_wrote_and_is_no_success(
    store: ExportJobStore, pool: DuckPool, clock: FakeClock, tmp_path: Path
) -> None:
    job = requested(store, types=["sessions"])
    objects = Overtaking(tmp_path / "exports", store, clock)

    summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=0)
    assert objects.deleted == [objects.prefix(HOLDER_A, job.id, 1)]
    assert objects.files() == {}
    current = store.get(job.id, HOLDER_A)
    assert current is not None
    assert (current.status, current.attempts) == ("running", 2)  # the other attempt's


class FailingDeletion(LocalExportObjects):
    def delete_under(self, prefix: str) -> int:
        raise OSError(f"permission denied: '{prefix}'")


def test_a_deletion_that_fails_is_logged_and_changes_nothing_else(
    store: ExportJobStore, pool: DuckPool, clock: FakeClock, tmp_path: Path
) -> None:
    job = requested(store, types=["sessions", "meter_values"])
    objects = FailingDeletion(tmp_path / "exports")
    sources = without_table(RecordType.meter_values, tmp_path)

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock, sources=sources)

    assert summary == RunSummary(1, 0, 1)
    failed = store.get(job.id, HOLDER_A)
    assert failed is not None
    assert failed.status == "failed"
    [cleanup] = [log for log in logs if log["event"] == "export_cleanup_failed"]
    assert (cleanup["export_id"], cleanup["attempt"]) == (str(job.id), 1)
    assert cleanup["error"] == "OSError"
    assert str(tmp_path) not in json.dumps(logs, default=str)


def test_a_failure_is_logged_with_the_export_and_without_any_place(
    store: ExportJobStore,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    tmp_path: Path,
) -> None:
    job = requested(store, types=["meter_values"])
    sources = without_table(RecordType.meter_values, tmp_path)

    with capture_logs() as logs:
        run(store, pool, objects, clock, sources=sources)

    [failure] = [log for log in logs if log["event"] == "export_failed"]
    assert (failure["export_id"], failure["attempt"], failure["log_level"]) == (
        str(job.id),
        1,
        "error",
    )
    failed = store.get(job.id, HOLDER_A)
    assert failed is not None
    assert failure["message"] in failed.error  # the line the holder reads, the same failure
    everything = json.dumps(logs, default=str)
    assert str(tmp_path) not in everything
    assert HOLDER_A not in everything  # the export's id is enough: no pseudonym in a log


def test_a_success_is_logged_with_the_export_and_its_rows(
    store: ExportJobStore, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    job = requested(store, types=["sessions", "payment_receipts"])

    with capture_logs() as logs:
        run(store, pool, objects, clock)

    [success] = [log for log in logs if log["event"] == "export_succeeded"]
    assert (success["export_id"], success["attempt"], success["rows"]) == (
        str(job.id),
        1,
        len(SESSIONS_OF[HOLDER_A]) + ROWS[HOLDER_A]["payment_receipts"],
    )
    assert HOLDER_A not in json.dumps(logs, default=str)


def fail_audit_of(
    engine: Engine, action: str, error: Callable[[], Exception], times: int | None = None
) -> None:
    """Make the appends of an ``action`` row to the audit log raise ``error()``: each of them, or
    the first ``times``."""
    failures = itertools.count()

    @event.listens_for(engine, "do_execute")
    def _fail(cursor: Any, statement: str, parameters: Any, context: Any) -> None:
        hit = statement.startswith("INSERT INTO audit_log") and action in parameters
        if hit and (times is None or next(failures) < times):
            raise error()


def lock_timeout() -> Exception:
    return LockNotAvailable("canceling statement due to lock timeout")


def test_a_completion_the_database_refuses_for_a_moment_is_tried_again(
    store: ExportJobStore,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    engine: Engine,
) -> None:
    """The lock of the audit chain held a few seconds is no reason to throw a written export."""
    job = requested(store, types=["sessions"])
    fail_audit_of(engine, "export.succeeded", lock_timeout, times=2)

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=1, failed=0)
    done = store.get(job.id, HOLDER_A)
    assert done is not None
    assert done.status == "succeeded"
    assert clock.now() == START + timedelta(seconds=1 + 2)  # the first two waits
    retries = [log for log in logs if log["event"] == "export_completion_retried"]
    assert [(log["wait_s"], log["sqlstate"]) for log in retries] == [(1.0, "55P03"), (2.0, "55P03")]


def test_a_completion_never_recorded_leaves_the_export_running_with_its_files(
    store: ExportJobStore,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    engine: Engine,
) -> None:
    """Never failed: the completion may even have been committed with its answer lost, and the
    job, if still running, is taken back later as stale and written again."""
    job = requested(store, types=["sessions"])
    fail_audit_of(engine, "export.succeeded", lock_timeout)

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=1)
    running = store.get(job.id, HOLDER_A)
    assert running is not None
    assert (running.status, running.error) == ("running", None)
    assert [Path(name).name for name in objects.files()] == ["manifest.json", "sessions.parquet"]
    assert objects.deleted == []
    assert clock.now() == START + timedelta(seconds=sum(COMPLETE_RETRY_WAITS))
    assert "export.failed" not in [row["action"] for row in AuditLog(clock).recent(engine, 20)]
    [left] = [log for log in logs if log["event"] == "export_left_running"]
    assert (left["export_id"], left["error"], left["sqlstate"]) == (
        str(job.id),
        "OperationalError",
        "55P03",
    )


class AnswerLost(ExportJobStore):
    """A store whose first completion is committed and then raises, as if the answer to its
    ``COMMIT`` were lost on the way back."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.completions = 0

    def complete(
        self, claimed: ExportJob, prefix: str, manifest: Any, expires_at: datetime
    ) -> ExportJob | None:
        self.completions += 1
        done = super().complete(claimed, prefix, manifest, expires_at)
        if self.completions == 1:
            raise OperationalError("COMMIT", {}, sqlite3.OperationalError("server closed"))
        return done


def test_a_completion_committed_with_its_answer_lost_is_a_success_and_keeps_its_files(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    """Tried again, the completion finds the job no longer running: it is this very attempt's,
    succeeded, and its files are what the holder downloads."""
    store = AnswerLost(engine, AuditLog(clock), clock)
    job = requested(store, types=["sessions"])

    summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=1, failed=0)
    assert store.completions == 2
    done = store.get(job.id, HOLDER_A)
    assert done is not None
    assert (done.status, done.object_prefix) == ("succeeded", objects.prefix(HOLDER_A, job.id, 1))
    assert objects.deleted == []
    assert [Path(name).name for name in objects.files()] == ["manifest.json", "sessions.parquet"]


class OvertakenWhileRetrying(ExportJobStore):
    """A store whose first completion is refused, and whose job is taken back as stale and
    claimed again by another worker before the completion is tried again."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.completions = 0

    def complete(
        self, claimed: ExportJob, prefix: str, manifest: Any, expires_at: datetime
    ) -> ExportJob | None:
        self.completions += 1
        if self.completions == 1:
            self._clock.advance(timedelta(hours=1))  # type: ignore[attr-defined]
            self.requeue_stale(self._clock.now(), timedelta(minutes=30))
            assert self.claim_next() is not None
            raise lock_timeout_error()
        return super().complete(claimed, prefix, manifest, expires_at)


def lock_timeout_error() -> OperationalError:
    return OperationalError(
        "UPDATE", {}, LockNotAvailable("canceling statement due to lock timeout")
    )


def test_a_retried_completion_that_finds_the_job_is_another_s_leaves_the_files_to_the_sweep(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    """Whose files they are cannot be told for sure then: they stay, and the sweep deletes the
    directory of the job once it ends."""
    store = OvertakenWhileRetrying(engine, AuditLog(clock), clock)
    job = requested(store, types=["sessions"])

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=0)
    assert objects.deleted == []
    assert [Path(name).name for name in objects.files()] == ["manifest.json", "sessions.parquet"]
    current = store.get(job.id, HOLDER_A)
    assert current is not None
    assert (current.status, current.attempts) == ("running", 2)
    [line] = [log for log in logs if log["event"] == "export_outcome_unknown"]
    assert (line["export_id"], line["attempt"]) == (str(job.id), 1)


class UnreadableAfterRetry(AnswerLost):
    """:class:`AnswerLost`, with a database gone by the time the job is read back."""

    def get(self, job_id: UUID, holder: str) -> ExportJob | None:
        if self.completions >= 2:
            raise OperationalError("SELECT", {}, sqlite3.OperationalError("server closed"))
        return super().get(job_id, holder)


def test_a_retried_completion_whose_job_cannot_be_read_back_leaves_the_files(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    store = UnreadableAfterRetry(engine, AuditLog(clock), clock)
    requested(store, types=["sessions"])

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=0)
    assert objects.deleted == []
    [line] = [log for log in logs if log["event"] == "export_outcome_unknown"]
    assert line["error"] == "OperationalError"


# --- every way a completion ends ---------------------------------------------------------------
#
# The worker deletes what it wrote only with the proof that this attempt committed nothing. Once
# a call of the attempt raised while the database was unavailable, its answer may have been lost
# with the completion already committed: from then on, only the job's row proves anything.

#: A step of :class:`Scripted`: the store's own completion, then an error as if its answer were
#: lost on the way back.
COMMIT_LOST = "committed, its answer lost"
#: A step of :class:`Scripted`: the store's own completion.
CALL = "the store's own"


def answer_lost() -> OperationalError:
    return OperationalError("COMMIT", {}, sqlite3.OperationalError("server closed the connection"))


def permanent(kind: str) -> Exception:
    """An error of the database that trying again would repeat: a failover's read-only replica
    (psycopg's ``ReadOnlySqlTransaction``, 25006) or a column that is not there."""
    if kind == "internal":
        return InternalError("UPDATE", {}, sqlite3.InternalError("read-only transaction"))
    return ProgrammingError("UPDATE", {}, sqlite3.ProgrammingError("no such column: manifest"))


class Scripted(ExportJobStore):
    """A store whose completions follow ``steps``, one per call: :data:`COMMIT_LOST`,
    :data:`CALL`, or an exception raised before anything is written. ``before(call)`` runs first,
    to change the job meanwhile; ``fail_raises`` and ``get_raises`` make those refuse, and
    ``get_missing`` makes the read find no job."""

    def __init__(
        self,
        *args: Any,
        steps: list[str | Exception],
        before: Callable[[int], None] = lambda call: None,
        fail_raises: bool = False,
        get_raises: bool = False,
        get_missing: bool = False,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        self._steps = steps
        self._before = before
        self._fail_raises = fail_raises
        self._get_raises = get_raises
        self._get_missing = get_missing
        self.completions = 0

    def complete(
        self, claimed: ExportJob, prefix: str, manifest: Any, expires_at: datetime
    ) -> ExportJob | None:
        self.completions += 1
        self._before(self.completions)
        step = self._steps.pop(0)
        if isinstance(step, Exception):
            raise step
        done = super().complete(claimed, prefix, manifest, expires_at)
        if step == COMMIT_LOST:
            raise answer_lost()
        return done

    def fail(self, claimed: ExportJob, error: BaseException) -> ExportJob | None:
        if self._fail_raises:
            raise answer_lost()
        return super().fail(claimed, error)

    def get(self, job_id: UUID, holder: str) -> ExportJob | None:
        if self._get_raises and self.completions:
            raise answer_lost()
        if self._get_missing and self.completions:
            return None
        return super().get(job_id, holder)


def scripted(engine: Engine, clock: FakeClock, **options: Any) -> Scripted:
    return Scripted(engine, AuditLog(clock), clock, **options)


def taken_by_another_attempt(
    store: ExportJobStore,
    clock: FakeClock,
    objects: LocalExportObjects,
    *,
    completed: bool,
    on_call: int = 2,
) -> Callable[[int], None]:
    """Before the call ``on_call``: the job taken back as stale and claimed again by another
    worker, which completes it with its own files if ``completed``."""

    def before(call: int) -> None:
        if call != on_call:
            return
        clock.advance(timedelta(hours=1))
        store.requeue_stale(clock.now(), timedelta(minutes=30))
        other = ExportJobStore.claim_next(store)
        assert other is not None
        if completed:
            other_prefix = objects.prefix(other.holder, other.id, other.attempts)
            done = ExportJobStore.complete(
                store, other, other_prefix, {"types": {}}, clock.now() + timedelta(days=7)
            )
            assert done is not None

    return before


def files_kept(objects: LocalExportObjects) -> bool:
    return objects.deleted == [] and [Path(name).name for name in objects.files()] == [
        "manifest.json",
        "sessions.parquet",
    ]


@pytest.mark.parametrize("kind", ["programming", "internal"])
@pytest.mark.parametrize("fail_raises", [False, True], ids=["fail-matches-nothing", "fail-refused"])
def test_a_definite_error_after_a_lost_answer_keeps_the_files_of_what_was_committed(
    engine: Engine,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    kind: str,
    fail_raises: bool,
) -> None:
    """The first call committed and lost its answer; the second raises an error that would only
    repeat. The failure matches nothing (or is refused), the row says the job is this attempt's,
    succeeded: a success, its files where the holder downloads them."""
    store = scripted(engine, clock, steps=[COMMIT_LOST, permanent(kind)], fail_raises=fail_raises)
    job = requested(store, types=["sessions"])

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=1, failed=0)
    done = store.get(job.id, HOLDER_A)
    assert done is not None
    assert (done.status, done.object_prefix) == ("succeeded", objects.prefix(HOLDER_A, job.id, 1))
    assert files_kept(objects)
    events = [log["event"] for log in logs]
    assert "export_succeeded" in events
    assert "export_overtaken" not in events


def test_a_definite_error_after_a_refusal_that_committed_nothing_fails_the_export(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    """The failure matches the job still running this attempt: the proof that nothing was
    committed. Failed with its cause, its files deleted."""
    store = scripted(engine, clock, steps=[lock_timeout_error(), permanent("programming")])
    job = requested(store, types=["sessions"])

    summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=1)
    failed = store.get(job.id, HOLDER_A)
    assert failed is not None
    assert failed.status == "failed"
    assert failed.error is not None
    assert failed.error.startswith("ProgrammingError:")
    assert objects.files() == {}


def test_a_definite_error_on_the_first_call_with_a_failure_that_raises_deletes_the_files(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    """The database goes down just as the failure is recorded. No call of this attempt raised
    before, so nothing of it was committed: its files are deleted, the row stays running to be
    taken back as stale, and the run counts a failure."""
    store = scripted(engine, clock, steps=[permanent("programming")], fail_raises=True)
    job = requested(store, types=["sessions"])

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=1)
    assert objects.deleted == [objects.prefix(HOLDER_A, job.id, 1)]
    assert objects.files() == {}
    running = store.get(job.id, HOLDER_A)
    assert running is not None
    assert (running.status, running.attempts) == ("running", 1)
    events = [log["event"] for log in logs]
    assert "export_failure_not_recorded" in events
    assert "export_outcome_unknown" not in events


def test_a_retried_completion_whose_job_is_no_longer_there_leaves_the_files_and_counts_for_nothing(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    """The first call committed and lost its answer; the second finds the job no longer running,
    and reading it back finds no job at all: whose the files are is not known."""
    store = scripted(engine, clock, steps=[COMMIT_LOST, CALL], get_missing=True)
    requested(store, types=["sessions"])

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=0)
    assert files_kept(objects)
    [line] = [log for log in logs if log["event"] == "export_outcome_unknown"]
    assert line["attempt"] == 1
    assert "export_succeeded" not in [log["event"] for log in logs]


def test_a_definite_error_on_the_first_call_of_an_overtaken_attempt_deletes_its_files(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    """No call of this attempt raised before: it committed nothing, whatever the failure finds."""
    store = scripted(engine, clock, steps=[permanent("programming")])
    store._before = taken_by_another_attempt(store, clock, objects, completed=False, on_call=1)
    job = requested(store, types=["sessions"])

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=1)
    assert objects.deleted == [objects.prefix(HOLDER_A, job.id, 1)]
    current = store.get(job.id, HOLDER_A)
    assert current is not None
    assert (current.status, current.attempts) == ("running", 2)  # the other attempt's
    assert "export_overtaken" in [log["event"] for log in logs]


@pytest.mark.parametrize("unreadable", [False, True], ids=["another-attempt-s", "unreadable"])
def test_a_definite_error_in_doubt_whose_job_is_not_this_attempt_s_leaves_the_files(
    engine: Engine,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    unreadable: bool,
) -> None:
    """In doubt, the failure matches nothing, and the row does not say the job is this attempt's,
    succeeded (another attempt runs it), or cannot be read: whose the files are is not known."""
    store = scripted(
        engine, clock, steps=[lock_timeout_error(), permanent("internal")], get_raises=unreadable
    )
    store._before = taken_by_another_attempt(store, clock, objects, completed=False)
    requested(store, types=["sessions"])

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=0)
    assert files_kept(objects)
    [line] = [log for log in logs if log["event"] == "export_outcome_unknown"]
    assert line["attempt"] == 1


def test_nothing_after_a_retry_while_another_attempt_succeeded_is_no_success_of_this_one(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    """Succeeded, but with another attempt's files: the prefix tells them apart."""
    store = scripted(engine, clock, steps=[lock_timeout_error(), CALL])
    store._before = taken_by_another_attempt(store, clock, objects, completed=True)
    job = requested(store, types=["sessions"])

    summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=0)
    done = store.get(job.id, HOLDER_A)
    assert done is not None
    assert (done.status, done.object_prefix) == ("succeeded", objects.prefix(HOLDER_A, job.id, 2))
    assert objects.deleted == []
    assert sorted(Path(name).name for name in objects.files()) == [
        "manifest.json",
        "sessions.parquet",
    ]


def test_nothing_after_a_retry_for_a_job_of_this_attempt_no_longer_succeeded_is_no_success(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    """This attempt's files, but expired by the time the row is read: the state tells."""
    store = scripted(engine, clock, steps=[COMMIT_LOST, CALL])

    def expire(call: int) -> None:
        if call == 2:
            clock.advance(timedelta(days=8))
            assert len(ExportJobStore.expire_due(store, clock.now())) == 1

    store._before = expire
    job = requested(store, types=["sessions"])

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=0)
    expired = store.get(job.id, HOLDER_A)
    assert expired is not None
    assert (expired.status, expired.object_prefix) == (
        "expired",
        objects.prefix(HOLDER_A, job.id, 1),
    )
    assert files_kept(objects)
    assert "export_outcome_unknown" in [log["event"] for log in logs]


def test_nothing_on_the_last_try_after_three_refusals_is_decided_by_the_row(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    store = scripted(
        engine, clock, steps=[COMMIT_LOST, lock_timeout_error(), lock_timeout_error(), CALL]
    )
    job = requested(store, types=["sessions"])

    summary = run(store, pool, objects, clock)

    assert store.completions == len(COMPLETE_RETRY_WAITS) + 1
    assert summary == RunSummary(claimed=1, succeeded=1, failed=0)
    done = store.get(job.id, HOLDER_A)
    assert done is not None
    assert done.status == "succeeded"
    assert files_kept(objects)


@pytest.mark.parametrize(
    "error",
    [
        InterfaceError("SELECT", {}, sqlite3.InterfaceError("connection closed")),
        PoolTimeoutError("QueuePool limit reached"),
    ],
    ids=["connection-gone", "no-connection-in-time"],
)
def test_a_completion_refused_while_the_database_or_the_chain_is_unavailable_is_retried(
    engine: Engine,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    error: Exception,
) -> None:
    store = RefusingOnce(engine, AuditLog(clock), clock, error=error)
    job = requested(store, types=["sessions"])

    summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=1, failed=0)
    assert clock.now() == START + timedelta(seconds=COMPLETE_RETRY_WAITS[0])
    done = store.get(job.id, HOLDER_A)
    assert done is not None
    assert done.status == "succeeded"


@pytest.mark.parametrize(
    "error",
    [
        DataError("UPDATE", {}, sqlite3.DataError("value too long")),
        ProgrammingError("UPDATE", {}, sqlite3.ProgrammingError("no such column: manifest")),
        # The chain is written under its lock: two appends wait for each other, and one held too
        # long is the lock's deadline, an operational error. A broken UNIQUE (prev_hash) says the
        # isolation is wrong, which trying again would hide.
        IntegrityError("INSERT", {}, sqlite3.IntegrityError("UNIQUE constraint failed")),
    ],
    ids=["data", "programming", "chain-unique"],
)
def test_a_completion_refused_for_good_fails_the_export_at_once_with_its_cause(
    engine: Engine,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    error: Exception,
) -> None:
    """Tried again it would fail again: left running, it would be written again until it gave
    up, and its holder would never learn why."""
    store = RefusingOnce(engine, AuditLog(clock), clock, error=error)
    job = requested(store, types=["sessions"])

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=1)
    assert clock.now() == START  # no retry
    failed = store.get(job.id, HOLDER_A)
    assert failed is not None
    assert failed.status == "failed"
    assert failed.error is not None
    assert failed.error.startswith(type(error).__name__)
    assert objects.files() == {}
    [line] = [log for log in logs if log["event"] == "export_not_completed"]
    assert (line["error"], line["cause"]) == (type(error).__name__, type(error.orig).__name__)  # type: ignore[attr-defined]


class RefusingOnce(ExportJobStore):
    """A store whose first completion raises ``error``, before writing anything."""

    def __init__(self, *args: Any, error: Exception, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._error: Exception | None = error

    def complete(
        self, claimed: ExportJob, prefix: str, manifest: Any, expires_at: datetime
    ) -> ExportJob | None:
        if self._error is not None:
            error, self._error = self._error, None
            raise error
        return super().complete(claimed, prefix, manifest, expires_at)


class BrokenCompletion(ExportJobStore):
    """A store whose completion raises an error that is no database's, before writing anything."""

    def complete(
        self, claimed: ExportJob, prefix: str, manifest: Any, expires_at: datetime
    ) -> ExportJob | None:
        raise TypeError(f"the manifest of '{prefix}' is not JSON")


def test_a_completion_that_fails_for_another_reason_fails_the_export_and_deletes_its_files(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock
) -> None:
    store = BrokenCompletion(engine, AuditLog(clock), clock)
    job = requested(store, types=["sessions"])

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock)

    assert summary == RunSummary(claimed=1, succeeded=0, failed=1)
    failed = store.get(job.id, HOLDER_A)
    assert failed is not None
    assert (failed.status, failed.error) == (
        "failed",
        "TypeError: the manifest of <location> is not JSON",
    )
    assert objects.files() == {}
    assert clock.now() == START  # no retry: it would fail again
    [line] = [log for log in logs if log["event"] == "export_not_completed"]
    assert line["message"] == "the manifest of <location> is not JSON"


def test_a_failure_that_cannot_be_recorded_still_deletes_the_attempt_s_files(
    store: ExportJobStore,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    engine: Engine,
    tmp_path: Path,
) -> None:
    """Nothing was completed, so the files are no one's; the job stays running until it is taken
    back as stale."""
    job = requested(store, types=["sessions", "meter_values"])
    fail_audit_of(engine, "export.failed", lambda: sqlite3.OperationalError("disk I/O error"))
    sources = without_table(RecordType.meter_values, tmp_path)

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock, sources=sources)

    assert summary == RunSummary(1, 0, 1)
    running = store.get(job.id, HOLDER_A)
    assert running is not None
    assert running.status == "running"
    assert objects.files() == {}
    [unrecorded] = [log for log in logs if log["event"] == "export_failure_not_recorded"]
    assert unrecorded["error"] == "OperationalError"


class RefusingStore(ExportJobStore):
    """A store whose failures raise an error that is no database's."""

    def fail(self, claimed: ExportJob, error: BaseException) -> ExportJob | None:
        raise RuntimeError(f"cannot fail '{claimed.object_prefix}' at s3://exports/x")


def test_a_failure_refused_for_any_reason_is_logged_without_any_place(
    engine: Engine, pool: DuckPool, objects: LocalExportObjects, clock: FakeClock, tmp_path: Path
) -> None:
    store = RefusingStore(engine, AuditLog(clock), clock)
    requested(store, types=["meter_values"])

    with capture_logs() as logs:
        summary = run(
            store, pool, objects, clock, sources=without_table(RecordType.meter_values, tmp_path)
        )

    assert summary == RunSummary(1, 0, 1)
    [refused] = [log for log in logs if log["event"] == "export_failure_not_recorded"]
    assert refused["error"] == "RuntimeError"
    assert refused["message"] == "cannot fail <location> at <location>"


def test_a_failure_of_an_overtaken_attempt_deletes_its_files_too(
    store: ExportJobStore, pool: DuckPool, clock: FakeClock, tmp_path: Path
) -> None:
    job = requested(store, types=["sessions", "meter_values"])
    objects = Overtaking(tmp_path / "exports", store, clock)
    sources = without_table(RecordType.meter_values, tmp_path)

    with capture_logs() as logs:
        summary = run(store, pool, objects, clock, sources=sources)

    assert summary == RunSummary(1, 0, 1)
    assert objects.deleted == [objects.prefix(HOLDER_A, job.id, 1)]
    current = store.get(job.id, HOLDER_A)
    assert current is not None
    assert (current.status, current.attempts, current.error) == ("running", 2, None)
    overtaken = [
        (log["export_id"], log["attempt"]) for log in logs if log["event"] == "export_overtaken"
    ]
    assert overtaken == [(str(job.id), 1)], [log["event"] for log in logs]


def test_a_database_that_does_not_answer_ends_the_run(
    store: ExportJobStore,
    pool: DuckPool,
    objects: LocalExportObjects,
    clock: FakeClock,
    engine: Engine,
) -> None:
    requested(store, types=["sessions"])

    @event.listens_for(engine, "do_execute")
    def _down(cursor: Any, statement: str, parameters: Any, context: Any) -> None:
        raise sqlite3.OperationalError("unable to open database file")

    with pytest.raises(OperationalError, match="unable to open database file"):
        run(store, pool, objects, clock)


# --- the thread -------------------------------------------------------------------------------


class Rounds:
    """The work of a worker's rounds, on its pool: each round answers the next of ``outcomes`` (a
    summary, an error to raise or an event to wait for before claiming nothing), then claims
    nothing; ``rounds`` counts them."""

    def __init__(self, pool: DuckPool, *outcomes: RunSummary | Exception | threading.Event) -> None:
        self._pool = pool
        self._outcomes = list(outcomes)
        self.rounds = 0
        self._lock = threading.Condition()

    def __call__(self) -> RunSummary:
        with self._pool.cursor() as con:
            con.execute("SELECT 1")
        with self._lock:
            self.rounds += 1
            self._lock.notify_all()
            outcome = self._outcomes.pop(0) if self._outcomes else RunSummary(0, 0, 0)
        if isinstance(outcome, Exception):
            raise outcome
        if isinstance(outcome, threading.Event):
            outcome.wait(5)
            return RunSummary(1, 1, 0)
        return outcome

    def wait_for(self, rounds: int, timeout: float = 5) -> bool:
        with self._lock:
            return self._lock.wait_for(lambda: self.rounds >= rounds, timeout)


@pytest.fixture
def connections() -> list[duckdb.DuckDBPyConnection]:
    return []


@pytest.fixture
def own_pool(connections: list[duckdb.DuckDBPyConnection]) -> Iterator[DuckPool]:
    """A pool of the worker's own that keeps the connection it made, to see it closed."""

    def connect() -> duckdb.DuckDBPyConnection:
        connections.append(duckdb.connect())
        return connections[-1]

    pool = DuckPool(connect, 1)
    yield pool
    pool.close()


def closed(con: duckdb.DuckDBPyConnection) -> bool:
    try:
        con.execute("SELECT 1")
    except duckdb.ConnectionException:
        return True
    return False


def test_the_worker_runs_rounds_until_it_stops_and_then_closes_its_pool(
    own_pool: DuckPool, connections: list[duckdb.DuckDBPyConnection]
) -> None:
    work = Rounds(own_pool)
    worker = ExportWorker(work, own_pool, poll_seconds=0.01)

    worker.start()
    assert work.wait_for(3)  # one round after another, poll_seconds apart
    assert worker.alive
    stopped = worker.stop()

    assert stopped is True
    assert not worker.alive
    rounds = work.rounds
    assert work.wait_for(rounds + 1, timeout=0.1) is False  # no round after the stop
    [con] = connections
    assert closed(con)


def test_after_a_round_whose_job_failed_the_worker_waits(own_pool: DuckPool) -> None:
    """A job that failed may be the first of many failing alike: the next waits the interval."""
    work = Rounds(own_pool, RunSummary(1, 0, 1))
    worker = ExportWorker(work, own_pool, poll_seconds=60)

    worker.start()
    try:
        assert work.wait_for(1)
        assert work.wait_for(2, timeout=0.3) is False
    finally:
        assert worker.stop() is True


def test_a_round_that_claimed_a_job_is_followed_by_another_at_once(
    own_pool: DuckPool,
) -> None:
    work = Rounds(own_pool, RunSummary(1, 1, 0), RunSummary(1, 1, 0))
    worker = ExportWorker(work, own_pool, poll_seconds=60)

    worker.start()
    try:
        assert work.wait_for(3)  # two rounds that wrote a job, then one without: 60 s from the next
        assert work.wait_for(4, timeout=0.2) is False
    finally:
        started = time.monotonic()
        assert worker.stop() is True
    assert time.monotonic() - started < 2  # a stop ends the wait at once


def test_an_error_in_a_round_is_logged_and_the_worker_goes_on(own_pool: DuckPool) -> None:
    down = OperationalError("SELECT", {}, sqlite3.OperationalError("unable to open database file"))
    store_down = duckdb.IOException('Could not establish connection to "http://objectstore:8333"')
    work = Rounds(own_pool, down, store_down)
    worker = ExportWorker(work, own_pool, poll_seconds=0.01)

    with capture_logs() as logs:
        worker.start()
        assert work.wait_for(3)
        assert worker.stop() is True

    failures = [log for log in logs if log["event"] == "export_worker_round_failed"]
    assert [failure["error"] for failure in failures] == ["OperationalError", "IOException"]
    assert failures[0]["cause"] == "OperationalError"
    assert failures[1]["message"] == "Could not establish connection to <location>"
    assert all(failure["log_level"] == "error" for failure in failures)


def test_a_stop_waits_a_bounded_time_for_the_job_under_way(own_pool: DuckPool) -> None:
    """A job still running then is left to end with the process; its pool, which closing would
    wait for, is left too. The job stays running, and is taken back later as stale."""
    release = threading.Event()
    work = Rounds(own_pool, release)
    worker = ExportWorker(work, own_pool, poll_seconds=60, stop_wait_s=0.05)
    worker.start()
    assert work.wait_for(1)

    with capture_logs() as logs:
        stopped = worker.stop()

    assert stopped is False
    assert worker.alive
    assert [log["event"] for log in logs] == ["export_worker_still_running"]
    with own_pool.cursor() as con:  # not closed
        assert con.execute("SELECT 2").fetchone() == (2,)
    release.set()
    assert work.wait_for(1)
    worker.join(5)
    assert not worker.alive
    assert work.rounds == 1  # stopped: no round after the job under way


def test_a_worker_stopped_before_it_started_closes_its_pool(
    own_pool: DuckPool, connections: list[duckdb.DuckDBPyConnection]
) -> None:
    with own_pool.cursor():
        pass
    worker = ExportWorker(Rounds(own_pool), own_pool, poll_seconds=0.01)

    assert worker.stop() is True
    assert not worker.alive
    assert closed(connections[0])


# --- an export that does not fit in memory ----------------------------------------------------

#: Readings of one holder, more than an export fits in :data:`TIGHT_MEMORY`.
MANY_READINGS = 200_000
#: A memory limit for DuckDB in which no export of :data:`MANY_READINGS` readings fits.
TIGHT_MEMORY = "8MB"


@pytest.fixture(scope="module")
def many_readings(tmp_path_factory: pytest.TempPathFactory) -> DataSources:
    """The fixtures, but with :data:`MANY_READINGS` readings of A as meter values, in Parquet."""
    path = tmp_path_factory.mktemp("readings") / "meter_values.parquet"
    con = duckdb.connect()
    try:
        con.execute(
            "COPY (SELECT uuid()::VARCHAR AS event_id, 'MeterValues' AS event_type,"
            " '1.0' AS schema_version, TIMESTAMPTZ '2026-01-01 00:00:00+00'"
            " + to_microseconds(range * 60000000) AS event_time,"
            " 'CP-' || (range % 500)::VARCHAR AS charge_point_id, 'ES-MD' AS region,"
            " 1 AS connector_id, DATE '2026-01-01' AS event_date, uuid()::VARCHAR AS session_id,"
            " $2 AS driver_pseudo_id, range AS meter_wh, random() * 22000 AS power_w,"
            " 230 + random() AS voltage_v, random() * 32 AS current_a, random() * 100 AS soc_pct,"
            " 20 + random() * 10 AS temperature_c FROM range($3)) TO $1 (FORMAT parquet)",
            [str(path), HOLDER_A, MANY_READINGS],
        )
    finally:
        con.close()
    return replace(SOURCES, silver={**SOURCES.silver, RecordType.meter_values: str(path)})


def tight_pool() -> DuckPool:
    def connect() -> duckdb.DuckDBPyConnection:
        con = duck.connect()
        con.execute("SET memory_limit = ?", [TIGHT_MEMORY])
        con.execute("SET threads = 1")
        con.execute("SET temp_directory = ''")
        return con

    return DuckPool(connect, 1)


class Signalling(LocalExportObjects):
    """Local objects that say when an attempt's objects have been deleted: the last thing the
    worker does with a job that failed."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.discarded = threading.Event()

    def delete_under(self, prefix: str) -> int:
        deleted = super().delete_under(prefix)
        self.discarded.set()
        return deleted


def test_an_export_that_does_not_fit_in_memory_fails_with_a_line_the_holder_understands(
    many_readings: DataSources, clock: FakeClock, tmp_path: Path
) -> None:
    """The one limit known: the holder reads what happened and what to do, the log its kind, and
    the thread goes on. The test reads the queue once the worker is stopped: its one database
    connection is for one thread at a time."""
    engine = thread_safe_engine()
    store = ExportJobStore(engine, AuditLog(clock), clock)
    job = requested(store, types=["meter_values"])
    objects = Signalling(tmp_path / "exports")
    pool = tight_pool()
    work = partial(
        run_pending,
        store,
        pool,
        many_readings,
        objects,
        clock=clock,
        settle_seconds=0,
        retention_days=7,
        max_jobs=1,
    )
    worker = ExportWorker(work, pool, poll_seconds=60)
    try:
        with capture_logs() as logs:
            worker.start()
            assert objects.discarded.wait(60), "the export did not fail"
            assert worker.alive  # the thread goes on, waiting for its next round
            assert worker.stop() is True
        failed = store.get(job.id, HOLDER_A)
    finally:
        worker.stop()
        engine.dispose()

    assert failed is not None
    assert (failed.status, failed.error) == ("failed", f"ExportTooLarge: {TOO_LARGE}")
    assert objects.deleted == [objects.prefix(HOLDER_A, job.id, 1)]
    [line] = [log for log in logs if log["event"] == "export_failed"]
    assert line["error"] == "OutOfMemoryException"


def test_the_worker_clears_its_spill_at_start(own_pool: DuckPool, tmp_path: Path) -> None:
    spill = tmp_path / "spill" / "exports"
    spill.mkdir(parents=True)
    outside = tmp_path / "outside.tmp"
    outside.write_bytes(b"stay")
    (spill / "duckdb_temp_storage-0.tmp").write_bytes(b"spill-0")
    (spill / "other.tmp").write_bytes(b"spill-1")
    nested = spill / "duckdb_temp_dir_1" / "inner"
    nested.mkdir(parents=True)
    (nested / "block.bin").write_bytes(b"block")
    kept = spill / "README.keep"
    kept.write_text("leave me", encoding="utf-8")

    removed = clear_spill(spill)

    assert removed == 3
    assert sorted(p.name for p in spill.iterdir()) == ["README.keep"]
    assert outside.read_bytes() == b"stay"
    assert clear_spill(tmp_path / "missing-spill") == 0

    # Starting ExportWorker with a spill directory clears any leftover temp artefacts before rounds.
    (spill / "duckdb_temp_storage-1.tmp").write_bytes(b"leftover")
    work = Rounds(own_pool)
    worker = ExportWorker(work, own_pool, poll_seconds=0.01, spill_directory=spill)
    worker.start()
    try:
        assert work.wait_for(1)
    finally:
        assert worker.stop() is True
    assert sorted(p.name for p in spill.iterdir()) == ["README.keep"]


def test_the_export_duckdb_spills_to_its_directory_within_its_cap(
    many_readings: DataSources, clock: FakeClock, tmp_path: Path
) -> None:
    from pydantic import SecretStr

    from streamhouse.api.context import duckdb_factory, export_duckdb_factory

    spill = tmp_path / "exports-spill"
    s3 = isolated_settings(
        S3Settings,
        endpoint="http://objectstore:8333",
        access_key=secrets.token_hex(8),
        secret_key=secrets.token_hex(16),
    )
    settings = ApiSettings(
        key_pepper=SecretStr(secrets.token_hex(24)),
        export_duckdb_temp_directory=str(spill),
        export_duckdb_max_temp_directory_size="8GB",
        _env_file=None,
    )

    export_con = export_duckdb_factory(settings, s3)()
    query_con = duckdb_factory(settings, s3)()
    try:
        assert export_con.execute("SELECT current_setting('temp_directory')").fetchone() == (
            str(spill),
        )
        assert export_con.execute(
            "SELECT current_setting('max_temp_directory_size')"
        ).fetchone() == ("7.4 GiB",)
        assert query_con.execute("SELECT current_setting('temp_directory')").fetchone() == ("",)
    finally:
        export_con.close()
        query_con.close()

    # Under 128MB (big enough for a Parquet writer row group, too small to sort MANY_READINGS in
    # RAM), no-spill fails with ExportTooLarge while spill to disk succeeds.
    def no_spill_connect() -> duckdb.DuckDBPyConnection:
        con = duck.connect()
        con.execute("SET memory_limit = '128MB'")
        con.execute("SET threads = 1")
        con.execute("SET temp_directory = ''")
        return con

    def spilling_tight_connect() -> duckdb.DuckDBPyConnection:
        con = duck.connect()
        con.execute("SET memory_limit = '128MB'")
        con.execute("SET threads = 1")
        con.execute("SET temp_directory = ?", [str(spill)])
        con.execute("SET max_temp_directory_size = '512MB'")
        return con

    no_spill_pool = DuckPool(no_spill_connect, 1)
    spilling_pool = DuckPool(spilling_tight_connect, 1)
    engine = thread_safe_engine()
    store = ExportJobStore(engine, AuditLog(clock), clock)
    failed_job = requested(store, types=["meter_values"])
    objects = LocalExportObjects(tmp_path / "written-exports")
    try:
        failed_summary = run_pending(
            store,
            no_spill_pool,
            many_readings,
            objects,
            clock=clock,
            settle_seconds=0,
            retention_days=7,
            max_jobs=1,
        )
        assert failed_summary == RunSummary(claimed=1, succeeded=0, failed=1)
        failed_done = store.get(failed_job.id, HOLDER_A)
        assert failed_done is not None
        assert failed_done.error == f"ExportTooLarge: {TOO_LARGE}"

        job = requested(store, types=["meter_values"])
        beat_seen = threading.Event()
        stopped_seen = threading.Event()
        beat_calls = 0
        real_heartbeat = store.heartbeat

        def observe_heartbeat(claimed: ExportJob) -> bool:
            nonlocal beat_calls
            beat_calls += 1
            if beat_calls == 1:
                raise OperationalError("SELECT 1", {}, Exception("transient db blip"))
            if beat_calls == 2:
                ok = real_heartbeat(claimed)
                if ok:
                    beat_seen.set()
                return ok
            stopped_seen.set()
            return False

        store.heartbeat = observe_heartbeat  # type: ignore[method-assign]
        assert HEARTBEAT_INTERVAL_S == 60
        with capture_logs() as logs:
            summary = run_pending(
                store,
                spilling_pool,
                many_readings,
                objects,
                clock=clock,
                settle_seconds=0,
                retention_days=7,
                max_jobs=1,
                heartbeat_interval_s=0.005,
            )
        done = store.get(job.id, HOLDER_A)
    finally:
        no_spill_pool.close()
        spilling_pool.close()
        engine.dispose()

    assert summary == RunSummary(claimed=1, succeeded=1, failed=0)
    assert beat_seen.is_set()
    assert stopped_seen.is_set()
    assert any(entry["event"] == "export_heartbeat_failed" for entry in logs)
    assert done is not None
    assert done.status == "succeeded"
    assert done.manifest is not None
    assert done.manifest["types"]["meter_values"]["rows"] == MANY_READINGS
