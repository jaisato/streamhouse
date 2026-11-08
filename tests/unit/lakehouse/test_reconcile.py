"""The manifest-Silver reconciler over a Parquet manifest and small local Delta tables."""

from __future__ import annotations

import json
import secrets
import subprocess
import sys
from collections.abc import Callable, Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import SparkSession
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.config import S3Settings
from streamhouse.contracts.enums import EventType
from streamhouse.contracts.events import new_event_id
from streamhouse.lakehouse import duck
from streamhouse.lakehouse import reconcile as reconcile_module
from streamhouse.lakehouse.reconcile import Reconciliation, reconcile
from streamhouse.lakehouse.specs import SILVER_BY_TYPE, SILVER_QUARANTINE, TableSpec
from streamhouse.lakehouse.tables import ensure_table
from streamhouse.producer.faults import FaultKind

RUN = "run-1"
T0 = datetime(2026, 11, 6, 10, 0, tzinfo=UTC)
MV = EventType.MeterValues.value
HB = EventType.Heartbeat.value
SPECS: dict[str, TableSpec] = {
    MV: SILVER_BY_TYPE[EventType.MeterValues],
    HB: SILVER_BY_TYPE[EventType.Heartbeat],
}
MANIFEST_SCHEMA = pa.schema(
    [
        ("run_id", pa.string()),
        ("event_id", pa.string()),
        ("event_type", pa.string()),
        ("topic", pa.string()),
        ("fault", pa.string()),
        ("delivered", pa.bool_()),
        ("emitted_at", pa.timestamp("us", tz="UTC")),
    ]
)


def eid(at: datetime | None = None) -> str:
    return str(new_event_id(at or T0))


def entry(
    event_id: str | None,
    event_type: str | None = MV,
    fault: FaultKind = FaultKind.NONE,
    *,
    delivered: bool = True,
    emitted_at: datetime = T0,
) -> dict[str, Any]:
    return {
        "run_id": RUN,
        "event_id": event_id,
        "event_type": event_type,
        "topic": "charging.events",
        "fault": fault.value,
        "delivered": delivered,
        "emitted_at": emitted_at,
    }


def write_manifest(base: Path, rows: list[dict[str, Any]], run_id: str = RUN) -> None:
    folder = base / run_id
    folder.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pylist(rows, schema=MANIFEST_SCHEMA), folder / "part-00000.parquet"
    )


def append(spark: SparkSession, uri: str, rows: list[dict[str, Any]]) -> None:
    """Append rows (dicts by column name; the rest is null) to the Delta table at ``uri``."""
    schema = spark.read.format("delta").load(uri).schema
    defaults = {"event_date": date(2026, 11, 6), "ingest_date": date(2026, 11, 6)}
    tuples = [
        tuple(row.get(field.name, defaults.get(field.name)) for field in schema.fields)
        for row in rows
    ]
    spark.createDataFrame(tuples, schema=schema).write.format("delta").mode("append").save(uri)


def headers(producer: str) -> list[dict[str, str]]:
    return [{"key": "schema_version", "value": "1"}, {"key": "producer_id", "value": producer}]


def rejected(
    producer: str,
    kafka_timestamp: datetime | None = T0,
    quarantined_at: datetime | None = T0,
) -> dict[str, Any]:
    """A quarantine row of ``producer``: by default sent to Kafka at ``T0``, when the manifest's
    entries are emitted."""
    return {
        "headers": headers(producer),
        "quarantined_at": quarantined_at,
        "kafka_timestamp": kafka_timestamp,
    }


@pytest.fixture
def lakehouse(spark: SparkSession, tmp_path: Path) -> Callable[..., dict[str, str]]:
    """Build the manifest and the tables of a scenario; returns the URIs for ``reconcile``."""

    def build(
        manifest: list[dict[str, Any]],
        silver: dict[str, list[str]],
        quarantine: list[list[dict[str, str]] | dict[str, Any]] | None = None,
    ) -> dict[str, str]:
        """``quarantine`` holds header lists (a row quarantined at ``T0``) or :func:`rejected`."""
        write_manifest(tmp_path / "manifest", manifest)
        uris = {name: str(tmp_path / spec.name) for name, spec in SPECS.items()}
        uris["quarantine"] = str(tmp_path / SILVER_QUARANTINE.name)
        for name, spec in SPECS.items():
            ensure_table(spark, uris[name], spec)
            if silver.get(name):
                append(spark, uris[name], [{"event_id": i} for i in silver[name]])
        ensure_table(spark, uris["quarantine"], SILVER_QUARANTINE)
        if quarantine:
            rows = [
                {
                    "topic": "charging.events",
                    "offset": n,
                    "reason": "INVALID_JSON",
                    **(row if isinstance(row, dict) else {"headers": row, "kafka_timestamp": T0}),
                }
                for n, row in enumerate(quarantine)
            ]
            append(spark, uris["quarantine"], rows)
        return uris

    return build


@pytest.fixture
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    connection = duck.connect()
    try:
        yield connection
    finally:
        connection.close()


def run(con: duckdb.DuckDBPyConnection, tmp_path: Path, uris: dict[str, str], **kw: Any):  # type: ignore[no-untyped-def]
    return reconcile(con, str(tmp_path / "manifest"), RUN, uris, **kw)


def test_a_perfect_run_is_ok(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    a, b, c = eid(), eid(), eid()
    manifest = [
        entry(a),
        entry(b),
        entry(b, fault=FaultKind.DUPLICATE),  # a copy shares the id: one expected event
        entry(c, HB),
        entry(eid(), fault=FaultKind.NONE, delivered=False),  # never confirmed: not expected
        entry(None, None, FaultKind.MALFORMED),
        entry(eid(), MV, FaultKind.MALFORMED),
    ]
    uris = lakehouse(manifest, {MV: [a, b], HB: [c]}, [headers("test"), headers("test")])

    result = run(con, tmp_path, uris, producer_id="test")

    assert result.ok
    assert result.run_id == RUN
    assert result.expected_by_type == {MV: 2, HB: 1}
    assert result.found_by_type == {MV: 2, HB: 1}
    assert (result.missing, result.duplicated, result.pending_late) == ([], [], 0)
    assert (result.quarantined_expected, result.quarantined_found) == (2, 2)


def test_a_row_less_in_silver_is_missing(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    a, b, c = eid(), eid(), eid()
    uris = lakehouse([entry(a), entry(b), entry(c, HB)], {MV: [a], HB: [c]})

    result = run(con, tmp_path, uris)

    assert not result.ok
    assert result.missing == [b]
    assert result.found_by_type == {MV: 1, HB: 1}
    assert result.expected_by_type == {MV: 2, HB: 1}


def test_a_repeated_row_is_duplicated_and_still_counts_once(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    a, b = eid(), eid()
    uris = lakehouse([entry(a), entry(b)], {MV: [a, b, b]})

    result = run(con, tmp_path, uris)

    assert not result.ok
    assert result.duplicated == [b]
    assert result.missing == []
    assert result.found_by_type == {MV: 2, HB: 0}


def test_rows_of_other_runs_in_silver_are_not_counted(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    a, stranger = eid(), eid()
    uris = lakehouse([entry(a)], {MV: [a, stranger, stranger]})

    result = run(con, tmp_path, uris)

    assert result.ok
    assert result.found_by_type == {MV: 1, HB: 0}
    assert result.duplicated == []


def test_a_malformed_record_absent_from_the_quarantine_fails_the_run(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    a = eid()
    manifest = [
        entry(a),
        entry(None, None, FaultKind.MALFORMED),
        entry(None, None, FaultKind.MALFORMED),
    ]
    uris = lakehouse(manifest, {MV: [a]}, [headers("test")])

    result = run(con, tmp_path, uris)

    assert not result.ok
    assert (result.quarantined_expected, result.quarantined_found) == (2, 1)
    assert result.missing == []


def test_a_late_event_without_backfill_is_pending_and_does_not_fail(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    old, late = eid(T0), eid(T0 + timedelta(hours=2))
    uris = lakehouse([entry(old), entry(late)], {MV: [old]})
    cutoff = T0 + timedelta(hours=1)

    without = run(con, tmp_path, uris)
    with_cutoff = run(con, tmp_path, uris, late_cutoff=cutoff)

    assert (without.ok, without.missing, without.pending_late) == (False, [late], 0)
    assert with_cutoff.ok
    assert with_cutoff.missing == []
    assert (with_cutoff.pending_late, with_cutoff.pending_late_ids) == (1, [late])
    assert with_cutoff.late_cutoff == cutoff


def test_an_old_event_that_is_absent_stays_missing_even_with_a_cutoff(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    old, late = eid(T0), eid(T0 + timedelta(hours=2))
    uris = lakehouse([entry(old), entry(late)], {})

    result = run(con, tmp_path, uris, late_cutoff=T0 + timedelta(hours=1))

    assert not result.ok
    assert result.missing == [old]
    assert result.pending_late_ids == [late]


def test_the_cutoff_is_inclusive_and_a_naive_one_is_utc(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    at = eid(T0)
    uris = lakehouse([entry(at)], {})

    exactly = run(con, tmp_path, uris, late_cutoff=T0)
    naive = run(con, tmp_path, uris, late_cutoff=T0.replace(tzinfo=None))
    after = run(con, tmp_path, uris, late_cutoff=T0 + timedelta(milliseconds=1))

    assert exactly.pending_late == naive.pending_late == 1
    assert after.missing == [at]


def test_the_producer_id_filters_the_quarantine_by_header(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    manifest = [entry(None, None, FaultKind.MALFORMED), entry(None, None, FaultKind.MALFORMED)]
    uris = lakehouse(manifest, {}, [headers("test"), headers("test"), headers("other")])

    mine = run(con, tmp_path, uris, producer_id="test")
    everyone = run(con, tmp_path, uris)

    assert (mine.quarantined_found, mine.ok) == (2, True)
    assert (everyone.quarantined_found, everyone.ok) == (3, False)


def test_two_runs_of_one_producer_each_count_only_their_own_quarantine_rows(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    """Every simulator run shares one producer id: the emission window tells them apart, even when
    the second run starts a minute after the first ends and Silver quarantines both later."""
    end = T0 + timedelta(minutes=6)
    later = end + timedelta(minutes=1)
    quarantined = later + timedelta(minutes=30)
    quarantine: list[list[dict[str, str]] | dict[str, Any]] = [
        rejected("sim", T0 + timedelta(minutes=5), quarantined),
        rejected("sim", later, quarantined),
        rejected("sim", later + timedelta(minutes=2), quarantined),
    ]
    first = [
        entry(None, None, FaultKind.MALFORMED, emitted_at=T0),
        entry(eid(), emitted_at=end),
    ]
    uris = lakehouse(first, {}, quarantine)
    second = entry(None, None, FaultKind.MALFORMED, emitted_at=later)
    second_last = entry(None, None, FaultKind.MALFORMED, emitted_at=later + timedelta(minutes=2))
    write_manifest(tmp_path / "manifest", [second, second_last], run_id="run-2")

    first_run = run(con, tmp_path, uris, producer_id="sim")
    second_run = reconcile(con, str(tmp_path / "manifest"), "run-2", uris, producer_id="sim")

    assert (first_run.quarantined_expected, first_run.quarantined_found) == (1, 1)
    assert (second_run.quarantined_expected, second_run.quarantined_found) == (2, 2)
    assert second_run.ok


def test_the_window_is_the_emissions_rounded_outward_to_the_millisecond(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    """Kafka timestamps are milliseconds: the first emission is floored and the last one ceiled,
    so the producer's truncated stamps are always inside."""
    us, ms = timedelta(microseconds=1), timedelta(milliseconds=1)
    first = T0 + 400 * us
    last = T0 + timedelta(minutes=10) + 600 * us
    manifest = [
        entry(None, None, FaultKind.MALFORMED, emitted_at=first),
        entry(None, None, FaultKind.MALFORMED, emitted_at=last),
    ]
    floor_ms, ceil_ms = T0, T0 + timedelta(minutes=10) + ms
    quarantine: list[list[dict[str, str]] | dict[str, Any]] = [
        rejected("sim", floor_ms),  # exactly the lower bound: in
        rejected("sim", ceil_ms),  # exactly the upper bound: in
        rejected("sim", floor_ms - ms),  # 1 ms before: another run's
        rejected("sim", ceil_ms + ms),  # 1 ms after: another run's
        rejected("sim", floor_ms - ms, quarantined_at=first),  # quarantined in it: irrelevant
        rejected("sim", None),  # no Kafka timestamp: never counted for a run
    ]
    uris = lakehouse(manifest, {}, quarantine)

    result = run(con, tmp_path, uris, producer_id="sim")

    assert (result.quarantined_expected, result.quarantined_found, result.ok) == (2, 2, True)


def test_a_producer_backfill_run_is_found_by_the_kafka_timestamp_of_its_rejects(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    """A backfill emits in the past and Silver quarantines now: the Kafka timestamp, which the
    producer stamps with the emission time in milliseconds, still falls in the run's window."""
    past = T0 - timedelta(days=3)
    first = past + timedelta(microseconds=400)  # the Kafka timestamp truncates it to ``past``
    last = past + timedelta(minutes=3)
    manifest = [
        entry(None, None, FaultKind.MALFORMED, emitted_at=first),
        entry(None, None, FaultKind.MALFORMED, emitted_at=last),
    ]
    quarantine: list[list[dict[str, str]] | dict[str, Any]] = [
        rejected("sim", past, quarantined_at=T0),  # quarantined now, emitted at the first instant
        rejected("sim", last, quarantined_at=T0),  # the last instant
        rejected("sim", last + timedelta(milliseconds=1), quarantined_at=T0),  # after the run
        rejected("sim", past - timedelta(days=2), quarantined_at=T0),  # an older backfill's
    ]
    uris = lakehouse(manifest, {}, quarantine)

    result = run(con, tmp_path, uris, producer_id="sim")

    assert (result.quarantined_expected, result.quarantined_found, result.ok) == (2, 2, True)


def test_without_a_producer_id_the_window_does_not_apply(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    """An isolated run: every quarantine row is its own, whatever its time."""
    manifest = [entry(None, None, FaultKind.MALFORMED), entry(None, None, FaultKind.MALFORMED)]
    far = T0 + timedelta(days=3)
    uris = lakehouse(manifest, {}, [rejected("sim", far), rejected("sim", None, None)])

    result = run(con, tmp_path, uris)

    assert (result.quarantined_found, result.ok) == (2, True)


def test_a_manifest_with_an_event_type_without_a_table_is_refused(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    uris = lakehouse([entry(eid(), EventType.SessionEnded.value)], {})

    with pytest.raises(ValueError, match="SessionEnded"):
        run(con, tmp_path, uris)


def test_a_run_without_manifest_raises_instead_of_reporting_zero(
    lakehouse: Callable[..., dict[str, str]], con: duckdb.DuckDBPyConnection, tmp_path: Path
) -> None:
    uris = lakehouse([entry(eid())], {})

    with pytest.raises(duckdb.IOException):
        reconcile(con, str(tmp_path / "manifest"), "no-such-run", uris)


def test_the_result_serialises_to_json_and_renders_for_people() -> None:
    late = eid(T0)
    result = Reconciliation(
        run_id=RUN,
        expected_by_type={MV: 3},
        found_by_type={MV: 1},
        missing=["m1"],
        duplicated=["d1"],
        quarantined_expected=2,
        quarantined_found=2,
        pending_late=1,
        pending_late_ids=[late],
        late_cutoff=T0,
    )

    data = json.loads(json.dumps(result.to_dict()))

    assert data == {
        "run_id": RUN,
        "ok": False,
        "expected_by_type": {MV: 3},
        "found_by_type": {MV: 1},
        "missing": ["m1"],
        "duplicated": ["d1"],
        "quarantined_expected": 2,
        "quarantined_found": 2,
        "pending_late": 1,
        "pending_late_ids": [late],
        "late_cutoff": T0.isoformat(),
    }
    text = "\n".join(result.render())
    assert "FAILED" in text
    assert "missing: 1" in text
    assert "m1" in text
    assert "pending late: 1" in text
    assert Reconciliation(RUN, {}, {}, [], [], 0, 0, 0, [], None).to_dict()["late_cutoff"] is None
    assert "OK" in Reconciliation(RUN, {}, {}, [], [], 0, 0, 0, [], None).render()[0]


def test_render_truncates_long_id_lists() -> None:
    ids = [f"id-{n}" for n in range(30)]
    result = Reconciliation(RUN, {}, {}, ids, [], 0, 0, 0, [], None)

    text = "\n".join(result.render())

    assert "missing: 30" in text
    assert "id-0" in text
    assert "id-29" not in text
    assert "20 more" in text


# --- the CLI --------------------------------------------------------------------------------


class FakeConnection:
    closed = False

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def cli(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The command with its environment and DuckDB faked; ``seen`` records what it passed."""
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", secrets.token_hex(8))
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secrets.token_hex(16))
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PEPPER", secrets.token_hex(16))
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PRODUCER_ID", "chaos-1")
    state: dict[str, Any] = {"seen": {}, "connection": FakeConnection(), "result": None}

    def fake_connect(s3: S3Settings | None = None) -> FakeConnection:
        state["seen"]["s3"] = s3
        return state["connection"]  # type: ignore[no-any-return]

    def fake_reconcile(con: object, manifest_uri: str, run_id: str, uris: Any, **kw: Any) -> Any:
        state["seen"].update(manifest=manifest_uri, run_id=run_id, uris=dict(uris), **kw)
        if isinstance(state["result"], Exception):
            raise state["result"]
        return state["result"]

    monkeypatch.setattr(duck, "connect", fake_connect)
    monkeypatch.setattr(reconcile_module, "reconcile", fake_reconcile)
    state["result"] = Reconciliation(RUN, {MV: 1}, {MV: 1}, [], [], 0, 0, 0, [], None)
    return state


def test_the_command_defaults_and_exits_0_when_ok(cli: dict[str, Any]) -> None:
    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN])

    assert result.exit_code == 0, result.output
    seen = cli["seen"]
    assert seen["manifest"] == "s3://lakehouse/manifests"
    assert seen["run_id"] == RUN
    assert seen["producer_id"] == "chaos-1"
    assert seen["late_cutoff"] is None
    assert set(seen["uris"]) == {*(t.value for t in EventType), "quarantine"}
    assert seen["uris"]["MeterValues"] == "s3a://lakehouse/silver/meter_values"
    assert seen["uris"]["quarantine"] == "s3a://lakehouse/silver/quarantine"
    assert seen["s3"].lakehouse_bucket == "lakehouse"
    assert cli["connection"].closed
    assert "OK" in result.stdout


def test_the_command_runs_without_the_control_token(
    cli: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Airflow's reconcile container never gets the driver's token; the command never uses it."""
    monkeypatch.delenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_BUCKET", "other")

    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN])

    assert result.exit_code == 0, result.output
    assert cli["seen"]["uris"]["quarantine"] == "s3a://other/silver/quarantine"


def test_an_invalid_streaming_variable_still_names_it(
    cli: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN")
    monkeypatch.setenv("STREAMHOUSE_STREAMING_TRIGGER_SECONDS", "0")

    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN])

    assert result.exit_code == 1
    assert "STREAMHOUSE_STREAMING_TRIGGER_SECONDS" in result.stderr
    assert "STREAMHOUSE_STREAMING_CONTROL_TOKEN" not in result.stderr


def test_the_options_override_the_defaults(cli: dict[str, Any]) -> None:
    result = CliRunner().invoke(
        app,
        [
            "lakehouse", "reconcile", "--run-id", RUN, "--manifest", "/data/manifest",
            "--late-cutoff", "2026-11-06T10:00:00+02:00", "--producer-id", "test",
        ],
    )  # fmt: skip

    assert result.exit_code == 0, result.output
    assert cli["seen"]["manifest"] == "/data/manifest"
    assert cli["seen"]["producer_id"] == "test"
    assert cli["seen"]["late_cutoff"] == datetime(2026, 11, 6, 8, 0, tzinfo=UTC)


def test_a_late_cutoff_without_offset_is_read_as_utc(cli: dict[str, Any]) -> None:
    CliRunner().invoke(
        app, ["lakehouse", "reconcile", "--run-id", RUN, "--late-cutoff", "2026-11-06T10:00:00"]
    )

    assert cli["seen"]["late_cutoff"] == datetime(2026, 11, 6, 10, 0, tzinfo=UTC)


def test_a_late_cutoff_in_epoch_milliseconds_is_accepted(cli: dict[str, Any]) -> None:
    """The backfill answers ``silver_watermark_ms``: it can be passed as it comes."""
    millis = int(datetime(2026, 11, 6, 10, 0, 0, 123000, tzinfo=UTC).timestamp() * 1000)

    result = CliRunner().invoke(
        app, ["lakehouse", "reconcile", "--run-id", RUN, "--late-cutoff", str(millis)]
    )

    assert result.exit_code == 0, result.output
    assert cli["seen"]["late_cutoff"] == datetime(2026, 11, 6, 10, 0, 0, 123000, tzinfo=UTC)


@pytest.mark.parametrize("value", ["-5", "1.5e12", "99999999999999999999"])
def test_a_late_cutoff_that_is_neither_iso_nor_milliseconds_is_a_usage_error(
    cli: dict[str, Any], value: str
) -> None:
    result = CliRunner().invoke(
        app, ["lakehouse", "reconcile", "--run-id", RUN, "--late-cutoff", value]
    )

    assert result.exit_code == 2
    assert cli["seen"] == {}


def test_an_invalid_late_cutoff_is_a_usage_error(cli: dict[str, Any]) -> None:
    result = CliRunner().invoke(
        app, ["lakehouse", "reconcile", "--run-id", RUN, "--late-cutoff", "yesterday"]
    )

    assert result.exit_code == 2
    assert cli["seen"] == {}


def test_without_the_producer_settings_the_quarantine_is_not_filtered(
    cli: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("STREAMHOUSE_PRODUCER_PEPPER")

    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN])

    assert result.exit_code == 0, result.output
    assert cli["seen"]["producer_id"] is None
    assert "no producer_id: counting every quarantine row" in result.stderr


def test_a_producer_id_leaves_no_note_on_stderr(cli: dict[str, Any]) -> None:
    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN])

    assert result.exit_code == 0, result.output
    assert "producer_id" not in result.stderr


def test_the_command_exits_1_and_lists_the_ids_when_the_run_is_not_ok(cli: dict[str, Any]) -> None:
    cli["result"] = Reconciliation(RUN, {MV: 2}, {MV: 1}, ["lost-id"], [], 0, 0, 0, [], None)

    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN])

    assert result.exit_code == 1
    assert "FAILED" in result.stdout
    assert "lost-id" in result.stdout


def test_pending_late_warns_on_stderr_and_keeps_exit_0(cli: dict[str, Any]) -> None:
    cli["result"] = Reconciliation(RUN, {MV: 2}, {MV: 1}, [], [], 0, 0, 1, ["late"], T0)

    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN])

    assert result.exit_code == 0, result.output
    assert "warning: 1 expected event(s) are newer than the late cutoff" in result.stderr


def test_json_prints_only_the_document(cli: dict[str, Any]) -> None:
    cli["result"] = Reconciliation(RUN, {MV: 2}, {MV: 1}, ["x"], [], 0, 0, 0, [], None)

    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN, "--json"])

    assert result.exit_code == 1
    assert json.loads(result.stdout) == cli["result"].to_dict()


def test_the_command_reports_duckdb_and_store_failures_without_a_traceback(
    cli: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    cli["result"] = duckdb.IOException("No files found that match the pattern")

    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN])

    assert result.exit_code == 1
    assert "lakehouse reconcile failed: No files found" in result.stderr
    assert "Traceback" not in result.output
    assert cli["connection"].closed


def test_the_command_reports_a_store_that_cannot_be_set_up(
    cli: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(_s3: object = None) -> object:
        raise RuntimeError("DuckDB could not be set up for s3.example:9000")

    monkeypatch.setattr(duck, "connect", broken)

    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN])

    assert result.exit_code == 1
    assert "lakehouse reconcile failed: DuckDB could not be set up" in result.stderr


def test_the_command_without_settings_names_the_missing_variables(
    cli: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("STREAMHOUSE_S3_ACCESS_KEY")

    result = CliRunner().invoke(app, ["lakehouse", "reconcile", "--run-id", RUN])

    assert result.exit_code == 1
    assert "STREAMHOUSE_S3_ACCESS_KEY" in result.stderr


def test_the_command_requires_a_run_id() -> None:
    assert CliRunner().invoke(app, ["lakehouse", "reconcile"]).exit_code == 2


def test_the_reconciler_imports_without_the_producer_extra() -> None:
    """The Spark image has DuckDB but not PyYAML (the ``producer`` extra): ``make chaos`` runs the
    reconciler there."""
    code = (
        "import sys; sys.modules['yaml'] = None\n"
        "import streamhouse.lakehouse.reconcile, streamhouse.lakehouse.cli\n"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)

    assert done.returncode == 0, done.stderr


def test_the_reconciler_does_not_import_the_producer_package() -> None:
    """The fault name it filters on lives in the contracts, not in the simulator."""
    code = (
        "import sys\n"
        "import streamhouse.lakehouse.reconcile\n"
        "print(sorted(m for m in sys.modules if m.startswith('streamhouse.producer')))\n"
    )
    done = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=False)

    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "[]"


def test_the_contract_fault_name_is_the_one_the_producer_writes() -> None:
    from streamhouse.contracts.enums import MALFORMED_FAULT
    from streamhouse.producer.faults import FaultKind

    assert FaultKind.MALFORMED.value == MALFORMED_FAULT
