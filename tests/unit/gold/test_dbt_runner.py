"""``streamhouse gold build``: dbt's environment, its arguments and a real build of staging.

A fake ``dbtRunner`` records what it would run and the environment it saw; the last tests run
dbt for real on the ``ci`` target, over ``tests/fixtures/lakehouse``. A scripted clock checks that a
system clock stepping back while dbt parses neither breaks the build nor goes unnoticed.
"""

from __future__ import annotations

import json
import logging
import os
import secrets
import shutil
import signal
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any, ClassVar

import pytest
import yaml
from dbt.parser.manifest import ManifestLoader
from pydantic import SecretStr
from structlog.testing import capture_logs
from typer.testing import CliRunner

from streamhouse.cli import app
from streamhouse.config import S3Settings
from streamhouse.gold import cli as gold_cli
from streamhouse.gold import dbt_runner

ROOT = Path(__file__).resolve().parents[3]
PROJECT = ROOT / "dbt"
FIXTURES = ROOT / "tests" / "fixtures" / "lakehouse"
STAGING = (
    "stg_charging_sessions",
    "stg_cp_metrics_1m",
    "stg_charge_points",
    "stg_sites",
    "stg_tariffs",
)

runner = CliRunner()


def _s3(endpoint: str = "http://objectstore:8333") -> S3Settings:
    return S3Settings(
        endpoint=endpoint,
        access_key=SecretStr(secrets.token_hex(10)),
        secret_key=SecretStr(secrets.token_hex(20)),
        region="eu-south-2",
    )


# --- the environment dbt reads ---------------------------------------------------------------


def test_the_environment_derives_the_endpoint_and_ssl_like_the_duckdb_secret() -> None:
    s3 = _s3()

    environ = dbt_runner.dbt_environment(
        s3, "s3://lakehouse", "s3://streaming", "s3://lakehouse/gold", "/app/duckdb-extensions"
    )

    assert environ == {
        "STREAMHOUSE_DBT_LAKEHOUSE_URI": "s3://lakehouse",
        "STREAMHOUSE_DBT_AGGREGATES_URI": "s3://streaming",
        "STREAMHOUSE_DBT_REFERENCE_PREFIX": "reference",
        "STREAMHOUSE_DBT_EXTERNAL_ROOT": "s3://lakehouse/gold",
        "STREAMHOUSE_DBT_EXTENSION_DIRECTORY": "/app/duckdb-extensions",
        "STREAMHOUSE_DBT_S3_ENDPOINT": "objectstore:8333",
        "STREAMHOUSE_DBT_S3_USE_SSL": "false",
        "STREAMHOUSE_DBT_S3_REGION": "eu-south-2",
        "DBT_ENV_SECRET_STREAMHOUSE_S3_KEY_ID": s3.access_key.get_secret_value(),
        "DBT_ENV_SECRET_STREAMHOUSE_S3_SECRET": s3.secret_key.get_secret_value(),
    }


def test_every_credential_goes_in_a_variable_dbt_scrubs() -> None:
    """dbt removes the values of ``DBT_ENV_SECRET_*`` variables from its logs and errors."""
    s3 = _s3()
    credentials = {s3.access_key.get_secret_value(), s3.secret_key.get_secret_value()}

    environ = dbt_runner.dbt_environment(
        s3, "s3://lakehouse", "s3://lakehouse", "s3://lakehouse/gold", ""
    )

    carrying = {name for name, value in environ.items() if value in credentials}
    assert len(carrying) == 2
    assert all(name.startswith(dbt_runner.SECRET_PREFIX) for name in carrying)
    assert dbt_runner.SECRET_PREFIX == "DBT_ENV_SECRET_"
    profiles = (PROJECT / "profiles.yml").read_text()
    for name in carrying:
        assert f"env_var('{name}')" in profiles


def test_the_prod_profile_bounds_duckdb_memory_threads_and_spill_for_task_containers() -> None:
    """Task containers run without swap under 1 536 MiB: DuckDB must not size itself from host RAM
    or host CPU count, nor run two delta_scan Rust readers concurrently."""
    parsed = yaml.safe_load((PROJECT / "profiles.yml").read_text())
    prod = parsed["streamhouse"]["outputs"]["prod"]

    assert prod["threads"] == 1
    cfg = prod["config_options"]
    assert cfg["memory_limit"] == "768MB"
    assert cfg["threads"] == 2
    assert cfg["temp_directory"] == "/tmp/streamhouse_gold_spill"  # noqa: S108 - container scratch
    assert cfg["allocator_background_threads"] is True
    assert cfg["preserve_insertion_order"] is False
    settings = prod["settings"]
    assert settings["s3_uploader_max_filesize"] == "20GB"
    assert settings["s3_uploader_thread_limit"] == 2


def test_the_reference_prefix_is_passed_to_the_sources() -> None:
    environ = dbt_runner.dbt_environment(
        None, "/fixtures", "/fixtures", "/out/gold", "", reference_prefix="ref-2"
    )

    assert environ["STREAMHOUSE_DBT_REFERENCE_PREFIX"] == "ref-2"
    sources = (PROJECT / "models" / "staging" / "_sources.yml").read_text()
    assert "{{ env_var('STREAMHOUSE_DBT_REFERENCE_PREFIX', 'reference') }}/{name}" in sources


def test_an_https_endpoint_turns_ssl_on() -> None:
    environ = dbt_runner.dbt_environment(
        _s3("https://store.example.test"),
        "s3://lakehouse",
        "s3://lakehouse",
        "s3://lakehouse/gold",
        "",
    )

    assert environ["STREAMHOUSE_DBT_S3_ENDPOINT"] == "store.example.test"
    assert environ["STREAMHOUSE_DBT_S3_USE_SSL"] == "true"


def test_without_s3_there_are_no_credentials() -> None:
    environ = dbt_runner.dbt_environment(None, "/fixtures", "/fixtures", "/out/gold", "")

    assert environ == {
        "STREAMHOUSE_DBT_LAKEHOUSE_URI": "/fixtures",
        "STREAMHOUSE_DBT_AGGREGATES_URI": "/fixtures",
        "STREAMHOUSE_DBT_REFERENCE_PREFIX": "reference",
        "STREAMHOUSE_DBT_EXTERNAL_ROOT": "/out/gold",
        "STREAMHOUSE_DBT_EXTENSION_DIRECTORY": "",
    }


# --- build_gold with a fake dbtRunner --------------------------------------------------------


@dataclass
class FakeResult:
    success: bool
    exception: BaseException | None = None
    result: Any = None


class FakeRunner:
    """Records each invocation and the variables of the profiles and sources it saw."""

    calls: ClassVar[list[tuple[list[str], dict[str, str]]]] = []
    success: ClassVar[bool] = True
    raises: ClassVar[BaseException | None] = None
    # dbt reports a failed model or test with success False and no exception.
    exception: ClassVar[BaseException | None] = RuntimeError("x")

    def invoke(self, args: list[str]) -> FakeResult:
        seen = {
            k: v
            for k, v in os.environ.items()
            if k.startswith(("STREAMHOUSE_DBT_", dbt_runner.SECRET_PREFIX))
        }
        FakeRunner.calls.append((list(args), seen))
        if FakeRunner.raises is not None:
            raise FakeRunner.raises
        return FakeResult(FakeRunner.success, None if FakeRunner.success else FakeRunner.exception)


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> type[FakeRunner]:
    FakeRunner.calls = []
    FakeRunner.success = True
    FakeRunner.raises = None
    FakeRunner.exception = RuntimeError("x")
    monkeypatch.setattr(dbt_runner, "dbtRunner", FakeRunner)
    monkeypatch.delenv("DBT_TARGET_PATH", raising=False)
    monkeypatch.delenv("DBT_LOG_PATH", raising=False)
    return FakeRunner


def test_build_runs_dbt_build_on_the_target_with_the_project_profiles(
    fake: type[FakeRunner], tmp_path: Path
) -> None:
    code = dbt_runner.build_gold(target="ci", project_dir=tmp_path, environ={})

    assert code == 0
    [(args, _)] = fake.calls
    assert args == [
        "build",
        "--target",
        "ci",
        "--project-dir",
        str(tmp_path),
        "--profiles-dir",
        str(tmp_path),
        "--target-path",
        str(tmp_path / "target"),
        "--log-path",
        str(tmp_path / "logs"),
    ]


def test_build_passes_the_selection_and_the_image_paths(
    fake: type[FakeRunner], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DBT_TARGET_PATH", "/tmp/dbt/target")  # noqa: S108 - the image's tmpfs
    monkeypatch.setenv("DBT_LOG_PATH", "/tmp/dbt/logs")  # noqa: S108

    dbt_runner.build_gold(target="prod", select="staging+", project_dir=tmp_path, environ={})

    [(args, _)] = fake.calls
    assert args == [
        "build",
        "--target",
        "prod",
        "--project-dir",
        str(tmp_path),
        "--profiles-dir",
        str(tmp_path),
        "--target-path",
        "/tmp/dbt/target",  # noqa: S108
        "--log-path",
        "/tmp/dbt/logs",  # noqa: S108
        "--select",
        "staging+",
    ]


def test_the_environment_is_applied_only_during_the_call(
    fake: type[FakeRunner], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_DBT_EXTERNAL_ROOT", "before")
    environ = dbt_runner.dbt_environment(
        _s3(), "s3://lakehouse", "s3://lakehouse", "s3://lakehouse/gold", ""
    )
    outside = dict(os.environ)

    dbt_runner.build_gold(target="prod", project_dir=tmp_path, environ=environ)

    [(_, seen)] = fake.calls
    assert seen == environ
    assert dict(os.environ) == outside


def test_the_environment_is_restored_when_dbt_raises(
    fake: type[FakeRunner], tmp_path: Path
) -> None:
    fake.raises = KeyboardInterrupt()
    outside = dict(os.environ)

    with pytest.raises(KeyboardInterrupt):
        dbt_runner.build_gold(
            target="ci", project_dir=tmp_path, environ={"STREAMHOUSE_DBT_LAKEHOUSE_URI": "/x"}
        )

    assert dict(os.environ) == outside


class TerminatedRunner:
    """Gets a SIGTERM in the middle of the build and, like dbtRunner, returns what it raised."""

    def invoke(self, args: list[str]) -> FakeResult:
        # Without the helper the SIGTERM below would kill pytest: check before sending it.
        assert signal.getsignal(signal.SIGTERM) is signal.default_int_handler
        try:
            os.kill(os.getpid(), signal.SIGTERM)
            for _ in range(100):  # the handler runs between bytecodes, well before this ends
                time.sleep(0.01)
        except BaseException as exc:  # dbtRunner.invoke catches BaseException too
            return FakeResult(False, exc)
        return FakeResult(True)


def test_a_sigterm_stops_the_build_like_ctrl_c_and_the_handler_is_restored(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The task container runs `streamhouse` as PID 1, which ignores a SIGTERM it does not handle:
    # `docker stop` (Airflow killing the task) would wait for its grace period. During the build a
    # SIGTERM interrupts dbt like Ctrl+C, so the container exits at once.
    previous = signal.signal(signal.SIGTERM, signal.SIG_DFL)
    monkeypatch.setattr(dbt_runner, "dbtRunner", TerminatedRunner)
    try:
        with capture_logs() as logs:
            code = dbt_runner.build_gold(target="prod", project_dir=tmp_path, environ={})
        handler_after = signal.getsignal(signal.SIGTERM)
    finally:
        signal.signal(signal.SIGTERM, previous)

    assert code == 1
    assert [log["error"] for log in logs] == ["KeyboardInterrupt"]
    assert handler_after is signal.SIG_DFL


def test_a_failed_build_returns_one_and_logs_only_the_error_type(
    fake: type[FakeRunner], tmp_path: Path
) -> None:
    fake.success = False

    with capture_logs() as logs:
        code = dbt_runner.build_gold(target="ci", project_dir=tmp_path, environ={})

    assert code == 1
    assert logs == [
        {
            "event": "gold_build_failed",
            "log_level": "error",
            "target": "ci",
            "error": "RuntimeError",
        }
    ]


def test_failed_nodes_without_an_exception_are_logged_as_such(
    fake: type[FakeRunner], tmp_path: Path
) -> None:
    fake.success = False
    fake.exception = None

    with capture_logs() as logs:
        code = dbt_runner.build_gold(target="prod", project_dir=tmp_path, environ={})

    assert code == 1
    assert [(log["target"], log["error"]) for log in logs] == [("prod", "NodesFailed")]


# --- a wall clock that steps back while dbt runs ----------------------------------------------


class SteppingClock:
    """A ``time.time`` replacement whose reading the test sets by hand."""

    def __init__(self, now: float) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> SteppingClock:
    scripted = SteppingClock(1_000.0)
    monkeypatch.setattr(time, "time", scripted)
    return scripted


def test_inside_the_block_the_clock_never_reads_less_than_it_already_did(
    clock: SteppingClock,
) -> None:
    readings = []
    with dbt_runner._clock_never_goes_back("ci"):
        for now in (1_000.0, 1_001.0, 998.0, 999.0, 1_002.0, 990.0):
            clock.now = now
            readings.append(time.time())

    assert readings == [1_000.0, 1_001.0, 1_001.0, 1_001.0, 1_002.0, 1_002.0]


def test_the_real_clock_is_back_after_the_block_and_after_an_error(clock: SteppingClock) -> None:
    before = time.time

    with dbt_runner._clock_never_goes_back("ci"):
        assert time.time is not before
    assert time.time is before

    with pytest.raises(RuntimeError), dbt_runner._clock_never_goes_back("ci"):
        raise RuntimeError("dbt blew up")
    assert time.time is before
    clock.now = 5.0
    assert time.time() == 5.0


def test_another_thread_sees_a_clock_that_does_not_go_back_and_is_not_blocked(
    clock: SteppingClock,
) -> None:
    seen: list[float] = []
    stepped_back = threading.Event()
    done = threading.Event()

    def reader() -> None:
        seen.append(time.time())
        stepped_back.wait(timeout=10)
        seen.extend(time.time() for _ in range(100))
        done.set()

    thread = threading.Thread(target=reader)
    with dbt_runner._clock_never_goes_back("ci"):
        thread.start()
        while not seen:
            time.sleep(0.001)
        clock.now = 900.0
        stepped_back.set()
        assert done.wait(timeout=10), "the reader was blocked"
        main_reading = time.time()
    thread.join(timeout=10)

    assert seen == [1_000.0] * 101
    assert main_reading == 1_000.0


def test_two_threads_reading_at_once_are_not_a_step_back(monkeypatch: pytest.MonkeyPatch) -> None:
    """A thread that read the clock first and is slower to take its turn holds an older reading than
    the other thread already returned; the clock never went back, so nothing is logged.

    No time limit decides it: the first thread's reading waits until the second is about to take
    the lock. With the reading under the lock the second thread is kept out until the first is
    done, so the first reads the older value first; with the reading outside it the second reads,
    takes the lock and returns first, and the first thread's older reading is taken for a step back.
    """
    first_reading = threading.Event()
    second_taking_the_lock = threading.Event()

    class WatchedLock:
        """A lock that says when the second thread comes for it, just before it asks."""

        def __init__(self) -> None:
            self._lock = threading.Lock()

        def __enter__(self) -> None:
            if threading.current_thread().name == "second":
                second_taking_the_lock.set()
            self._lock.acquire()

        def __exit__(self, *exc: object) -> None:
            self._lock.release()

    def clock() -> float:
        name = threading.current_thread().name
        if name == "first":
            first_reading.set()
            second_taking_the_lock.wait()
            return 1_000.0
        return 1_001.0 if name == "second" else 999.0

    def read(waits_for_the_first: bool) -> None:
        if waits_for_the_first:
            first_reading.wait()
        time.time()

    monkeypatch.setattr(time, "time", clock)
    monkeypatch.setattr(dbt_runner, "threading", SimpleNamespace(Lock=WatchedLock))
    with capture_logs() as logs, dbt_runner._clock_never_goes_back("ci"):
        threads = [
            threading.Thread(target=read, args=(False,), name="first", daemon=True),
            threading.Thread(target=read, args=(True,), name="second", daemon=True),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=30)

    assert not any(thread.is_alive() for thread in threads)
    assert logs == []


def _stepping_runner(clock: SteppingClock, readings: list[float]) -> type[FakeRunner]:
    class SteppingRunner(FakeRunner):
        def invoke(self, args: list[str]) -> FakeResult:
            for now in readings:
                clock.now = now
                time.time()
            return super().invoke(args)

    return SteppingRunner


def test_a_step_back_during_the_build_is_logged_once_with_the_largest(
    fake: type[FakeRunner],
    clock: SteppingClock,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        dbt_runner, "dbtRunner", _stepping_runner(clock, [1_010.0, 1_007.0, 1_003.0])
    )

    with capture_logs() as logs:
        code = dbt_runner.build_gold(target="ci", project_dir=tmp_path, environ={})

    assert code == 0
    assert logs == [
        {
            "event": "gold_build_clock_stepped_back",
            "log_level": "warning",
            "target": "ci",
            "seconds": 7.0,
        }
    ]


def test_a_clock_that_only_moves_forward_logs_nothing(
    fake: type[FakeRunner],
    clock: SteppingClock,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(
        dbt_runner, "dbtRunner", _stepping_runner(clock, [1_001.0, 1_001.0, 1_005.0])
    )

    with capture_logs() as logs:
        code = dbt_runner.build_gold(target="ci", project_dir=tmp_path, environ={})

    assert code == 0
    assert logs == []


def test_a_step_back_is_logged_even_when_dbt_raises(
    fake: type[FakeRunner],
    clock: SteppingClock,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(dbt_runner, "dbtRunner", _stepping_runner(clock, [1_010.0, 1_004.0]))
    fake.raises = RuntimeError("x")

    with capture_logs() as logs, pytest.raises(RuntimeError):
        dbt_runner.build_gold(target="ci", project_dir=tmp_path, environ={})

    assert [(log["event"], log["seconds"]) for log in logs] == [
        ("gold_build_clock_stepped_back", 6.0)
    ]


# --- the command -----------------------------------------------------------------------------


def _prod_env(monkeypatch: pytest.MonkeyPatch) -> tuple[str, str]:
    access, secret = secrets.token_hex(10), secrets.token_hex(20)
    monkeypatch.setenv("STREAMHOUSE_S3_ENDPOINT", "http://objectstore:8333")
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", access)
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", secret)
    monkeypatch.setenv("STREAMHOUSE_S3_LAKEHOUSE_BUCKET", "lake")
    return access, secret


def test_prod_builds_from_the_lakehouse_bucket_without_echoing_the_credentials(
    fake: type[FakeRunner],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    capfd: pytest.CaptureFixture[str],
) -> None:
    access, secret = _prod_env(monkeypatch)
    monkeypatch.setenv("STREAMHOUSE_DUCKDB_EXTENSION_DIRECTORY", "/app/duckdb-extensions")

    with caplog.at_level(logging.DEBUG):
        result = runner.invoke(app, ["gold", "build", "--target", "prod", "--select", "marts"])

    assert result.exit_code == 0, result.output
    [(args, seen)] = fake.calls
    assert args[:3] == ["build", "--target", "prod"]
    assert args[args.index("--project-dir") + 1] == str(PROJECT)
    assert args[-2:] == ["--select", "marts"]
    assert seen["STREAMHOUSE_DBT_LAKEHOUSE_URI"] == "s3://lake"
    # Without STREAMHOUSE_STREAMING_BUCKET the aggregates are in the default streaming bucket.
    assert seen["STREAMHOUSE_DBT_AGGREGATES_URI"] == "s3://lakehouse"
    assert seen["STREAMHOUSE_DBT_EXTERNAL_ROOT"] == "s3://lake/gold"
    assert seen["STREAMHOUSE_DBT_EXTENSION_DIRECTORY"] == "/app/duckdb-extensions"
    assert seen["STREAMHOUSE_DBT_S3_ENDPOINT"] == "objectstore:8333"
    assert seen["STREAMHOUSE_DBT_S3_USE_SSL"] == "false"
    assert seen["STREAMHOUSE_DBT_REFERENCE_PREFIX"] == "reference"
    assert seen["DBT_ENV_SECRET_STREAMHOUSE_S3_KEY_ID"] == access
    assert seen["DBT_ENV_SECRET_STREAMHOUSE_S3_SECRET"] == secret
    # Only the variables dbt scrubs carry the credentials.
    assert {name for name, value in seen.items() if value in {access, secret}} == {
        "DBT_ENV_SECRET_STREAMHOUSE_S3_KEY_ID",
        "DBT_ENV_SECRET_STREAMHOUSE_S3_SECRET",
    }
    captured = capfd.readouterr()
    for text in (result.output, caplog.text, captured.out, captured.err):
        assert secret not in text
        assert access not in text


def test_prod_without_credentials_names_the_missing_variables(
    fake: type[FakeRunner],
) -> None:
    result = runner.invoke(app, ["gold", "build", "--target", "prod"])

    assert result.exit_code == 1
    assert "STREAMHOUSE_S3_ACCESS_KEY" in result.output
    assert fake.calls == []


def test_prod_reads_the_aggregates_from_the_streaming_bucket_and_the_rest_from_the_lakehouse(
    fake: type[FakeRunner], monkeypatch: pytest.MonkeyPatch
) -> None:
    _prod_env(monkeypatch)
    monkeypatch.setenv("STREAMHOUSE_STREAMING_BUCKET", "streaming")

    result = runner.invoke(app, ["gold", "build", "--target", "prod"])

    assert result.exit_code == 0, result.output
    [(_, seen)] = fake.calls
    # The driver writes the aggregates to the streaming bucket (lakehouse.specs.table_uri) ...
    assert seen["STREAMHOUSE_DBT_AGGREGATES_URI"] == "s3://streaming"
    # ... the producer's reference and the marts live in the S3 lakehouse bucket.
    assert seen["STREAMHOUSE_DBT_LAKEHOUSE_URI"] == "s3://lake"
    assert seen["STREAMHOUSE_DBT_EXTERNAL_ROOT"] == "s3://lake/gold"
    sources = (PROJECT / "models" / "staging" / "_sources.yml").read_text()
    assert "env_var('STREAMHOUSE_DBT_AGGREGATES_URI') }}/aggregates/{name}" in sources
    assert (
        "env_var('STREAMHOUSE_DBT_LAKEHOUSE_URI') }}/{{ env_var('STREAMHOUSE_DBT_REFERENCE"
        in sources
    )


def test_prod_reads_the_reference_where_the_streaming_settings_put_it(
    fake: type[FakeRunner], monkeypatch: pytest.MonkeyPatch
) -> None:
    _prod_env(monkeypatch)
    monkeypatch.setenv("STREAMHOUSE_STREAMING_REFERENCE_PREFIX", "ref-2")

    result = runner.invoke(app, ["gold", "build", "--target", "prod"])

    assert result.exit_code == 0, result.output
    [(_, seen)] = fake.calls
    assert seen["STREAMHOUSE_DBT_REFERENCE_PREFIX"] == "ref-2"


@pytest.mark.parametrize("prefix", ["..", "a/b"])
def test_prod_refuses_a_reference_prefix_that_is_not_one_segment(
    fake: type[FakeRunner], monkeypatch: pytest.MonkeyPatch, prefix: str
) -> None:
    _prod_env(monkeypatch)
    monkeypatch.setenv("STREAMHOUSE_STREAMING_REFERENCE_PREFIX", prefix)

    result = runner.invoke(app, ["gold", "build", "--target", "prod"])

    assert result.exit_code == 1
    assert "STREAMHOUSE_STREAMING_REFERENCE_PREFIX" in result.output
    assert fake.calls == []


def test_a_failed_build_exits_one(fake: type[FakeRunner], monkeypatch: pytest.MonkeyPatch) -> None:
    _prod_env(monkeypatch)
    fake.success = False

    result = runner.invoke(app, ["gold", "build"])

    assert result.exit_code == 1
    assert "gold build failed" in result.output
    assert fake.calls[0][0][:3] == ["build", "--target", "prod"]


def test_ci_reads_the_versioned_fixtures_and_writes_under_the_working_directory(
    fake: type[FakeRunner], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The fixtures keep their reference/ layout whatever the streaming settings say.
    monkeypatch.setenv("STREAMHOUSE_STREAMING_REFERENCE_PREFIX", "ref-2")

    result = runner.invoke(app, ["gold", "build", "--target", "ci"])

    assert result.exit_code == 0, result.output
    [(args, seen)] = fake.calls
    assert args[:3] == ["build", "--target", "ci"]
    assert seen == {
        "STREAMHOUSE_DBT_LAKEHOUSE_URI": str(FIXTURES),
        "STREAMHOUSE_DBT_AGGREGATES_URI": str(FIXTURES),
        "STREAMHOUSE_DBT_REFERENCE_PREFIX": "reference",
        # The tests run in tmp_path (conftest): `make dbt-test` runs at the repository root.
        "STREAMHOUSE_DBT_EXTERNAL_ROOT": str(tmp_path / "target" / "gold"),
        "STREAMHOUSE_DBT_EXTENSION_DIRECTORY": "",
    }
    assert "gold build ok (target ci)" in result.output
    # DuckDB's COPY does not create the directory of the external marts.
    assert (tmp_path / "target" / "gold").is_dir()


def test_ci_takes_other_fixtures_and_project(fake: type[FakeRunner], tmp_path: Path) -> None:
    fixtures, project = tmp_path / "lake", tmp_path / "project"
    fixtures.mkdir()
    project.mkdir()

    result = runner.invoke(
        app,
        ["gold", "build", "--target", "ci", "--fixtures", "lake", "--project-dir", "project"],
    )

    assert result.exit_code == 0, result.output
    [(args, seen)] = fake.calls
    assert seen["STREAMHOUSE_DBT_LAKEHOUSE_URI"] == str(fixtures)
    assert args[args.index("--project-dir") + 1] == str(project)


def test_outside_a_checkout_ci_needs_the_fixtures_and_the_project_is_the_images(
    fake: type[FakeRunner], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # An installed package (the image) has no tests/ nor dbt/ next to it: ./dbt is the WORKDIR's.
    monkeypatch.setattr(gold_cli, "SOURCE_CHECKOUT", tmp_path / "site-packages")
    _prod_env(monkeypatch)

    ci = runner.invoke(app, ["gold", "build", "--target", "ci"])
    prod = runner.invoke(app, ["gold", "build", "--target", "prod"])

    assert ci.exit_code == 1
    assert "--fixtures" in ci.output
    assert prod.exit_code == 0, prod.output
    [(args, _)] = fake.calls
    assert args[args.index("--project-dir") + 1] == str(tmp_path / "dbt")


def test_a_missing_fixtures_directory_is_an_error(fake: type[FakeRunner]) -> None:
    result = runner.invoke(app, ["gold", "build", "--target", "ci", "--fixtures", "nowhere"])

    assert result.exit_code == 1
    assert "nowhere" in result.output
    assert fake.calls == []


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
@pytest.mark.parametrize(
    ("target", "command"),
    [
        ("dbt-test", "streamhouse gold build --target ci"),
        ("gold-build", "streamhouse gold build --target prod"),
    ],
)
def test_make_runs_the_gold_build(target: str, command: str) -> None:
    result = subprocess.run(
        ["make", "-n", target], cwd=ROOT, capture_output=True, text=True, check=False
    )

    assert result.returncode == 0, result.stderr
    assert command in result.stdout


# --- a real dbt build of staging over the fixtures -------------------------------------------


def test_a_real_ci_build_of_staging_builds_the_five_tables_and_passes_their_tests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    target = tmp_path / "dbt-target"
    monkeypatch.setenv("DBT_TARGET_PATH", str(target))
    monkeypatch.setenv("DBT_LOG_PATH", str(tmp_path / "dbt-logs"))

    result = runner.invoke(app, ["gold", "build", "--target", "ci", "--select", "staging"])

    assert result.exit_code == 0, result.output
    run = json.loads((target / "run_results.json").read_text())
    statuses = {r["unique_id"]: r["status"] for r in run["results"]}
    models = {uid: s for uid, s in statuses.items() if uid.startswith("model.")}
    tests = {uid: s for uid, s in statuses.items() if uid.startswith("test.")}
    assert models == {f"model.streamhouse.{name}": "success" for name in STAGING}
    assert tests
    assert set(tests.values()) == {"pass"}
    manifest = json.loads((target / "manifest.json").read_text())
    for name in STAGING:
        node = manifest["nodes"][f"model.streamhouse.{name}"]
        assert node["config"]["materialized"] == "table", name


def test_no_mart_and_no_singular_test_reads_a_source_directly() -> None:
    """Staging is the run-local snapshot: reading ``source()`` elsewhere would see the driver's
    later commits and could disagree with the marts built earlier in the same run."""
    readers = [*(PROJECT / "models" / "marts").rglob("*.sql"), *(PROJECT / "tests").rglob("*.sql")]

    assert readers
    assert [path.name for path in readers if "source(" in path.read_text()] == []


def test_a_clock_that_steps_back_while_dbt_parses_leaves_every_node_its_parents(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """dbt links only the nodes created after its loader started, comparing ``time.time()`` stamps:
    a clock that goes back right after the loader starts used to leave the nodes made meanwhile
    with no parents, and their tests ran before their models."""
    real = time.time
    back = 0.0
    monkeypatch.setattr(time, "time", lambda: real() - back)
    loader_init = ManifestLoader.__init__

    def init(self: ManifestLoader, *args: Any, **kwargs: Any) -> None:
        nonlocal back
        loader_init(self, *args, **kwargs)  # takes started_at = time.time()
        back = 60.0  # and then the clock goes back a minute

    monkeypatch.setattr(ManifestLoader, "__init__", init)
    target = tmp_path / "dbt-target"
    monkeypatch.setenv("DBT_TARGET_PATH", str(target))
    monkeypatch.setenv("DBT_LOG_PATH", str(tmp_path / "dbt-logs"))
    monkeypatch.chdir(tmp_path)  # the ci marts go to ./target/gold

    result = runner.invoke(app, ["gold", "build", "--target", "ci", "--select", "staging"])

    manifest = json.loads((target / "manifest.json").read_text())
    # A node that refs or reads a source, and every unit test, has parents.
    orphans = sorted(
        uid
        for uid, node in [*manifest["nodes"].items(), *manifest["unit_tests"].items()]
        if (node.get("refs") or node.get("sources") or uid.startswith("unit_test."))
        and not node["depends_on"]["nodes"]
    )
    assert orphans == []
    assert result.exit_code == 0, result.output
