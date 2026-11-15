from __future__ import annotations

import errno
import json
import re
import shutil
import signal
import subprocess
import sys
import threading
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from typing import Any, ClassVar

import pytest
from typer.testing import CliRunner

import streamhouse
from streamhouse.cli import app
from streamhouse.config import S3Settings
from streamhouse.contracts import EventType
from streamhouse.contracts.topics import ALL_TOPICS, TopicSpec
from streamhouse.ops import topics as topics_module
from streamhouse.ops.topics import TopicProvisioningError
from streamhouse.producer import manifest as manifest_module
from streamhouse.producer import runner as runner_module
from streamhouse.producer import sinks as sinks_module
from streamhouse.producer.faults import FaultConfig, OutgoingRecord
from streamhouse.producer.runner import RunConfig, RunStats, SinkFactory, SystemClock
from streamhouse.producer.sinks import DeliveryCallback, MemorySink

runner = CliRunner()

REPO_ROOT = Path(__file__).resolve().parents[2]
SCHEMA_FILES = [f"{event_type.value}.v1.json" for event_type in EventType]

_ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")


def _plain(text: str) -> str:
    """Drop ANSI escapes: on GitHub Actions Typer forces colour and rich styles option names."""
    return _ANSI.sub("", text)


def test_package_version_comes_from_installed_metadata() -> None:
    assert streamhouse.__version__ == version("streamhouse")


def test_version_flag_prints_package_version() -> None:
    result = runner.invoke(app, ["--version"])

    assert result.exit_code == 0
    assert result.output.strip() == f"streamhouse {streamhouse.__version__}"


def test_help_exits_zero() -> None:
    result = runner.invoke(app, ["--help"])

    assert result.exit_code == 0
    assert "streamhouse" in result.output.lower()


def test_contracts_without_a_subcommand_lists_its_commands() -> None:
    result = runner.invoke(app, ["contracts"])

    assert "export-schemas" in result.output


def test_export_schemas_writes_one_file_per_event_type_and_lists_them(tmp_path: Path) -> None:
    out_dir = tmp_path / "out"

    result = runner.invoke(app, ["contracts", "export-schemas", "--out", str(out_dir)])

    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines() == [str(out_dir / name) for name in SCHEMA_FILES]
    assert sorted(path.name for path in out_dir.iterdir()) == sorted(SCHEMA_FILES)


def test_export_schemas_writes_to_schemas_by_default(tmp_path: Path) -> None:
    # The conftest runs every test from its own temporary directory, so this is "./schemas".
    result = runner.invoke(app, ["contracts", "export-schemas"])

    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines() == [f"schemas/{name}" for name in SCHEMA_FILES]
    assert sorted(path.name for path in (tmp_path / "schemas").iterdir()) == sorted(SCHEMA_FILES)


@pytest.mark.skipif(shutil.which("make") is None, reason="make is not installed")
def test_make_schemas_runs_the_export_into_the_schemas_directory() -> None:
    result = subprocess.run(
        ["make", "-n", "schemas"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 0, result.stderr
    assert "streamhouse contracts export-schemas --out schemas" in result.stdout


# --- topics init and produce ---------------------------------------------------------------------


def test_importing_the_cli_loads_none_of_the_optional_extras() -> None:
    # `streamhouse --help` and `config show` must work with only the core dependencies installed.
    code = (
        "import sys, streamhouse.cli\n"
        "loaded = {'confluent_kafka', 'pyarrow', 'yaml', 'pyspark', 'delta', 'duckdb', 'dbt',"
        " 'fastapi', 'starlette', 'uvicorn', 'sqlalchemy', 'alembic', 'psycopg', 'streamlit'}"
        " & set(sys.modules)\n"
        "assert not loaded, loaded\n"
    )

    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)


def test_help_lists_the_topics_and_produce_commands() -> None:
    root = runner.invoke(app, ["--help"])
    topics = runner.invoke(app, ["topics"])

    assert "produce" in root.output
    assert "topics" in root.output
    assert "init" in topics.output


def test_topics_init_creates_the_topics_and_says_which_existed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, tuple[TopicSpec, ...]]] = []

    def fake_ensure(bootstrap: str, specs: Sequence[TopicSpec]) -> list[str]:
        calls.append((bootstrap, tuple(specs)))
        return ["ev.dlq", "ev.telemetry.status"]

    monkeypatch.setenv("STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    monkeypatch.setattr(topics_module, "ensure_topics", fake_ensure)

    result = runner.invoke(app, ["topics", "init"])

    assert result.exit_code == 0, result.output
    assert calls == [("kafka:19092", ALL_TOPICS)]
    lines = result.output.splitlines()
    assert "creado ev.dlq" in lines
    assert "creado ev.telemetry.status" in lines
    assert "ya existía ev.telemetry.meter_values" in lines
    assert not any(line.startswith("creado ev.telemetry.meter_values") for line in lines)


def test_topics_init_exits_1_with_the_message_of_the_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def broken(bootstrap: str, specs: Sequence[TopicSpec]) -> list[str]:
        raise TopicProvisioningError("no se pudieron crear los topics en Kafka (kafka:19092)")

    monkeypatch.setattr(topics_module, "ensure_topics", broken)

    result = runner.invoke(app, ["topics", "init"])

    assert result.exit_code == 1
    assert "Kafka (kafka:19092)" in result.output
    assert "Traceback" not in result.output


PEPPER = "-".join(["pimienta", "de", "prueba"])


class RunSpy:
    """Stands in for ``runner.run``: records what the command passes and returns canned stats."""

    def __init__(self, stats: RunStats | None = None) -> None:
        self.stats = stats or RunStats(produced=10, delivered=10, failed=0, by_fault={"NONE": 10})
        self.calls: list[tuple[RunConfig, SinkFactory, Any, threading.Event]] = []

    def __call__(
        self,
        config: RunConfig,
        sink_factory: SinkFactory,
        manifest: Any,
        clock: Any,
        stop: threading.Event,
    ) -> RunStats:
        assert isinstance(clock, SystemClock)
        self.calls.append((config, sink_factory, manifest, stop))
        return self.stats


class ManifestSpy:
    """Stands in for ``ManifestWriter``: remembers its arguments."""

    instances: ClassVar[list[ManifestSpy]] = []
    taken: ClassVar[str | None] = None  # a message makes ``ensure_unused`` refuse the run id

    def __init__(self, run_id: str, base_uri: str, filesystem: object = None) -> None:
        self.run_id, self.base_uri, self.filesystem = run_id, base_uri, filesystem
        self.instances.append(self)

    def ensure_unused(self) -> None:
        if self.taken is not None:
            raise manifest_module.ManifestExistsError(self.taken)


@pytest.fixture
def produce_env(monkeypatch: pytest.MonkeyPatch) -> RunSpy:
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PEPPER", PEPPER)
    spy = RunSpy()
    ManifestSpy.instances = []
    monkeypatch.setattr(ManifestSpy, "taken", None)
    monkeypatch.setattr(runner_module, "run", spy)
    monkeypatch.setattr(manifest_module, "ManifestWriter", ManifestSpy)
    return spy


def test_produce_runs_with_the_documented_defaults(produce_env: RunSpy, tmp_path: Path) -> None:
    result = runner.invoke(app, ["produce"])

    assert result.exit_code == 0, result.output
    [(config, _factory, _manifest, stop)] = produce_env.calls
    assert config.target_eps == 50
    assert config.duration_s is None
    assert config.seed == 42
    assert config.faults == FaultConfig()
    assert config.burst == FaultConfig().burst
    assert config.backfill_from is None
    assert config.backfill_to is None
    assert config.producer_id == "streamhouse-simulator"
    assert config.pepper == PEPPER.encode()
    assert re.fullmatch(r"\d{8}T\d{6}Z-[0-9a-f]{6}", config.run_id)
    assert not stop.is_set()
    [manifest] = ManifestSpy.instances
    assert manifest.run_id == config.run_id
    assert manifest.base_uri == str(tmp_path / "manifests")  # relative paths are made absolute
    assert manifest.filesystem is None


def test_produce_default_run_ids_differ_between_invocations(produce_env: RunSpy) -> None:
    assert runner.invoke(app, ["produce"]).exit_code == 0
    assert runner.invoke(app, ["produce"]).exit_code == 0

    first, second = (call[0].run_id for call in produce_env.calls)
    assert first != second
    # A default run id passes the validation of an explicit one.
    assert runner.invoke(app, ["produce", "--run-id", first]).exit_code == 0


def test_produce_refuses_a_run_id_that_already_has_a_manifest(
    produce_env: RunSpy, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ManifestSpy, "taken", "el manifiesto de la ejecución corrida-1 ya existe")

    result = runner.invoke(app, ["produce", "--run-id", "corrida-1"])

    assert result.exit_code == 1
    assert "el manifiesto de la ejecución corrida-1 ya existe" in result.output
    assert "Traceback" not in result.output
    assert produce_env.calls == []  # nothing was produced


def test_produce_reports_a_manifest_refused_while_running_without_a_traceback(
    produce_env: RunSpy, monkeypatch: pytest.MonkeyPatch
) -> None:
    def refuse(*_args: Any) -> RunStats:
        raise manifest_module.ManifestExistsError("el manifiesto de la ejecución x ya existe")

    monkeypatch.setattr(runner_module, "run", refuse)

    result = runner.invoke(app, ["produce"])

    assert result.exit_code == 1
    assert "el manifiesto de la ejecución x ya existe" in result.output
    assert "Traceback" not in result.output


def test_produce_prints_the_stats_as_one_json_line(produce_env: RunSpy) -> None:
    result = runner.invoke(app, ["produce", "--rate", "5", "--duration", "2.5", "--seed", "7"])

    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "produced": 10,
        "delivered": 10,
        "failed": 0,
        "by_fault": {"NONE": 10},
    }
    assert len(result.stdout.strip().splitlines()) == 1
    [(config, *_)] = produce_env.calls
    assert (config.target_eps, config.duration_s, config.seed) == (5, 2.5, 7)


def test_produce_exits_1_when_some_deliveries_failed(produce_env: RunSpy) -> None:
    produce_env.stats = RunStats(produced=10, delivered=9, failed=1, by_fault={"NONE": 10})

    result = runner.invoke(app, ["produce"])

    assert result.exit_code == 1
    assert json.loads(result.stdout)["failed"] == 1


def test_produce_uses_the_given_run_id_and_manifest_location(produce_env: RunSpy) -> None:
    result = runner.invoke(
        app, ["produce", "--run-id", "corrida-1", "--manifest", "file:///tmp/mani"]
    )

    assert result.exit_code == 0, result.output
    assert produce_env.calls[0][0].run_id == "corrida-1"
    [manifest] = ManifestSpy.instances
    assert (manifest.run_id, manifest.base_uri) == ("corrida-1", "file:///tmp/mani")


def test_produce_reads_the_fault_settings_from_the_yaml(
    produce_env: RunSpy, tmp_path: Path
) -> None:
    faults = tmp_path / "faults.yaml"
    faults.write_text("duplicate_rate: 0.2\nburst:\n  enabled: false\n", encoding="utf-8")

    result = runner.invoke(app, ["produce", "--faults", str(faults)])

    assert result.exit_code == 0, result.output
    [(config, *_)] = produce_env.calls
    assert config.faults.duplicate_rate == 0.2
    assert config.burst is None  # the burst comes from the faults file


def test_produce_reports_a_missing_faults_file(produce_env: RunSpy, tmp_path: Path) -> None:
    result = runner.invoke(app, ["produce", "--faults", str(tmp_path / "no-existe.yaml")])

    assert result.exit_code == 2  # rejected by the option itself
    assert "--faults" in _plain(result.output)
    assert produce_env.calls == []


def test_produce_reports_an_invalid_faults_file_without_a_traceback(
    produce_env: RunSpy, tmp_path: Path
) -> None:
    faults = tmp_path / "faults.yaml"
    faults.write_text("tasa_inventada: 1\n", encoding="utf-8")

    result = runner.invoke(app, ["produce", "--faults", str(faults)])

    assert result.exit_code == 1
    assert "tasa_inventada" in result.output
    assert "Traceback" not in result.output
    assert produce_env.calls == []


def test_produce_reports_a_faults_file_that_is_not_yaml(
    produce_env: RunSpy, tmp_path: Path
) -> None:
    faults = tmp_path / "faults.yaml"
    faults.write_text("a: [unclosed\n", encoding="utf-8")

    result = runner.invoke(app, ["produce", "--faults", str(faults)])

    assert result.exit_code == 1
    assert "faults.yaml" in result.output
    assert produce_env.calls == []


def test_produce_without_the_pepper_names_the_variable_and_runs_nothing(
    produce_env: RunSpy, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("STREAMHOUSE_PRODUCER_PEPPER")

    result = runner.invoke(app, ["produce"])

    assert result.exit_code == 1
    assert "Falta la variable STREAMHOUSE_PRODUCER_PEPPER" in result.output
    assert produce_env.calls == []


def test_the_pepper_is_never_printed(produce_env: RunSpy) -> None:
    result = runner.invoke(app, ["produce"])

    assert PEPPER not in result.output


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--backfill-from", "2026-01-01T00:00:00Z"], "--backfill-from y --backfill-to"),
        (["--backfill-to", "2026-01-01T00:00:00Z"], "--backfill-from y --backfill-to"),
        (
            ["--backfill-from", "2026-01-01T00:00:00", "--backfill-to", "2026-01-02T00:00:00Z"],
            "zona horaria",
        ),
        (["--backfill-from", "ayer", "--backfill-to", "2026-01-02T00:00:00Z"], "ayer"),
        (
            ["--backfill-from", "2026-01-02T00:00:00Z", "--backfill-to", "2026-01-01T00:00:00Z"],
            "backfill_to",
        ),
        (["--rate", "0"], "target_eps"),
        (["--duration", "-1"], "duration_s"),
    ],
    ids=["only_from", "only_to", "naive", "not_a_date", "reversed", "zero_rate", "negative"],
)
def test_produce_rejects_invalid_arguments_before_running(
    produce_env: RunSpy, args: list[str], message: str
) -> None:
    result = runner.invoke(app, ["produce", *args])

    assert result.exit_code == 1
    assert message in _plain(result.output)
    assert produce_env.calls == []


@pytest.mark.parametrize(
    "run_id",
    ["", "a/b", "../x", ".", "..", "x" * 65, "corrida 1", "ñu"],
    ids=["empty", "slash", "parent", "dot", "dotdot", "too_long", "space", "non_ascii"],
)
def test_produce_rejects_a_run_id_that_is_not_a_safe_path_segment(
    produce_env: RunSpy, run_id: str
) -> None:
    result = runner.invoke(app, ["produce", "--run-id", run_id])

    assert result.exit_code == 1
    assert "--run-id: solo letras, dígitos, «.», «_» y «-», de 1 a 64 caracteres" in result.output
    assert produce_env.calls == []
    assert ManifestSpy.instances == []


def test_produce_accepts_a_run_id_of_64_safe_characters(produce_env: RunSpy) -> None:
    run_id = "A1._-" + "z" * 59

    result = runner.invoke(app, ["produce", "--run-id", run_id])

    assert result.exit_code == 0, result.output
    assert produce_env.calls[0][0].run_id == run_id


def test_produce_rejects_a_rate_beyond_the_largest_network_without_a_traceback(
    produce_env: RunSpy,
) -> None:
    result = runner.invoke(app, ["produce", "--rate", "3000"])

    assert result.exit_code == 1
    assert "la tasa 3000 exige" in result.output
    assert "puntos de carga en la región más poblada; el máximo es 9 999" in result.output
    assert "2 500 ev/s" in result.output
    assert "Traceback" not in result.output
    assert produce_env.calls == []


def test_produce_passes_an_aware_backfill_interval_to_the_runner(produce_env: RunSpy) -> None:
    result = runner.invoke(
        app,
        [
            "produce",
            "--backfill-from",
            "2026-01-01T00:00:00Z",
            "--backfill-to",
            "2026-01-01T02:00:00+02:00",
        ],
    )

    assert result.exit_code == 0, result.output
    [(config, *_)] = produce_env.calls
    assert config.backfill_from == datetime(2026, 1, 1, tzinfo=UTC)
    assert config.backfill_to == datetime(2026, 1, 1, tzinfo=UTC)


def test_produce_builds_the_kafka_sink_with_the_callback_of_the_run(
    produce_env: RunSpy, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PRODUCER_ID", "simulador-2")
    built: list[tuple[dict[str, Any], DeliveryCallback]] = []
    stops: list[Callable[[], bool] | None] = []

    def fake_sink(
        config: dict[str, Any],
        on_delivery: DeliveryCallback,
        *,
        should_stop: Callable[[], bool] | None = None,
    ) -> MemorySink:
        built.append((config, on_delivery))
        stops.append(should_stop)
        return MemorySink(on_delivery)

    monkeypatch.setattr(sinks_module, "KafkaSink", fake_sink)
    assert runner.invoke(app, ["produce"]).exit_code == 0
    [(config, factory, _manifest, stop)] = produce_env.calls

    def callback(record: OutgoingRecord, ok: bool) -> None:
        raise AssertionError("not called")

    sink = factory(callback)

    assert isinstance(sink, MemorySink)
    [(kafka_config, on_delivery)] = built
    assert on_delivery is callback
    [should_stop] = stops
    assert should_stop is not None
    assert not should_stop()
    stop.set()
    assert should_stop()  # the sink sees the stop event of the command
    assert kafka_config["bootstrap.servers"] == "kafka:19092"
    assert kafka_config["client.id"] == "simulador-2"
    assert config.producer_id == "simulador-2"


def test_sigterm_and_sigint_set_the_stop_event_and_the_handlers_are_restored(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STREAMHOUSE_PRODUCER_PEPPER", PEPPER)
    before = (signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT))
    seen: list[bool] = []

    def fake_run(
        config: RunConfig,
        sink_factory: SinkFactory,
        manifest: Any,
        clock: Any,
        stop: threading.Event,
    ) -> RunStats:
        for number in (signal.SIGTERM, signal.SIGINT):
            stop.clear()
            handler = signal.getsignal(number)
            assert callable(handler)
            handler(number, None)
            seen.append(stop.is_set())
        return RunStats(produced=0, delivered=0, failed=0, by_fault={})

    monkeypatch.setattr(runner_module, "run", fake_run)
    monkeypatch.setattr(manifest_module, "ManifestWriter", ManifestSpy)

    result = runner.invoke(app, ["produce"])

    assert result.exit_code == 0, result.output
    assert seen == [True, True]
    assert (signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)) == before


def test_produce_with_an_s3_manifest_uses_the_s3_filesystem_and_bucket_path(
    produce_env: RunSpy, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "clave-de-acceso")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "clave-secreta")
    filesystems: list[S3Settings] = []
    sentinel = object()

    def fake_s3_filesystem(settings: S3Settings) -> object:
        filesystems.append(settings)
        return sentinel

    monkeypatch.setattr(manifest_module, "s3_filesystem", fake_s3_filesystem)

    result = runner.invoke(app, ["produce", "--manifest", "s3://quality/manifests/prod/"])

    assert result.exit_code == 0, result.output
    [manifest] = ManifestSpy.instances
    assert manifest.base_uri == "quality/manifests/prod"
    assert manifest.filesystem is sentinel
    assert filesystems[0].access_key.get_secret_value() == "clave-de-acceso"

    ManifestSpy.instances.clear()
    assert runner.invoke(app, ["produce", "--manifest", "s3://quality"]).exit_code == 0
    assert ManifestSpy.instances[0].base_uri == "quality"


def _s3_env(monkeypatch: pytest.MonkeyPatch) -> list[S3Settings]:
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "clave-de-acceso")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "clave-secreta")
    built: list[S3Settings] = []
    sentinel = object()

    def fake_s3_filesystem(settings: S3Settings) -> object:
        built.append(settings)
        return sentinel

    monkeypatch.setattr(manifest_module, "s3_filesystem", fake_s3_filesystem)
    return built


def test_produce_exports_the_reference_next_to_the_local_manifest_by_default(
    produce_env: RunSpy, tmp_path: Path
) -> None:
    assert runner.invoke(app, ["produce"]).exit_code == 0

    [(config, *_)] = produce_env.calls
    assert config.reference_uri == str(tmp_path / "reference")
    assert config.reference_filesystem is None


def test_produce_exports_the_reference_to_the_bucket_of_an_s3_manifest_by_default(
    produce_env: RunSpy, monkeypatch: pytest.MonkeyPatch
) -> None:
    _s3_env(monkeypatch)

    result = runner.invoke(app, ["produce", "--manifest", "s3://quality/manifests/prod"])

    assert result.exit_code == 0, result.output
    [(config, *_)] = produce_env.calls
    assert config.reference_uri == "quality/reference"
    assert config.reference_filesystem is ManifestSpy.instances[0].filesystem
    assert config.reference_filesystem is not None


def test_produce_takes_the_reference_location_from_the_option(
    produce_env: RunSpy, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    result = runner.invoke(app, ["produce", "--reference", "tablas"])
    assert result.exit_code == 0, result.output
    assert produce_env.calls[0][0].reference_uri == str(tmp_path / "tablas")

    # An S3 reference with a local manifest builds the S3 filesystem for the reference only.
    built = _s3_env(monkeypatch)
    result = runner.invoke(app, ["produce", "--reference", "s3://quality/ref/"])
    assert result.exit_code == 0, result.output
    config = produce_env.calls[1][0]
    assert config.reference_uri == "quality/ref"
    assert config.reference_filesystem is not None
    assert ManifestSpy.instances[1].filesystem is None
    assert len(built) == 1


def test_produce_without_s3_settings_refuses_an_s3_reference(produce_env: RunSpy) -> None:
    result = runner.invoke(app, ["produce", "--reference", "s3://quality/ref"])

    assert result.exit_code == 1
    assert "STREAMHOUSE_S3_ACCESS_KEY" in result.output
    assert produce_env.calls == []


def test_produce_reports_a_failed_reference_export_without_a_traceback(
    produce_env: RunSpy, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken(*_args: object, **_kwargs: object) -> RunStats:
        raise runner_module.ReferenceExportError(
            "no se pudo exportar la referencia a /x: sin permiso"
        )

    monkeypatch.setattr(runner_module, "run", broken)

    result = runner.invoke(app, ["produce"])

    assert result.exit_code == 1
    assert "no se pudo exportar la referencia a /x" in result.output
    assert "Traceback" not in result.output


def test_produce_with_no_reference_does_not_export(produce_env: RunSpy) -> None:
    result = runner.invoke(app, ["produce", "--no-reference"])

    assert result.exit_code == 0, result.output
    [(config, *_)] = produce_env.calls
    assert config.reference_uri is None
    assert config.reference_filesystem is None


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--reference", "x", "--no-reference"], "excluyentes"),
        (["--reference", ""], "--no-reference"),
    ],
)
def test_produce_rejects_a_contradictory_or_empty_reference(
    produce_env: RunSpy, args: list[str], message: str
) -> None:
    result = runner.invoke(app, ["produce", *args])

    assert result.exit_code == 1
    assert message in result.output
    assert produce_env.calls == []


def test_produce_with_an_s3_manifest_and_no_s3_settings_names_the_variables(
    produce_env: RunSpy,
) -> None:
    result = runner.invoke(app, ["produce", "--manifest", "s3://quality/manifests"])

    assert result.exit_code == 1
    assert "STREAMHOUSE_S3_ACCESS_KEY" in result.output
    assert "STREAMHOUSE_S3_SECRET_KEY" in result.output
    assert produce_env.calls == []


def test_a_local_manifest_does_not_need_the_s3_settings(produce_env: RunSpy) -> None:
    assert runner.invoke(app, ["produce"]).exit_code == 0


# --- streaming run --------------------------------------------------------------------------------


@pytest.fixture
def streaming_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", "token-de-prueba")
    monkeypatch.setenv("STREAMHOUSE_KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    monkeypatch.setenv("STREAMHOUSE_S3_ACCESS_KEY", "clave-de-acceso")
    monkeypatch.setenv("STREAMHOUSE_S3_SECRET_KEY", "clave-secreta")


def test_help_lists_the_streaming_and_lakehouse_commands() -> None:
    root = runner.invoke(app, ["--help"])
    streaming = runner.invoke(app, ["streaming", "run", "--help"])
    lakehouse = runner.invoke(app, ["lakehouse", "show", "--help"])

    assert "streaming" in root.output
    assert "lakehouse" in root.output
    assert "--queries" in _plain(streaming.output)
    assert "--json" in _plain(lakehouse.output)


def test_streaming_run_passes_the_context_the_queries_and_a_stop_event_and_exits_with_its_code(
    streaming_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from streamhouse.streaming import driver

    calls: list[tuple[Any, list[str], threading.Event]] = []

    def fake_run(ctx: Any, names: Sequence[str], stop: threading.Event, **_kw: Any) -> int:
        calls.append((ctx, list(names), stop))
        return 1

    monkeypatch.setattr(driver, "run_streaming", fake_run)

    result = runner.invoke(app, ["streaming", "run", "--queries", "bronze, silver,"])

    assert result.exit_code == 1
    ctx, names, stop = calls[0]
    assert names == ["bronze", "silver"]
    assert not stop.is_set()
    assert ctx.kafka.bootstrap_servers == "kafka:19092"
    assert ctx.settings.control_token.get_secret_value() == "token-de-prueba"
    assert "token-de-prueba" not in result.output
    assert "clave-secreta" not in result.output


def test_streaming_run_defaults_to_bronze_and_exits_zero(
    streaming_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from streamhouse.streaming import driver

    names: list[list[str]] = []
    monkeypatch.setattr(
        driver,
        "run_streaming",
        lambda _ctx, queries, _stop, **_kw: names.append(list(queries)) or 0,
    )

    result = runner.invoke(app, ["streaming", "run"])

    assert result.exit_code == 0, result.output
    assert names == [["bronze"]]


def test_streaming_run_drops_repeated_query_names_keeping_the_first_order(
    streaming_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from streamhouse.streaming import driver

    names: list[list[str]] = []
    monkeypatch.setattr(
        driver,
        "run_streaming",
        lambda _ctx, queries, _stop, **_kw: names.append(list(queries)) or 0,
    )

    result = runner.invoke(app, ["streaming", "run", "--queries", "bronze,silver, bronze,silver"])

    assert result.exit_code == 0, result.output
    assert names == [["bronze", "silver"]]


def test_streaming_run_quiets_the_py4j_logger_before_the_driver_starts(
    streaming_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    import logging

    from streamhouse.streaming import driver

    py4j = logging.getLogger("py4j")
    monkeypatch.setattr(py4j, "level", logging.NOTSET)  # restored after the test
    levels: list[int] = []
    monkeypatch.setattr(
        driver, "run_streaming", lambda _ctx, _names, _stop, **_kw: levels.append(py4j.level) or 0
    )

    result = runner.invoke(app, ["streaming", "run"])

    assert result.exit_code == 0, result.output
    assert levels == [logging.WARNING]  # py4j logs every gateway call at INFO


def test_streaming_run_names_the_missing_variables_and_exits_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for name in (
        "STREAMHOUSE_STREAMING_CONTROL_TOKEN",
        "STREAMHOUSE_S3_ACCESS_KEY",
        "STREAMHOUSE_S3_SECRET_KEY",
    ):
        monkeypatch.delenv(name, raising=False)
    from streamhouse.streaming import driver

    monkeypatch.setattr(driver, "run_streaming", pytest.fail)

    result = runner.invoke(app, ["streaming", "run"])

    assert result.exit_code == 1
    assert "STREAMHOUSE_STREAMING_CONTROL_TOKEN" in result.output
    assert "STREAMHOUSE_S3_ACCESS_KEY" in result.output


@pytest.mark.parametrize("error_type", ["StartupError", "UnknownQueryError"])
def test_streaming_run_turns_startup_and_name_errors_into_exit_one_without_a_traceback(
    streaming_env: None, monkeypatch: pytest.MonkeyPatch, error_type: str
) -> None:
    from streamhouse.streaming import driver

    def fake_run(_ctx: Any, _names: Sequence[str], _stop: threading.Event, **_kw: Any) -> int:
        raise getattr(driver, error_type)("S3 is not available after 6 attempts: boom")

    monkeypatch.setattr(driver, "run_streaming", fake_run)

    result = runner.invoke(app, ["streaming", "run"])

    assert result.exit_code == 1
    assert "S3 is not available after 6 attempts: boom" in result.output
    assert "Traceback" not in result.output


def test_streaming_run_with_the_control_port_taken_names_the_port_without_a_traceback(
    streaming_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from streamhouse.streaming import driver

    def fake_run(_ctx: Any, _names: Sequence[str], _stop: threading.Event, **_kw: Any) -> int:
        raise OSError(errno.EADDRINUSE, "Address already in use")

    monkeypatch.setattr(driver, "run_streaming", fake_run)

    result = runner.invoke(app, ["streaming", "run"])

    assert result.exit_code == 1
    assert "control port 8090" in result.output
    assert "STREAMHOUSE_STREAMING_CONTROL_PORT" in result.output
    assert "Address already in use" in result.output
    assert "Traceback" not in result.output


def test_streaming_run_lets_any_other_os_error_through(
    streaming_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from streamhouse.streaming import driver

    def fake_run(_ctx: Any, _names: Sequence[str], _stop: threading.Event, **_kw: Any) -> int:
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(driver, "run_streaming", fake_run)

    result = runner.invoke(app, ["streaming", "run"])

    assert result.exit_code == 1
    assert isinstance(result.exception, OSError)
    assert result.exception.errno == errno.ENOSPC


def test_streaming_run_with_an_unknown_query_lists_the_known_ones(
    streaming_env: None,
) -> None:
    result = runner.invoke(app, ["streaming", "run", "--queries", "nope"])

    assert result.exit_code == 1
    assert (
        "unknown query nope; known queries: "
        "bronze, charging_sessions, cp_metrics_1m, silver, site_power_15m"
    ) in result.output


def test_streaming_run_signals_set_the_stop_event_and_the_handlers_are_restored(
    streaming_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from streamhouse.streaming import driver

    before = (signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT))
    seen: list[bool] = []

    def fake_run(_ctx: Any, _names: Sequence[str], stop: threading.Event, **_kw: Any) -> int:
        for number in (signal.SIGTERM, signal.SIGINT):
            stop.clear()
            handler = signal.getsignal(number)
            assert callable(handler)
            handler(number, None)
            seen.append(stop.is_set())
        return 0

    monkeypatch.setattr(driver, "run_streaming", fake_run)

    result = runner.invoke(app, ["streaming", "run"])

    assert result.exit_code == 0, result.output
    assert seen == [True, True]
    assert (signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)) == before


def test_streaming_run_reinstalls_the_handlers_after_spark_replaces_them(
    streaming_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from streamhouse.streaming import driver

    before = (signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT))
    seen: list[bool] = []

    def fake_run(
        _ctx: Any,
        _names: Sequence[str],
        stop: threading.Event,
        *,
        after_session: Callable[[Any], None],
    ) -> int:
        # PySpark's SparkContext replaces the SIGINT handler while the session starts.
        signal.signal(signal.SIGINT, signal.default_int_handler)
        after_session(object())
        for number in (signal.SIGTERM, signal.SIGINT):
            stop.clear()
            handler = signal.getsignal(number)
            assert handler is not signal.default_int_handler
            assert callable(handler)
            handler(number, None)
            seen.append(stop.is_set())
        return 0

    monkeypatch.setattr(driver, "run_streaming", fake_run)

    result = runner.invoke(app, ["streaming", "run"])

    assert result.exit_code == 0, result.output
    assert seen == [True, True]
    assert (signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)) == before


def test_streaming_run_restores_the_handlers_when_the_driver_fails(
    streaming_env: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    from streamhouse.streaming import driver

    before = (signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT))

    def fake_run(_ctx: Any, _names: Sequence[str], _stop: threading.Event, **_kw: Any) -> int:
        raise driver.StartupError("Spark is not available after 6 attempts: boom")

    monkeypatch.setattr(driver, "run_streaming", fake_run)

    runner.invoke(app, ["streaming", "run"])

    assert (signal.getsignal(signal.SIGTERM), signal.getsignal(signal.SIGINT)) == before


def test_the_gold_build_help_imports_neither_dbt_nor_duckdb() -> None:
    # The producer image runs `streamhouse --help`; dbt is imported by the build, not the CLI.
    code = (
        "import re, sys\n"
        "from typer.testing import CliRunner\n"
        "from streamhouse.cli import app\n"
        "result = CliRunner().invoke(app, ['gold', 'build', '--help'])\n"
        "assert result.exit_code == 0, result.output\n"
        # Typer forces colour on GitHub Actions and rich splits '--target' with ANSI codes.
        f"plain = re.sub({_ANSI.pattern!r}, '', result.output)\n"
        "assert '--target' in plain, plain\n"
        "loaded = {'dbt', 'duckdb'} & set(sys.modules)\n"
        "assert not loaded, loaded\n"
    )

    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)


def test_the_lakehouse_specs_and_show_help_import_neither_pyspark_delta_nor_duckdb() -> None:
    code = (
        "import sys\n"
        "import streamhouse.lakehouse.specs\n"
        "from typer.testing import CliRunner\n"
        "from streamhouse.cli import app\n"
        "result = CliRunner().invoke(app, ['lakehouse', 'show', '--help'])\n"
        "assert result.exit_code == 0, result.output\n"
        "loaded = {'pyspark', 'delta', 'duckdb'} & set(sys.modules)\n"
        "assert not loaded, loaded\n"
    )

    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)


@pytest.mark.parametrize(
    "arguments",
    [
        ["--help"],
        ["quality", "--help"],
        ["quality", "validate", "--help"],
        ["quality", "art10-report", "--help"],
    ],
)
def test_the_quality_help_imports_neither_great_expectations_nor_duckdb(
    arguments: list[str],
) -> None:
    # The producer image runs `streamhouse --help`; GX, DuckDB and pandas load when a command runs.
    code = (
        "import re, sys\n"
        "from typer.testing import CliRunner\n"
        "from streamhouse.cli import app\n"
        f"result = CliRunner().invoke(app, {arguments!r})\n"
        "assert result.exit_code == 0, result.output\n"
        # Typer forces colour on GitHub Actions and rich splits option names with ANSI codes.
        f"plain = re.sub({_ANSI.pattern!r}, '', result.output)\n"
        "assert 'quality' in plain or 'streamhouse' in plain, plain\n"
        "loaded = {'great_expectations', 'duckdb', 'pandas', 'pyarrow'} & set(sys.modules)\n"
        "assert not loaded, loaded\n"
    )

    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)


def test_the_api_help_imports_neither_fastapi_nor_sqlalchemy() -> None:
    # The serving extra is optional: FastAPI, uvicorn, SQLAlchemy, Alembic and psycopg load when a
    # command of `streamhouse api` runs, never for its help.
    helps = [
        ["--help"],
        ["api", "--help"],
        ["api", "serve", "--help"],
        ["api", "keys", "create", "--help"],
        ["api", "audit", "verify", "--help"],
        ["api", "sweep", "--help"],
        ["api", "openapi", "--help"],
    ]
    code = (
        "import re, sys\n"
        "from typer.testing import CliRunner\n"
        "from streamhouse.cli import app\n"
        f"for arguments in {helps!r}:\n"
        "    result = CliRunner().invoke(app, arguments)\n"
        "    assert result.exit_code == 0, result.output\n"
        # Typer forces colour on GitHub Actions and rich splits option names with ANSI codes.
        f"    plain = re.sub({_ANSI.pattern!r}, '', result.output)\n"
        "    assert 'api' in plain, plain\n"
        "loaded = {'fastapi', 'starlette', 'uvicorn', 'sqlalchemy', 'alembic', 'psycopg',"
        " 'duckdb'} & set(sys.modules)\n"
        "assert not loaded, loaded\n"
    )

    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)


def test_the_dashboard_help_imports_neither_streamlit_duckdb_nor_pandas() -> None:
    # The dashboard extra is optional: Streamlit and pandas load in the process that `dashboard
    # serve` hands over to, DuckDB inside `serve` (its connection is checked), none for the help.
    helps = [["--help"], ["dashboard", "--help"], ["dashboard", "serve", "--help"]]
    code = (
        "import re, sys\n"
        "from typer.testing import CliRunner\n"
        "from streamhouse.cli import app\n"
        f"for arguments in {helps!r}:\n"
        "    result = CliRunner().invoke(app, arguments)\n"
        "    assert result.exit_code == 0, result.output\n"
        # Typer forces colour on GitHub Actions and rich splits option names with ANSI codes.
        f"    plain = re.sub({_ANSI.pattern!r}, '', result.output)\n"
        "    assert 'dashboard' in plain, plain\n"
        "loaded = {'streamlit', 'duckdb', 'pandas', 'pyarrow'} & set(sys.modules)\n"
        "assert not loaded, loaded\n"
    )

    subprocess.run([sys.executable, "-c", code], check=True, capture_output=True, text=True)


def test_the_cli_configures_logging_with_the_service_of_the_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from streamhouse import cli as cli_module

    calls: list[tuple[str, bool, str]] = []
    monkeypatch.setenv("STREAMHOUSE_SERVICE", "topics-init")
    monkeypatch.setattr(
        cli_module,
        "configure_logging",
        lambda level, json_output, service="cli": calls.append((level, json_output, service)),
    )

    result = runner.invoke(app, ["config", "show"])

    assert result.exit_code == 0, result.output
    assert calls == [("INFO", True, "topics-init")]
