"""Unit tests for ``scripts/history_seed.py`` in Spark ``local[2]``."""

from __future__ import annotations

import threading
from collections.abc import Iterator
from datetime import date
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import ModuleType
from typing import cast

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

from streamhouse.lakehouse.specs import CHARGING_SESSIONS, CP_METRICS_1M
from streamhouse.lakehouse.tables import assert_compatible
from streamhouse.producer.network import build_network
from streamhouse.producer.reference import export_reference
from streamhouse.producer.tariffs import TARIFFS
from tests.unit.script_modules import script


@pytest.fixture(scope="module")
def seed_mod() -> Iterator[ModuleType]:
    with script("history_seed") as module:
        yield module


def _write_three_point_reference(base_dir: Path, seed: int = 42) -> None:
    network = build_network(seed=seed, n_sites=3, cps_per_site=1, n_drivers=25)
    assert len(network.charge_points) == 3
    export_reference(network, list(TARIFFS.values()), str(base_dir / "reference"))


def test_history_seed_writes_exact_counts_and_spec_schemas(
    seed_mod: ModuleType, spark: SparkSession, tmp_path: Path
) -> None:
    root = tmp_path / "lakehouse"
    _write_three_point_reference(root, seed=42)

    code = seed_mod.main(
        [
            "--days",
            "1",
            "--until",
            "2026-11-15",
            "--seed",
            "42",
            "--sessions-per-day",
            "100",
            "--lakehouse-uri",
            str(root),
            "--control-url",
            "http://127.0.0.1:1",
        ],
        spark=spark,
    )
    assert code == 0

    metrics_uri = str(root / CP_METRICS_1M.path)
    sessions_uri = str(root / CHARGING_SESSIONS.path)

    assert_compatible(spark, metrics_uri)
    assert_compatible(spark, sessions_uri)

    metrics_df = spark.read.format("delta").load(metrics_uri)
    sessions_df = spark.read.format("delta").load(sessions_uri)

    assert metrics_df.schema == cast(StructType, StructType.fromDDL(CP_METRICS_1M.schema_ddl))
    assert sessions_df.schema == cast(StructType, StructType.fromDDL(CHARGING_SESSIONS.schema_ddl))

    assert metrics_df.count() == 4_320  # 3 points * 1,440 minutes * 1 day
    assert sessions_df.count() == 100

    metric_dates = {
        row["event_date"] for row in metrics_df.select("event_date").distinct().collect()
    }
    session_dates = {
        row["start_date"] for row in sessions_df.select("start_date").distinct().collect()
    }
    assert metric_dates == {date(2026, 11, 14)}
    assert session_dates == {date(2026, 11, 14)}


def test_history_seed_is_deterministic_by_seed(
    seed_mod: ModuleType, spark: SparkSession, tmp_path: Path
) -> None:
    root_a = tmp_path / "run_a"
    root_b = tmp_path / "run_b"
    _write_three_point_reference(root_a, seed=42)
    _write_three_point_reference(root_b, seed=42)

    for root in (root_a, root_b):
        code = seed_mod.main(
            [
                "--days",
                "1",
                "--until",
                "2026-11-15",
                "--seed",
                "42",
                "--sessions-per-day",
                "25",
                "--lakehouse-uri",
                str(root),
                "--control-url",
                "http://127.0.0.1:1",
            ],
            spark=spark,
        )
        assert code == 0

    metrics_a = (
        spark.read.format("delta")
        .load(str(root_a / CP_METRICS_1M.path))
        .orderBy("charge_point_id", "connector_id", "window_start")
        .collect()
    )
    metrics_b = (
        spark.read.format("delta")
        .load(str(root_b / CP_METRICS_1M.path))
        .orderBy("charge_point_id", "connector_id", "window_start")
        .collect()
    )
    assert metrics_a == metrics_b

    sessions_a = (
        spark.read.format("delta")
        .load(str(root_a / CHARGING_SESSIONS.path))
        .orderBy("session_id")
        .collect()
    )
    sessions_b = (
        spark.read.format("delta")
        .load(str(root_b / CHARGING_SESSIONS.path))
        .orderBy("session_id")
        .collect()
    )
    assert sessions_a == sessions_b


def test_history_seed_refuses_to_run_when_control_plane_answers(
    seed_mod: ModuleType, spark: SparkSession, tmp_path: Path
) -> None:
    class _AliveHandler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(401)
            self.end_headers()

        def log_message(self, _format: str, *_args: object) -> None:
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), _AliveHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        port = server.server_address[1]
        root = tmp_path / "guarded"
        _write_three_point_reference(root, seed=42)
        code = seed_mod.main(
            [
                "--days",
                "1",
                "--until",
                "2026-11-15",
                "--seed",
                "42",
                "--sessions-per-day",
                "10",
                "--lakehouse-uri",
                str(root),
                "--control-url",
                f"http://127.0.0.1:{port}",
            ],
            spark=spark,
        )
        assert code == 1
        assert not (root / CP_METRICS_1M.path).exists()
        assert not (root / CHARGING_SESSIONS.path).exists()
    finally:
        server.shutdown()
        server.server_close()


def test_own_spark_session_respects_jars_baked_without_control_token(
    seed_mod: ModuleType, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    captured: dict[str, object] = {}

    def _fake_build(
        streaming_cfg: object,
        _s3_cfg: object,
        _app_name: str,
        *,
        packages: tuple[str, ...],
        warehouse: Path,
    ) -> str:
        captured["streaming_cfg"] = streaming_cfg
        captured["packages"] = packages
        captured["warehouse"] = warehouse
        return "fake-session"

    monkeypatch.setenv("STREAMHOUSE_STREAMING_JARS_BAKED", "true")
    monkeypatch.delenv("STREAMHOUSE_STREAMING_CONTROL_TOKEN", raising=False)
    monkeypatch.setattr(seed_mod, "build_spark_session", _fake_build)

    session, cfg = seed_mod._own_spark_session(scratch_root=tmp_path)
    assert session == "fake-session"
    assert cfg.jars_baked is True
    assert captured["packages"] == ()
    assert captured["warehouse"] == tmp_path / "warehouse"
