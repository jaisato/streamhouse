"""The reference tables the producer exports for the streaming aggregations."""

from __future__ import annotations

import threading
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest
from structlog.testing import capture_logs

from streamhouse.producer.network import MODELS, build_network
from streamhouse.producer.reference import (
    CHARGE_POINTS_SCHEMA,
    SITES_SCHEMA,
    TARIFFS_SCHEMA,
    export_reference,
)
from streamhouse.producer.runner import ReferenceExportError, RunConfig, RunStats, run
from streamhouse.producer.sinks import DeliveryCallback, EventSink, MemorySink
from streamhouse.producer.tariffs import TARIFFS
from tests.unit.producer.test_runner import START, FakeClock, _config, _manifest

_TARIFFS = tuple(TARIFFS.values())


def _read(path: str) -> pa.Table:
    return pq.read_table(path)


def test_the_three_tables_are_written_with_the_exact_schemas(tmp_path: Path) -> None:
    network = build_network(7, n_sites=3, cps_per_site=2, n_drivers=5)

    paths = export_reference(network, _TARIFFS, str(tmp_path))

    assert paths == [
        f"{tmp_path}/charge_points/part-00000.parquet",
        f"{tmp_path}/sites/part-00000.parquet",
        f"{tmp_path}/tariffs/part-00000.parquet",
    ]
    charge_points, sites, tariffs = (_read(p) for p in paths)
    assert charge_points.schema == CHARGE_POINTS_SCHEMA
    assert [str(f.type) for f in charge_points.schema] == [
        "string",
        "string",
        "string",
        "string",
        "string",
        "double",
        "int32",
        "string",
        "string",
    ]
    assert sites.schema == SITES_SCHEMA
    assert tariffs.schema == TARIFFS_SCHEMA
    assert [str(f.type) for f in tariffs.schema] == [
        "string",
        "decimal128(12, 4)",
        "decimal128(12, 4)",
        "int32",
        "decimal128(5, 4)",
    ]


def test_the_rows_match_the_network_sorted_by_id(tmp_path: Path) -> None:
    network = build_network(7, n_sites=3, cps_per_site=2, n_drivers=5)

    paths = export_reference(network, _TARIFFS, str(tmp_path))
    charge_points, sites, tariffs = (_read(p) for p in paths)

    expected = sorted(network.charge_points, key=lambda cp: cp.charge_point_id)
    assert charge_points.to_pylist() == [
        {
            "charge_point_id": cp.charge_point_id,
            "site_id": cp.site_id,
            "region": cp.region.value,
            "vendor": cp.model.vendor,
            "model": cp.model.model,
            "max_power_kw": cp.model.max_power_kw,
            "connectors": cp.model.connectors,
            "current": cp.model.current,
            "firmware_version": cp.firmware_version,
        }
        for cp in expected
    ]
    assert sites.to_pylist() == [
        {"site_id": s.site_id, "region": s.region.value}
        for s in sorted(network.sites, key=lambda s: s.site_id)
    ]
    assert [row["tariff_id"] for row in tariffs.to_pylist()] == [
        "AC_STANDARD",
        "DC_FAST",
        "SUBSCRIPTION",
    ]
    dc_fast = next(r for r in tariffs.to_pylist() if r["tariff_id"] == "DC_FAST")
    assert dc_fast == {
        "tariff_id": "DC_FAST",
        "energy_eur_kwh": Decimal("0.5900"),
        "time_eur_min": Decimal("0.1000"),
        "time_fee_after_min": 45,
        "vat_rate": Decimal("0.2100"),
    }
    assert {m.model for m in MODELS} >= set(charge_points.column("model").to_pylist())


def test_the_same_seed_gives_byte_identical_files(tmp_path: Path) -> None:
    first = export_reference(build_network(11), _TARIFFS, str(tmp_path / "a"))
    second = export_reference(build_network(11), list(reversed(_TARIFFS)), str(tmp_path / "b"))
    other = export_reference(build_network(12), _TARIFFS, str(tmp_path / "c"))

    assert [Path(p).read_bytes() for p in first] == [Path(p).read_bytes() for p in second]
    assert Path(first[0]).read_bytes() != Path(other[0]).read_bytes()


def test_a_second_export_overwrites_and_leaves_one_part_per_table(tmp_path: Path) -> None:
    export_reference(build_network(1), _TARIFFS, str(tmp_path))
    stale = tmp_path / "sites" / "part-00001.parquet"
    stale.write_bytes(b"stale")
    other_file = tmp_path / "sites" / "README.txt"
    other_file.write_text("kept")

    paths = export_reference(build_network(2, n_sites=2), _TARIFFS, str(tmp_path))

    assert not stale.exists()
    assert other_file.read_text() == "kept"  # only parts are deleted
    for table in ("charge_points", "sites", "tariffs"):
        assert [p.name for p in (tmp_path / table).glob("part-*.parquet")] == ["part-00000.parquet"]
    assert _read(paths[1]).num_rows == 2


class _SpyFileSystem(pafs.LocalFileSystem):
    """A local filesystem that notes, at every delete, whether the final part exists."""

    def __init__(self, final: Path) -> None:
        super().__init__()
        self.final = final
        self.deleted: list[tuple[str, bool]] = []

    def delete_file(self, path: str) -> None:
        self.deleted.append((path, self.final.is_file()))
        super().delete_file(path)


def test_the_new_part_exists_before_any_stale_part_is_deleted(tmp_path: Path) -> None:
    export_reference(build_network(1), _TARIFFS, str(tmp_path))
    stale = tmp_path / "sites" / "part-00001.parquet"
    stale.write_bytes(b"stale")
    spy = _SpyFileSystem(tmp_path / "sites" / "part-00000.parquet")

    export_reference(build_network(2), _TARIFFS, str(tmp_path), spy)

    assert spy.deleted == [(str(stale), True)]
    assert not stale.exists()
    assert sorted(p.name for p in (tmp_path / "sites").iterdir()) == ["part-00000.parquet"]


def test_a_given_filesystem_takes_the_base_as_a_path_inside_it(tmp_path: Path) -> None:
    paths = export_reference(build_network(1), _TARIFFS, f"{tmp_path}/ref/", pafs.LocalFileSystem())

    assert paths[0] == f"{tmp_path}/ref/charge_points/part-00000.parquet"
    assert Path(paths[0]).is_file()


def test_a_non_local_filesystem_gets_no_directories_created(tmp_path: Path) -> None:
    # Object stores have no directories: only a local filesystem is asked to create them.
    for table in ("charge_points", "sites", "tariffs"):
        (tmp_path / "ref" / table).mkdir(parents=True)
    filesystem = pafs.SubTreeFileSystem(str(tmp_path), pafs.LocalFileSystem())

    paths = export_reference(build_network(1), _TARIFFS, "ref", filesystem)

    assert paths[2] == "ref/tariffs/part-00000.parquet"
    assert (tmp_path / paths[2]).is_file()


def test_no_driver_data_is_exported(tmp_path: Path) -> None:
    network = build_network(5, n_drivers=20)

    paths = export_reference(network, _TARIFFS, str(tmp_path))

    columns = {name for p in paths for name in _read(p).schema.names}
    assert not {c for c in columns if "tag" in c or "driver" in c}
    blob = b"".join(Path(p).read_bytes() for p in paths)
    assert all(d.id_tag.encode() not in blob for d in network.drivers)
    assert len(list(tmp_path.rglob("*"))) == 3 + 3  # three tables: a directory and a file each


# --- run() ---------------------------------------------------------------------------------------


def _run(tmp_path: Path, config: RunConfig) -> RunStats:
    def factory(on_delivery: DeliveryCallback) -> EventSink:
        return MemorySink(on_delivery)

    return run(config, factory, _manifest(tmp_path), FakeClock(), threading.Event())


def test_run_exports_the_reference_once_before_producing(tmp_path: Path) -> None:
    uri = str(tmp_path / "reference")
    with capture_logs() as logs:
        stats = _run(tmp_path, _config(reference_uri=uri, duration_s=3.0))

    assert stats.produced > 0
    for table in ("charge_points", "sites", "tariffs"):
        assert len(list((tmp_path / "reference" / table).glob("part-*.parquet"))) == 1
    events = [entry["event"] for entry in logs]
    assert events.count("reference_exported") == 1
    assert events.index("reference_exported") < events.index("producer_started")
    [line] = [entry for entry in logs if entry["event"] == "reference_exported"]
    assert line["paths"] == [
        f"{uri}/charge_points/part-00000.parquet",
        f"{uri}/sites/part-00000.parquet",
        f"{uri}/tariffs/part-00000.parquet",
    ]


def test_run_exports_the_network_it_simulates(tmp_path: Path) -> None:
    uri = str(tmp_path / "reference")
    _run(tmp_path, _config(reference_uri=uri, duration_s=1.0))

    charge_points = _read(f"{uri}/charge_points/part-00000.parquet")
    assert charge_points.num_rows == 4 * _read(f"{uri}/sites/part-00000.parquet").num_rows


def test_run_exports_before_a_backfill_too(tmp_path: Path) -> None:
    uri = str(tmp_path / "reference")
    config = _config(
        reference_uri=uri,
        backfill_from=START,
        backfill_to=START.replace(minute=2),
        duration_s=None,
    )
    with capture_logs() as logs:
        _run(tmp_path, config)

    assert [e["event"] for e in logs].count("reference_exported") == 1
    assert (tmp_path / "reference" / "tariffs" / "part-00000.parquet").is_file()


def test_run_without_a_reference_uri_exports_nothing(tmp_path: Path) -> None:
    with capture_logs() as logs:
        _run(tmp_path, _config(duration_s=1.0))

    assert "reference_exported" not in [entry["event"] for entry in logs]
    assert not (tmp_path / "reference").exists()


def test_a_failed_export_aborts_the_run_before_anything_is_sent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from streamhouse.producer import runner as runner_module

    def broken(*_args: object, **_kwargs: object) -> list[str]:
        raise OSError("sin permiso")

    monkeypatch.setattr(runner_module, "export_reference", broken)
    sinks: list[MemorySink] = []

    def factory(on_delivery: DeliveryCallback) -> EventSink:
        sinks.append(MemorySink(on_delivery))
        return sinks[0]

    with pytest.raises(OSError, match="sin permiso") as raised:
        run(
            _config(reference_uri=str(tmp_path / "reference"), duration_s=5.0),
            factory,
            _manifest(tmp_path),
            FakeClock(),
            threading.Event(),
        )
    assert sinks[0].records == []
    assert isinstance(raised.value, ReferenceExportError)
    assert str(tmp_path / "reference") in str(raised.value)
