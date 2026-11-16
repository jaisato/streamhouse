from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

from streamhouse.config import S3Settings
from streamhouse.producer.faults import FaultKind
from streamhouse.producer.manifest import (
    ManifestEntry,
    ManifestExistsError,
    ManifestWriter,
    s3_filesystem,
)

_SCHEMA = pa.schema(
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


def _entry(*, event_id: Any = "auto", delivered: bool = True) -> ManifestEntry:
    return ManifestEntry(
        run_id="run-1",
        event_id=uuid4() if event_id == "auto" else event_id,
        event_type="Heartbeat",
        topic="ev.heartbeat",
        fault=FaultKind.LATE,
        delivered=delivered,
        emitted_at=datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=UTC),
    )


def test_writes_one_part_with_the_fixed_schema(tmp_path: Path) -> None:
    writer = ManifestWriter("run-1", str(tmp_path))
    entry = _entry()
    writer.record(entry)
    writer.record(_entry(event_id=None, delivered=False))
    paths = writer.close()
    assert paths == [str(tmp_path / "run-1" / "part-00000.parquet")]
    table = pq.read_table(paths[0])
    assert table.schema.equals(_SCHEMA)
    assert table.num_rows == 2
    rows = table.to_pylist()
    assert rows[0]["event_id"] == str(entry.event_id)
    assert rows[0]["fault"] == "LATE"
    assert rows[0]["emitted_at"] == entry.emitted_at
    assert rows[1]["event_id"] is None
    assert rows[1]["delivered"] is False


def test_close_without_entries_writes_nothing(tmp_path: Path) -> None:
    assert ManifestWriter("run-1", str(tmp_path)).close() == []
    assert list(tmp_path.iterdir()) == []


def test_flushes_every_n_entries_and_at_close(tmp_path: Path) -> None:
    writer = ManifestWriter("run-1", f"file://{tmp_path}", flush_every=2)
    for _ in range(5):
        writer.record(_entry())
    paths = writer.close()
    names = [Path(p).name for p in paths]
    assert names == ["part-00000.parquet", "part-00001.parquet", "part-00002.parquet"]
    assert [pq.read_table(p).num_rows for p in paths] == [2, 2, 1]


def test_exactly_flush_every_entries_leaves_no_empty_part(tmp_path: Path) -> None:
    writer = ManifestWriter("run-1", str(tmp_path), flush_every=2)
    writer.record(_entry())
    writer.record(_entry())
    assert len(writer.close()) == 1


def test_close_twice_is_idempotent(tmp_path: Path) -> None:
    writer = ManifestWriter("run-1", str(tmp_path))
    writer.record(_entry())
    first = writer.close()
    assert writer.close() == first
    assert len(list((tmp_path / "run-1").iterdir())) == 1


def test_given_filesystem_uses_base_uri_as_path(tmp_path: Path) -> None:
    fs = pafs.LocalFileSystem()
    writer = ManifestWriter("run-1", str(tmp_path / "sub"), filesystem=fs)
    writer.record(_entry())
    (path,) = writer.close()
    assert path == str(tmp_path / "sub" / "run-1" / "part-00000.parquet")
    assert pq.read_table(path).num_rows == 1


def test_flush_every_must_be_positive(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="flush_every"):
        ManifestWriter("run-1", str(tmp_path), flush_every=0)


def test_s3_filesystem_passes_endpoint_and_credentials() -> None:
    access, secret = "-".join(["acceso", "de", "prueba"]), "-".join(["clave", "de", "prueba"])
    calls: list[dict[str, Any]] = []

    def factory(**kwargs: Any) -> str:
        calls.append(kwargs)
        return "fs"

    settings = S3Settings(
        endpoint="https://s3.example.org:9000",
        access_key=access,
        secret_key=secret,  # type: ignore[arg-type]
    )
    assert s3_filesystem(settings, factory) == "fs"  # type: ignore[comparison-overlap]
    assert len(calls) == 1
    call = dict(calls[0])
    strategy = call.pop("retry_strategy", None)
    assert isinstance(strategy, pafs.AwsStandardS3RetryStrategy)
    assert strategy.max_attempts == 10
    assert call == {
        "endpoint_override": "s3.example.org:9000",
        "scheme": "https",
        "access_key": access,
        "secret_key": secret,
        "region": "us-east-1",
        "allow_bucket_creation": False,
        "allow_bucket_deletion": False,
    }


def test_s3_filesystem_default_port_for_scheme() -> None:
    calls: list[dict[str, Any]] = []

    def factory(**kwargs: Any) -> None:
        calls.append(kwargs)

    settings = S3Settings(endpoint="http://seaweed", access_key="a", secret_key="b")  # type: ignore[arg-type]
    s3_filesystem(settings, factory)  # type: ignore[arg-type]
    assert calls[0]["endpoint_override"] == "seaweed:80"
    assert calls[0]["scheme"] == "http"


def test_non_local_filesystem_writes_under_its_root(tmp_path: Path) -> None:
    (tmp_path / "bucket" / "run-1").mkdir(parents=True)  # object stores have no directories
    fs = pafs.SubTreeFileSystem(str(tmp_path), pafs.LocalFileSystem())
    writer = ManifestWriter("run-1", "bucket", filesystem=fs)
    writer.record(_entry())
    (path,) = writer.close()
    assert path == "bucket/run-1/part-00000.parquet"
    assert pq.read_table(tmp_path / "bucket" / "run-1" / "part-00000.parquet").num_rows == 1


def _earlier_part(tmp_path: Path, run_id: str = "run-1") -> Path:
    directory = tmp_path / run_id
    directory.mkdir()
    part = directory / "part-00000.parquet"
    part.write_bytes(b"earlier run")
    return part


def test_refuses_to_write_over_an_earlier_run_at_the_first_write(tmp_path: Path) -> None:
    part = _earlier_part(tmp_path)
    writer = ManifestWriter("run-1", str(tmp_path), flush_every=1)
    with pytest.raises(ManifestExistsError, match="run-1") as excinfo:
        writer.record(_entry())
    assert str(tmp_path / "run-1") in str(excinfo.value)
    assert isinstance(excinfo.value, ValueError)
    assert part.read_bytes() == b"earlier run"  # never deleted nor replaced
    assert [p.name for p in part.parent.iterdir()] == ["part-00000.parquet"]


def test_refuses_when_close_is_the_first_write(tmp_path: Path) -> None:
    part = _earlier_part(tmp_path)
    writer = ManifestWriter("run-1", str(tmp_path))
    writer.record(_entry())
    with pytest.raises(ManifestExistsError):
        writer.close()
    assert part.read_bytes() == b"earlier run"


def test_ensure_unused_checks_without_writing(tmp_path: Path) -> None:
    _earlier_part(tmp_path)
    with pytest.raises(ManifestExistsError):
        ManifestWriter("run-1", str(tmp_path)).ensure_unused()
    ManifestWriter("run-2", str(tmp_path)).ensure_unused()  # another run id is free
    assert not (tmp_path / "run-2").exists()


@pytest.mark.parametrize("create_directory", [False, True])
def test_a_missing_or_empty_run_directory_is_free(tmp_path: Path, create_directory: bool) -> None:
    if create_directory:
        (tmp_path / "run-1").mkdir()
        (tmp_path / "run-1" / "notes.txt").write_text("not a part")
    writer = ManifestWriter("run-1", str(tmp_path), flush_every=1)
    writer.record(_entry())
    writer.record(_entry())
    assert [Path(p).name for p in writer.close()] == ["part-00000.parquet", "part-00001.parquet"]


def test_the_directory_is_checked_once_per_writer(tmp_path: Path) -> None:
    writer = ManifestWriter("run-1", str(tmp_path), flush_every=1)
    writer.record(_entry())  # first part: the directory was free
    writer.record(_entry())  # its own part is there now, and that is fine
    assert len(writer.close()) == 2


def test_refuses_an_earlier_run_on_a_non_local_filesystem(tmp_path: Path) -> None:
    (tmp_path / "bucket" / "run-1").mkdir(parents=True)
    (tmp_path / "bucket" / "run-1" / "part-00003.parquet").write_bytes(b"earlier run")
    fs = pafs.SubTreeFileSystem(str(tmp_path), pafs.LocalFileSystem())
    writer = ManifestWriter("run-1", "bucket", filesystem=fs)
    writer.record(_entry())
    with pytest.raises(ManifestExistsError, match="bucket/run-1"):
        writer.close()


def test_the_store_client_retries_ten_times() -> None:
    seen: list[dict[str, Any]] = []

    def factory(**kwargs: Any) -> Any:
        seen.append(kwargs)
        return "fs"

    settings = S3Settings(endpoint="http://objectstore:8333", access_key="a", secret_key="b")  # type: ignore[arg-type]
    s3_filesystem(settings, factory)
    strategy = seen[0]["retry_strategy"]
    assert isinstance(strategy, pafs.AwsStandardS3RetryStrategy)
    assert strategy.max_attempts == 10


def test_a_part_is_retried_until_the_store_answers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import streamhouse.producer.manifest as manifest_mod

    real_write = pq.write_table
    calls = 0
    waits: list[float] = []

    def flaky_write(*args: Any, **kwargs: Any) -> None:
        nonlocal calls
        calls += 1
        if calls <= 2:
            raise OSError("S3 store temporarily unreachable")
        real_write(*args, **kwargs)

    monkeypatch.setattr(manifest_mod.pq, "write_table", flaky_write)
    writer = ManifestWriter("run-1", str(tmp_path), sleep=waits.append)
    writer.record(_entry())
    paths = writer.close()

    assert len(paths) == 1
    assert pq.read_table(paths[0]).num_rows == 1
    assert waits == [5.0, 15.0]
    assert writer._buffer == []


def test_a_part_gives_up_after_the_last_wait(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import streamhouse.producer.manifest as manifest_mod

    waits: list[float] = []

    def dead_write(*_args: Any, **_kwargs: Any) -> None:
        raise OSError("S3 store permanently down")

    monkeypatch.setattr(manifest_mod.pq, "write_table", dead_write)
    writer = ManifestWriter("run-1", str(tmp_path), sleep=waits.append)
    entry = _entry()
    writer.record(entry)

    with pytest.raises(OSError, match="permanently down"):
        writer.close()

    assert waits == [5.0, 15.0, 30.0]
    assert writer._buffer == [entry]
    assert writer._paths == []
