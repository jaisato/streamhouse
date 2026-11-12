"""The dashboard's reads against a real SeaweedFS: Gold and the quality artefacts under ``s3://``.

The marts of the session's Gold build and the files that ``quality validate`` and
``art10-report`` write are copied to a prefix of their own in the store. The dashboard's own
connection (:func:`streamhouse.dashboard.duck.open_connection`, the S3 secret and the short
network timeouts) reads them there, and each answer is the same read over the local copy. The
unit tests read Gold and the quality files on the local file system only: an object store answers
listings and missing keys in its own way.
"""

from __future__ import annotations

import secrets
import uuid
from collections.abc import Iterator
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

import duckdb
import pandas as pd
import pytest

from streamhouse.config import DashboardSettings, S3Settings
from streamhouse.dashboard.data import GoldReader, GoldUnreadable
from streamhouse.dashboard.duck import open_connection
from streamhouse.dashboard.quality import QualityUnreadable, latest_run
from streamhouse.storage.s3 import make_s3_client
from tests.unit.conftest import Gold, gold  # noqa: F401 - the session's Gold build, a fixture
from tests.unit.dashboard.test_quality import write_report, write_suite

pytestmark = pytest.mark.integration

NOW = datetime(2026, 11, 3, tzinfo=UTC)
TODAY = NOW.date()
FIRST_DAY = date(2026, 11, 1)
DAY = date(2026, 11, 2)


def _upload(s3: S3Settings, bucket: str, prefix: str, root: Path) -> None:
    """Every file under ``root`` to ``s3://<bucket>/<prefix>/``, at the same relative path."""
    client = make_s3_client(s3)
    for path in sorted(root.rglob("*")):
        if path.is_file():
            client.upload_file(str(path), bucket, f"{prefix}/{path.relative_to(root).as_posix()}")


@pytest.fixture
def store_con(s3_settings: S3Settings) -> Iterator[duckdb.DuckDBPyConnection]:
    """The dashboard's connection to the store, as its cache builds it once per process."""
    con = open_connection(DashboardSettings(_env_file=None), s3_settings)
    yield con
    con.close()


@pytest.fixture
def local_con() -> Iterator[duckdb.DuckDBPyConnection]:
    con = duckdb.connect()
    yield con
    con.close()


def test_gold_reads_from_the_store_as_from_a_local_copy(
    gold: Gold,  # noqa: F811 - the fixture imported above
    s3_settings: S3Settings,
    store_con: duckdb.DuckDBPyConnection,
    local_con: duckdb.DuckDBPyConnection,
) -> None:
    assert gold.exit_code == 0, gold.output
    bucket = s3_settings.lakehouse_bucket
    prefix = f"dashboard-{uuid.uuid4().hex[:8]}/gold"
    _upload(s3_settings, bucket, prefix, gold.root)

    stored = GoldReader(lambda: store_con, f"s3://{bucket}/{prefix}")
    local = GoldReader(lambda: local_con, str(gold.root))

    # Each read has rows, so that two empty answers cannot pass for two equal ones.
    kpis = stored.network_kpis(NOW, timedelta(days=1))
    assert kpis == local.network_kpis(NOW, timedelta(days=1))
    assert kpis.sessions == 11
    frames = {
        "network_by_region": lambda reader: reader.network_by_region(NOW, timedelta(days=1)),
        "sessions_by_region": lambda reader: reader.sessions_by_region(DAY, DAY),
        "charge_point_energy": lambda reader: reader.charge_point_energy(
            "CP-ES-BIO-0003", DAY, DAY
        ),
        "sessions": lambda reader: reader.sessions(FIRST_DAY, TODAY, None),
        "sessions_of_a_charge_point": lambda reader: reader.sessions(
            FIRST_DAY, TODAY, None, charge_point_id="CP-ES-BIO-0003"
        ),
    }
    for name, read in frames.items():
        frame = read(stored)
        assert not frame.empty, name
        pd.testing.assert_frame_equal(frame, read(local), obj=name)
    charge_points = stored.charge_point_ids()
    assert charge_points == local.charge_point_ids()
    assert len(charge_points) == 49
    age = stored.gold_age(NOW)
    assert age is not None
    assert age == local.gold_age(NOW)
    # A root without the marts: the store's 404, as a fixed error.
    with pytest.raises(GoldUnreadable):
        GoldReader(lambda: store_con, f"s3://{bucket}/{prefix}-missing").charge_point_ids()


def test_the_quality_artefacts_read_from_the_store_as_from_a_local_copy(
    tmp_path: Path,
    s3_settings: S3Settings,
    store_con: duckdb.DuckDBPyConnection,
    local_con: duckdb.DuckDBPyConnection,
) -> None:
    local_root = tmp_path / "quality"
    write_suite(local_root, DAY, "silver_meter_values", "silver", critical=1)
    write_suite(local_root, DAY, "bronze_events", "bronze", warnings=2)
    write_report(local_root, DAY)
    write_suite(local_root, DAY - timedelta(days=2), "gold_marts", "gold")  # an older day
    bucket = s3_settings.quality_bucket
    prefix = f"dashboard-{uuid.uuid4().hex[:8]}"
    _upload(s3_settings, bucket, prefix, local_root)

    stored = latest_run(store_con, f"s3://{bucket}/{prefix}", TODAY)

    # Today has nothing: the latest day is the one before, with its two suites and its report.
    assert stored == latest_run(local_con, str(local_root), TODAY)
    assert stored is not None
    assert (stored.day, len(stored.suites), stored.art10_status) == (
        DAY,
        2,
        "insufficient_data",
    )
    assert latest_run(store_con, f"s3://{bucket}/{prefix}-empty", TODAY) is None


def test_a_day_with_suites_and_without_its_report_reads_from_the_store_as_from_a_local_copy(
    tmp_path: Path,
    s3_settings: S3Settings,
    store_con: duckdb.DuckDBPyConnection,
    local_con: duckdb.DuckDBPyConnection,
) -> None:
    # The store's glob of the report's exact key would find it although it is not there.
    local_root = tmp_path / "quality"
    write_suite(local_root, DAY, "silver_meter_values", "silver")
    bucket = s3_settings.quality_bucket
    prefix = f"dashboard-{uuid.uuid4().hex[:8]}"
    _upload(s3_settings, bucket, prefix, local_root)

    stored = latest_run(store_con, f"s3://{bucket}/{prefix}", TODAY)

    assert stored == latest_run(local_con, str(local_root), TODAY)
    assert stored is not None
    assert [row.suite for row in stored.suites] == ["silver_meter_values"]
    assert (stored.day, stored.art10_status, stored.art10_metrics) == (DAY, None, ())


def test_a_report_the_store_refuses_is_still_unreadable(
    tmp_path: Path, s3_settings: S3Settings, store_con: duckdb.DuckDBPyConnection
) -> None:
    # The suites are listed and read with the store's credentials, the report under <root>/art10
    # with a secret the store does not know: its answer to that read alone is not a 404, and is
    # not taken for one.
    local_root = tmp_path / "quality"
    write_suite(local_root, DAY, "silver_meter_values", "silver")
    write_report(local_root, DAY)
    bucket = s3_settings.quality_bucket
    prefix = f"dashboard-{uuid.uuid4().hex[:8]}"
    _upload(s3_settings, bucket, prefix, local_root)
    root = f"s3://{bucket}/{prefix}"
    readable = latest_run(store_con, root, TODAY)
    assert readable is not None
    assert readable.art10_status is not None  # with the store's credentials, the report reads
    endpoint = urlsplit(s3_settings.endpoint)
    report = f"{root}/art10/date={DAY.isoformat()}/report.json"
    con = open_connection(DashboardSettings(_env_file=None), s3_settings)
    try:
        con.execute(
            "CREATE TEMPORARY SECRET stranger (TYPE s3, KEY_ID ?, SECRET ?, ENDPOINT ?,"
            " URL_STYLE 'path', USE_SSL ?, REGION ?, SCOPE ?)",
            [
                s3_settings.access_key.get_secret_value(),
                secrets.token_hex(20),
                endpoint.netloc,
                endpoint.scheme == "https",
                s3_settings.region,
                f"{root}/art10",
            ],
        )
        assert con.execute("SELECT name FROM which_secret(?, 's3')", [report]).fetchall() == [
            ("stranger",)
        ]
        suites = f"{root}/gx/results/date={DAY.isoformat()}/*.json"
        assert len(con.execute("SELECT file FROM glob(?)", [suites]).fetchall()) == 1

        with pytest.raises(QualityUnreadable):
            latest_run(con, root, TODAY)
    finally:
        con.close()
