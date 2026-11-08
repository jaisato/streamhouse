"""Reference tables of the simulated network, as plain Parquet for the aggregations.

The events carry neither the site of a charge point nor its hardware model, and the receipts carry
a tariff id only, so the streaming aggregations (power per site, charging sessions) join against
three small static tables: ``charge_points``, ``sites`` and ``tariffs``. They are written as one
Parquet file per table under ``<base>/<table>/part-00000.parquet`` (a directory per table, so Spark
``read.parquet(dir)`` and DuckDB ``read_parquet('dir/*.parquet')`` both work) and carry no Delta
log: the streaming driver is the only Delta writer (ADR-0005). Drivers are pseudonymous personal
data and are never exported.
"""

import re
from collections.abc import Sequence

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from streamhouse.producer.network import Network
from streamhouse.producer.tariffs import Tariff

_CHARGE_POINTS: dict[str, pa.DataType] = {
    "charge_point_id": pa.string(),
    "site_id": pa.string(),
    "region": pa.string(),
    "vendor": pa.string(),
    "model": pa.string(),
    "max_power_kw": pa.float64(),
    "connectors": pa.int32(),
    "current": pa.string(),
    "firmware_version": pa.string(),
}
CHARGE_POINTS_SCHEMA = pa.schema(_CHARGE_POINTS)
SITES_SCHEMA = pa.schema({"site_id": pa.string(), "region": pa.string()})
_TARIFFS: dict[str, pa.DataType] = {
    "tariff_id": pa.string(),
    "energy_eur_kwh": pa.decimal128(12, 4),
    "time_eur_min": pa.decimal128(12, 4),
    "time_fee_after_min": pa.int32(),
    "vat_rate": pa.decimal128(5, 4),
}
TARIFFS_SCHEMA = pa.schema(_TARIFFS)

_PART_NAME = "part-00000.parquet"
_PART = re.compile(r"part-.*\.parquet")


def export_reference(
    network: Network,
    tariffs: Sequence[Tariff],
    base_uri: str,
    filesystem: pafs.FileSystem | None = None,
) -> list[str]:
    """Write the ``charge_points``, ``sites`` and ``tariffs`` tables and return their paths.

    Each table is one file, ``<base_uri>/<table>/part-00000.parquet``, with the fixed schemas above
    and its rows sorted by id, so the same network gives byte-identical files. The tables are
    overwritten without a moment in which a table has no part: the new part is written first
    (atomically) and only then are the other ``part-*.parquet`` of the directory deleted, so a
    re-run never leaves a stale part. ``tariffs`` are passed in because the network does not carry
    them.
    When ``filesystem`` is None it is resolved from ``base_uri``; when given, ``base_uri`` is the
    path inside it (``bucket/prefix`` for S3, without scheme). Drivers are not exported.
    """
    if filesystem is None:
        filesystem, base_uri = pafs.FileSystem.from_uri(base_uri)
    base = base_uri.rstrip("/")
    charge_points = sorted(network.charge_points, key=lambda cp: cp.charge_point_id)
    sites = sorted(network.sites, key=lambda s: s.site_id)
    by_id = sorted(tariffs, key=lambda t: t.tariff_id)
    tables = {
        "charge_points": pa.table(
            {
                "charge_point_id": [cp.charge_point_id for cp in charge_points],
                "site_id": [cp.site_id for cp in charge_points],
                "region": [cp.region.value for cp in charge_points],
                "vendor": [cp.model.vendor for cp in charge_points],
                "model": [cp.model.model for cp in charge_points],
                "max_power_kw": [cp.model.max_power_kw for cp in charge_points],
                "connectors": [cp.model.connectors for cp in charge_points],
                "current": [cp.model.current for cp in charge_points],
                "firmware_version": [cp.firmware_version for cp in charge_points],
            },
            schema=CHARGE_POINTS_SCHEMA,
        ),
        "sites": pa.table(
            {
                "site_id": [s.site_id for s in sites],
                "region": [s.region.value for s in sites],
            },
            schema=SITES_SCHEMA,
        ),
        "tariffs": pa.table(
            {
                "tariff_id": [t.tariff_id for t in by_id],
                "energy_eur_kwh": [t.energy_eur_kwh for t in by_id],
                "time_eur_min": [t.time_eur_min for t in by_id],
                "time_fee_after_min": [t.time_fee_after_min for t in by_id],
                "vat_rate": [t.vat_rate for t in by_id],
            },
            schema=TARIFFS_SCHEMA,
        ),
    }
    paths: list[str] = []
    for name, table in tables.items():
        directory = f"{base}/{name}"
        path = f"{directory}/{_PART_NAME}"
        _write(filesystem, table, directory, path)
        _remove_other_parts(filesystem, directory, path)
        paths.append(path)
    return paths


def _write(filesystem: pafs.FileSystem, table: pa.Table, directory: str, path: str) -> None:
    """Write ``table`` to ``path`` so that a reader never finds the table without a part.

    An S3 PUT replaces the object atomically. A local filesystem has no such guarantee, so the
    file is written under a temporary name (not matching ``part-*.parquet``) and renamed onto
    ``path``. Only a local filesystem needs the directory to exist (object stores have none).
    """
    if not isinstance(filesystem, pafs.LocalFileSystem):
        pq.write_table(table, path, filesystem=filesystem, compression="zstd")
        return
    filesystem.create_dir(directory, recursive=True)
    temporary = f"{path}.tmp"
    pq.write_table(table, temporary, filesystem=filesystem, compression="zstd")
    filesystem.move(temporary, path)


def _remove_other_parts(filesystem: pafs.FileSystem, directory: str, keep: str) -> None:
    """Delete the ``part-*.parquet`` other than ``keep``, which must already exist."""
    selector = pafs.FileSelector(directory, allow_not_found=True)
    for info in filesystem.get_file_info(selector):
        if (
            info.type == pafs.FileType.File
            and _PART.fullmatch(info.base_name)
            and info.path != keep
        ):
            filesystem.delete_file(info.path)
