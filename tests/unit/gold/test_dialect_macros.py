"""The dialect macros of ``dbt/macros``: one dispatcher and a DuckDB and a Databricks body each.

The marts call only the dispatchers, so a target is added by writing its ``<adapter>__`` bodies
(DuckDB locally/production, Databricks over Unity Catalog). The file analysis checks every macro
has the three definitions; the DuckDB bodies are also run through ``dbt show`` on the ``ci``
target. The Databricks bodies run in the Databricks serverless job.
"""

from __future__ import annotations

import re
from decimal import Decimal
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
MACROS = ROOT / "dbt" / "macros"
EXPECTED = {
    "keys.sql": ("surrogate_key", "unknown_key"),
    "dialect.sql": (
        "date_key",
        "time_key",
        "minutes_between",
        "date_spine",
        "utc_date",
        "iso_day_of_week",
    ),
}
DIALECTS = ("duckdb", "databricks")
_MACRO = re.compile(
    r"\{%-?\s*macro\s+(\w+)\s*\((.*?)\)\s*-?%\}(.*?)\{%-?\s*endmacro\s*-?%\}", re.DOTALL
)


def _macros(file: str) -> dict[str, tuple[str, str]]:
    """Name -> (arguments, body) of every macro the file defines."""
    text = (MACROS / file).read_text()
    found = _MACRO.findall(text)
    names = [name for name, _, _ in found]
    assert len(names) == len(set(names)), f"{file} defines a macro twice"
    return {name: (args.strip(), body) for name, args, body in found}


@pytest.mark.parametrize(("file", "names"), EXPECTED.items())
def test_every_macro_has_a_dispatcher_and_a_body_per_dialect(
    file: str, names: tuple[str, ...]
) -> None:
    defined = _macros(file)

    assert set(defined) == {
        f"{prefix}{name}" for name in names for prefix in ("", *(f"{d}__" for d in DIALECTS))
    }


@pytest.mark.parametrize(("file", "names"), EXPECTED.items())
def test_the_dispatchers_dispatch_in_the_project_namespace_with_the_same_arguments(
    file: str, names: tuple[str, ...]
) -> None:
    defined = _macros(file)

    for name in names:
        args, body = defined[name]
        assert f"adapter.dispatch('{name}', 'streamhouse')" in body, name
        for dialect in DIALECTS:
            assert defined[f"{dialect}__{name}"][0] == args, (name, dialect)


def test_the_databricks_bodies_use_its_functions() -> None:
    """Untestable here, so at least the dialect: Spark SQL's names, not DuckDB's."""
    keys, dialect = _macros("keys.sql"), _macros("dialect.sql")

    assert "concat_ws('|'" in keys["databricks__surrogate_key"][1]
    assert "date_format(" in dialect["databricks__date_key"][1]
    assert "date_format(" in dialect["databricks__time_key"][1]
    assert "sequence(" in dialect["databricks__date_spine"][1]
    assert "explode(" in dialect["databricks__date_spine"][1]
    assert "convert_timezone('UTC'" in dialect["databricks__utc_date"][1]
    assert "DAYOFWEEK_ISO" in dialect["databricks__iso_day_of_week"][1]
    for name, (_, body) in {**keys, **dialect}.items():
        if name.startswith("databricks__"):
            assert "strftime" not in body, name
            assert "epoch(" not in body, name


def test_no_dbt_model_or_macro_depends_on_target_name() -> None:
    """Databricks generates its own dbt profile name: dispatch only on target.type."""
    dbt_root = ROOT / "dbt"
    for path in sorted(dbt_root.rglob("*")):
        if (
            path.is_file()
            and path.suffix in {".sql", ".yml", ".yaml"}
            and path.name != "profiles.yml"
        ):
            assert "target.name" not in path.read_text(encoding="utf-8"), path


# --- the DuckDB bodies, run by dbt on the ci target ----------------------------------------------

# 23:58 UTC is 00:58 of the next day in Madrid: the keys must be the UTC ones.
_INLINE = """
{%- set at = "timestamptz '2026-11-01 23:58:00+00'" -%}
{%- set later = "timestamptz '2026-11-02 00:01:30+00'" -%}
{%- set no_ts = "cast(null as timestamptz)" -%}
{%- set spine = streamhouse.date_spine("date '2026-10-31'", "date '2026-11-02'") -%}
select
  {{ streamhouse.date_key(at) }} as date_key,
  {{ streamhouse.time_key(at) }} as time_key,
  {{ streamhouse.date_key(no_ts) }} as null_date_key,
  {{ streamhouse.time_key(no_ts) }} as null_time_key,
  {{ streamhouse.minutes_between(at, later) }} as minutes,
  {{ streamhouse.surrogate_key(["'a'", "cast(null as varchar)"]) }} as key_a_null,
  {{ streamhouse.surrogate_key(["cast(null as varchar)", "'a'"]) }} as key_null_a,
  {{ streamhouse.surrogate_key(["'a'"]) }} = md5('a') as single_is_md5,
  {{ streamhouse.unknown_key() }} = {{ streamhouse.surrogate_key(["'__unknown__'"]) }}
    as unknown_is_its_surrogate,
  (select count(*) from ({{ spine }})) as days,
  (select min(date_day) from ({{ spine }})) as first_day,
  {{ streamhouse.utc_date(at) }} as utc_date,
  {{ streamhouse.utc_date(no_ts) }} as null_utc_date,
  {{ streamhouse.iso_day_of_week("date '2026-11-01'") }} as sunday,
  {{ streamhouse.iso_day_of_week("date '2026-11-02'") }} as monday
"""


def test_the_duckdb_bodies_compute_utc_keys_and_null_safe_surrogates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from dbt.cli.main import dbtRunner

    from streamhouse.gold import dbt_runner

    project = ROOT / "dbt"
    fixtures = str(ROOT / "tests" / "fixtures" / "lakehouse")
    environ = dbt_runner.dbt_environment(None, fixtures, fixtures, str(tmp_path / "gold"), "")
    for name, value in environ.items():
        monkeypatch.setenv(name, value)
    # The machine's zone must not leak into the keys (DuckDB's default is the local zone).
    monkeypatch.setenv("TZ", "Europe/Madrid")

    result = dbtRunner().invoke(
        [
            "show",
            "--inline",
            _INLINE,
            "--target",
            "ci",
            "--project-dir",
            str(project),
            "--profiles-dir",
            str(project),
            "--target-path",
            str(tmp_path / "target"),
            "--log-path",
            str(tmp_path / "logs"),
        ]
    )

    assert result.success, result.exception
    table = result.result.results[0].agate_table  # type: ignore[union-attr]
    row = dict(zip(table.column_names, table.rows[0], strict=True))
    assert int(row["date_key"]) == 20261101
    assert int(row["time_key"]) == 2358
    assert (int(row["null_date_key"]), int(row["null_time_key"])) == (-1, -1)
    assert Decimal(str(row["minutes"])) == Decimal("3.5")
    assert row["key_a_null"] != row["key_null_a"]
    assert len(row["key_a_null"]) == 32
    assert row["single_is_md5"] is True
    assert row["unknown_is_its_surrogate"] is True
    assert int(row["days"]) == 3
    assert str(row["first_day"]) == "2026-10-31"
    # 00:58 of the 2nd in Madrid, but the 1st in UTC.
    assert str(row["utc_date"]) == "2026-11-01"
    assert row["null_utc_date"] is None
    assert (int(row["sunday"]), int(row["monday"])) == (7, 1)
