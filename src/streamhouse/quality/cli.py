"""``streamhouse quality``: Great Expectations over the lakehouse layers and the Art. 10 report.

Great Expectations, DuckDB and pandas are imported inside the commands: ``streamhouse --help`` and
``quality --help`` load none of them. Both commands are one-off task containers (the DAGs
``quality_gx`` and ``art10_bias_report``) and install the SIGTERM handler of
:func:`streamhouse.signals.sigterm_interrupts`.

Two sources:

- ``prod`` (containers and ``make gx-validate``): Bronze, Silver and the aggregates in the
  streaming bucket (``STREAMHOUSE_STREAMING_BUCKET``); the marts in
  ``s3://<lakehouse bucket>/gold``;
  the reference under ``s3://<lakehouse bucket>/<reference prefix>``. Results, Data Docs and Art. 10
  reports go to the quality bucket, written first to a temporary directory.
- ``ci`` (a repository checkout): the Delta tables and the reference of
  ``tests/fixtures/lakehouse``, the marts ``make dbt-test`` leaves in ``target/gold`` of the
  working directory, and the outputs in ``target/quality`` (the same layout as the bucket).

Output layout, in the quality bucket and in ``target/quality``::

    gx/results/date=<D>/<suite>.json   one per logical suite (its rows and its profile)
    data_docs/index.html               links to the Data Docs of each layer (--layer all)
    data_docs/<layer>/                 the Great Expectations site of the layer
    art10/date=<D>/report.json         and report.md

Exit codes of ``validate``: 0 every critical expectation passed; 1 one failed; 2 a source cannot be
read or an output cannot be uploaded. Of ``art10-report``: 0 ``pass`` or ``insufficient_data``;
3 ``breach`` with ``--fail-on-breach``; 2 as above. Usage errors are Click's own 2.
"""

from __future__ import annotations

import json
import logging
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from enum import StrEnum
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, NoReturn, cast

import typer

from streamhouse.config import S3Settings, StreamingLocationSettings, load_settings
from streamhouse.gold.cli import SOURCE_CHECKOUT
from streamhouse.quality.art10 import REFERENCE_DAYS
from streamhouse.signals import sigterm_interrupts

if TYPE_CHECKING:
    from streamhouse.quality.frames import Layer
    from streamhouse.quality.runner import SuiteResult

quality_app = typer.Typer(
    help="Validate the lakehouse with Great Expectations and report on AI Act Art. 10.",
    no_args_is_help=True,
)

#: The layers in the order ``--layer all`` validates them.
LAYERS = ("bronze", "silver", "aggregates", "gold")
_DATE_FORMAT = "%Y-%m-%d"


class Source(StrEnum):
    """Where the data lives: the S3 lakehouse, or the repository's fixtures."""

    prod = "prod"
    ci = "ci"


class LayerChoice(StrEnum):
    """A layer of the lakehouse, or all of them."""

    bronze = "bronze"
    silver = "silver"
    aggregates = "aggregates"
    gold = "gold"
    all = "all"


@dataclass(frozen=True)
class _Locations:
    """Where to read (URIs or paths) and, in ``prod``, the settings and bucket to write to."""

    lakehouse_uri: str
    gold_root: str
    reference_root: str
    s3: S3Settings | None = None
    quality_bucket: str | None = None


def _quiet_great_expectations() -> None:
    """Keep Great Expectations' INFO chatter (about 200 lines) out of the task's log.

    Called before the import (which itself logs through the root handler that ``configure_logging``
    installed) and after it: some of its modules set their own logger to INFO. Warnings and errors
    still show.
    """
    logging.getLogger("great_expectations").setLevel(logging.WARNING)
    for name in list(logging.root.manager.loggerDict):
        if name.startswith("great_expectations."):
            logging.getLogger(name).setLevel(logging.WARNING)


def _stop(command: str, message: str, code: int) -> NoReturn:
    typer.echo(f"{command}: {message}", err=True)
    raise typer.Exit(code=code)


def _locations(source: Source, command: str, *, needs_gold: bool) -> _Locations:
    """Resolve the three read locations; exit 1 on missing settings, 2 on missing ci inputs."""
    if source is Source.ci:
        fixtures = SOURCE_CHECKOUT / "tests" / "fixtures" / "lakehouse"
        if not fixtures.is_dir():
            _stop(
                command,
                "--source ci needs tests/fixtures/lakehouse: run it from a repository checkout",
                2,
            )
        gold = Path.cwd() / "target" / "gold"
        if needs_gold and not gold.is_dir():
            _stop(command, "no marts in target/gold: run `make dbt-test` first", 2)
        return _Locations(str(fixtures), str(gold), str(fixtures / "reference"))
    errors: list[str] = []
    s3 = load_settings(S3Settings, errors)
    location = load_settings(StreamingLocationSettings, errors)
    if s3 is None or location is None:
        for line in errors:
            typer.echo(line, err=True)
        raise typer.Exit(code=1)
    return _Locations(
        lakehouse_uri=f"s3://{location.bucket}",
        gold_root=f"s3://{s3.lakehouse_bucket}/gold",
        reference_root=f"s3://{s3.lakehouse_bucket}/{location.reference_prefix}",
        s3=s3,
        quality_bucket=s3.quality_bucket,
    )


@contextmanager
def _workspace(where: _Locations) -> Iterator[Path]:
    """The directory the outputs are written to first: ``target/quality`` or a temporary one."""
    if where.s3 is None:
        yield Path.cwd() / "target" / "quality"
        return
    with tempfile.TemporaryDirectory(prefix="streamhouse-quality-") as directory:
        yield Path(directory)


def _publish(command: str, where: _Locations, local: Path, prefix: str) -> None:
    """In ``prod``, upload ``local`` to ``<quality bucket>/<prefix>``; exit 2 if the store refuses.

    The message has the destination and the error's type: the store's own text may quote a key.
    """
    if where.s3 is None or where.quality_bucket is None:
        return
    from streamhouse.quality import docs

    try:
        docs.upload_directory(local, where.s3, where.quality_bucket, prefix)
    except OSError as error:
        _stop(
            command,
            f"could not upload to s3://{where.quality_bucket}/{prefix} ({type(error).__name__})",
            2,
        )


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _logical(results: tuple[SuiteResult, ...]) -> dict[str, list[SuiteResult]]:
    """The results of each logical suite: a table's rows suite and its ``__profile`` sibling."""
    from streamhouse.quality.frames import PROFILE_SUFFIX

    grouped: dict[str, list[SuiteResult]] = {}
    for result in results:
        grouped.setdefault(result.suite.removesuffix(PROFILE_SUFFIX), []).append(result)
    return grouped


def _document(day: date, name: str, results: list[SuiteResult]) -> str:
    document = {
        "day": day.isoformat(),
        "suite": name,
        "layer": results[0].layer,
        "ok": all(result.critical_failures == 0 for result in results),
        "results": [asdict(result) for result in results],
    }
    return json.dumps(document, indent=2, sort_keys=True) + "\n"


def _status(results: list[SuiteResult]) -> str:
    if any(result.critical_failures for result in results):
        return "FAIL"
    return "WARN" if any(result.warning_failures for result in results) else "OK"


def _summary_line(name: str, results: list[SuiteResult]) -> str:
    critical = sum(result.critical_failures for result in results)
    warnings = sum(result.warning_failures for result in results)
    evaluated = sum(result.evaluated for result in results)
    line = (
        f"{_status(results):<4}  {name}  evaluated={evaluated} critical={critical} "
        f"warnings={warnings}"
    )
    failed = [f"{result.suite}: {label}" for result in results for label in result.failed]
    return f"{line}  failed: {'; '.join(failed)}" if failed else line


def _index(layers: list[str]) -> str:
    items = "\n".join(f'    <li><a href="{layer}/index.html">{layer}</a></li>' for layer in layers)
    return (
        '<!doctype html>\n<html lang="es">\n<head>\n  <meta charset="utf-8">\n'
        "  <title>Calidad de datos: Data Docs</title>\n</head>\n<body>\n"
        f"  <h1>Calidad de datos: Data Docs</h1>\n  <ul>\n{items}\n  </ul>\n</body>\n</html>\n"
    )


@quality_app.command("validate")
def validate(
    day: Annotated[
        datetime, typer.Option("--date", formats=[_DATE_FORMAT], help="The UTC day, YYYY-MM-DD.")
    ],
    layer: Annotated[
        LayerChoice, typer.Option("--layer", help="The layer to validate, or all of them.")
    ] = LayerChoice.all,
    build_docs: Annotated[
        bool, typer.Option("--docs/--no-docs", help="Build and upload the Data Docs.")
    ] = True,
    source: Annotated[
        Source, typer.Option("--source", help="prod: the S3 lakehouse; ci: tests/fixtures.")
    ] = Source.prod,
) -> None:
    """Validate a day of the lakehouse; exit 0 if every critical expectation passed, 1 if not.

    Exits 2 if a table cannot be read or the results cannot be uploaded. The results of the layers
    already validated are written even then. Warnings never fail the run.
    """
    command = "quality validate"
    day_utc = day.date()
    layers = LAYERS if layer is LayerChoice.all else (layer.value,)
    where = _locations(source, command, needs_gold="gold" in layers)

    collected: list[SuiteResult] = []
    done: list[str] = []
    unreadable: str | None = None
    # Importing Great Expectations takes seconds: a stop during it must not wait out the grace.
    with sigterm_interrupts(), _workspace(where) as output:
        _quiet_great_expectations()
        from streamhouse.lakehouse import duck
        from streamhouse.quality import frames, runner, suites

        _quiet_great_expectations()
        try:
            con = duck.connect(where.s3)
        except RuntimeError as error:
            _stop(command, str(error), 2)
        try:
            for name in layers:
                try:
                    loaded = frames.load_layer(
                        con,
                        cast("Layer", name),
                        lakehouse_uri=where.lakehouse_uri,
                        gold_root=where.gold_root,
                        day=day_utc,
                    )
                except frames.SourceUnreadable as error:
                    unreadable = str(error)
                    break
                run = runner.run_suites(
                    loaded,
                    [spec for spec in suites.SUITES if spec.layer == name],
                    day=day_utc,
                    docs_dir=output / "data_docs" / name if build_docs else None,
                )
                collected.extend(run.results)
                done.append(name)
        finally:
            con.close()
        grouped = _logical(tuple(collected))
        if grouped:
            prefix = f"gx/results/date={day_utc.isoformat()}"
            for name, results in grouped.items():
                _write(output / prefix / f"{name}.json", _document(day_utc, name, results))
            _publish(command, where, output / prefix, prefix)
            if build_docs:
                if layer is LayerChoice.all:
                    _write(output / "data_docs" / "index.html", _index(done))
                _publish(command, where, output / "data_docs", "data_docs")

    for name, results in grouped.items():
        typer.echo(_summary_line(name, results))
    if unreadable is not None:
        _stop(command, unreadable, 2)
    failed = [name for name, results in grouped.items() if _status(results) == "FAIL"]
    if failed:
        _stop(
            command,
            f"critical expectations failed in {', '.join(failed)}",
            1,
        )
    typer.echo(
        f"{command} ok: {day_utc.isoformat()}, layers {', '.join(layers)}, {len(grouped)} suites"
    )


@quality_app.command("art10-report")
def art10_report(
    day: Annotated[
        datetime, typer.Option("--date", formats=[_DATE_FORMAT], help="The UTC day, YYYY-MM-DD.")
    ],
    reference_days: Annotated[
        int,
        typer.Option(
            "--reference-days", min=1, help="Days before the day that form the reference window."
        ),
    ] = REFERENCE_DAYS,
    fail_on_breach: Annotated[
        bool, typer.Option("--fail-on-breach", help="Exit 3 if any metric is in breach.")
    ] = False,
    source: Annotated[
        Source, typer.Option("--source", help="prod: the S3 lakehouse; ci: tests/fixtures.")
    ] = Source.prod,
) -> None:
    """Write the Art. 10 representativeness and bias report of a day (``report.json``, ``.md``).

    The report is always written first. Exits 0 on ``pass`` and ``insufficient_data``, and on
    ``breach`` unless ``--fail-on-breach`` is given (then 3); 2 if a source cannot be read.
    """
    command = "art10-report"
    day_utc = day.date()
    where = _locations(source, command, needs_gold=True)

    import duckdb

    from streamhouse.lakehouse import duck
    from streamhouse.quality import art10, art10_inputs

    with _workspace(where) as output, sigterm_interrupts():
        try:
            con = duck.connect(where.s3)
        except RuntimeError as error:
            _stop(command, str(error), 2)
        try:
            inputs = art10_inputs.load_inputs(
                con,
                gold_root=where.gold_root,
                lakehouse_uri=where.lakehouse_uri,
                reference_root=where.reference_root,
                report_date=day_utc,
                reference_days=reference_days,
            )
        except (duckdb.IOException, duckdb.CatalogException) as error:
            _stop(
                command,
                f"the sources could not be read ({type(error).__name__}): marts "
                f"{where.gold_root}, tables {where.lakehouse_uri}, "
                f"reference {where.reference_root}",
                2,
            )
        finally:
            con.close()
        if not inputs.marts_present:
            typer.echo(
                f"{command}: Gold was not found ({where.gold_root}); its metrics are "
                "insufficient_data",
                err=True,
            )
        report = art10.build_report(inputs, generated_at=datetime.now(UTC))
        prefix = f"art10/date={day_utc.isoformat()}"
        _write(output / prefix / "report.json", report.to_json() + "\n")
        _write(output / prefix / "report.md", report.to_markdown())
        _publish(command, where, output / prefix, prefix)

    for metric in report.metrics:
        if metric.status != "pass":
            typer.echo(f"{metric.status}: {metric.name}")
    verdict = f"{command} {report.status}: {day_utc.isoformat()}"
    if report.status == "breach" and fail_on_breach:
        typer.echo(verdict, err=True)
        raise typer.Exit(code=3)
    typer.echo(verdict)
