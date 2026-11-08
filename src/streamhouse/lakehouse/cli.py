"""``streamhouse lakehouse show`` and ``reconcile``: the Delta tables, read through DuckDB.

DuckDB is imported inside the command so that importing the CLI works without the optional
extras; the table specifications need neither PySpark nor Delta.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Annotated, Any

import typer
from pydantic import SecretStr, ValidationError

from streamhouse.config import (
    ProducerSettings,
    S3Settings,
    StreamingSettings,
    describe_settings_error,
    load_settings,
)
from streamhouse.signals import sigterm_interrupts

lakehouse_app = typer.Typer(help="Inspect the lakehouse tables.", no_args_is_help=True)


#: Stands in for the control token in :func:`_table_settings`; nothing ever sends it.
_NOT_SENT = "unused-by-the-lakehouse-commands"


def _table_settings(errors: list[str]) -> StreamingSettings | None:
    """The streaming settings for a command that only needs where the tables live.

    ``show`` and ``reconcile`` read ``bucket`` and never call the driver's control plane, so they
    do not need ``control_token``: Airflow's reconcile container never receives it
    (``StreamhouseDockerOperator`` forwards only the S3 settings). The token is filled with a
    placeholder that nothing sends; every other ``STREAMHOUSE_STREAMING_*`` is still validated.
    """
    try:
        return StreamingSettings(control_token=SecretStr(_NOT_SENT))
    except ValidationError as error:
        errors.extend(describe_settings_error(error, StreamingSettings))
        return None


@lakehouse_app.command("show")
def show(
    as_json: Annotated[bool, typer.Option("--json", help="Print JSON instead of a table.")] = False,
) -> None:
    """List the lakehouse tables with their location, rows, protocol and last version.

    A table that does not exist yet is listed with ``rows`` null and a warning on stderr; the
    command still exits 0. Rows come from DuckDB ``delta_scan``; the version and the protocol are
    read from the ``_delta_log`` files (``delta_scan`` does not expose them).
    """
    errors: list[str] = []
    streaming = _table_settings(errors)
    s3 = load_settings(S3Settings, errors)
    if streaming is None or s3 is None:
        for line in errors:
            typer.echo(line, err=True)
        raise typer.Exit(code=1)

    import duckdb

    from streamhouse.lakehouse import duck
    from streamhouse.lakehouse.specs import KNOWN_TABLES, table_uri

    entries: list[dict[str, Any]] = []
    try:
        with sigterm_interrupts():
            con = duck.connect(s3)
            try:
                for spec in KNOWN_TABLES:
                    uri = table_uri(streaming, spec)
                    log = duck.read_log(con, uri)
                    if log is None:
                        typer.echo(f"warning: {spec.name} does not exist yet at {uri}", err=True)
                        entries.append(
                            {
                                "name": spec.name,
                                "uri": uri,
                                "rows": None,
                                "protocol": None,
                                "version": None,
                            }
                        )
                        continue
                    protocol = (
                        None
                        if log.min_reader is None or log.min_writer is None
                        else {
                            "min_reader": log.min_reader,
                            "min_writer": log.min_writer,
                            "features": list(log.features),
                        }
                    )
                    entries.append(
                        {
                            "name": spec.name,
                            "uri": uri,
                            "rows": duck.count_rows(con, uri),
                            "protocol": protocol,
                            "version": log.version,
                        }
                    )
            finally:
                con.close()
    except (RuntimeError, duckdb.Error) as error:
        typer.echo(f"lakehouse show failed: {error}", err=True)
        raise typer.Exit(code=1) from None

    if as_json:
        typer.echo(json.dumps({"tables": entries}))
        return
    for line in _render(entries):
        typer.echo(line)


def _render(entries: list[dict[str, Any]]) -> list[str]:
    """The text table: one aligned row per table."""
    header = ("name", "rows", "version", "protocol", "uri")
    rows = [header]
    for entry in entries:
        protocol = entry["protocol"]
        rows.append(
            (
                entry["name"],
                "null" if entry["rows"] is None else str(entry["rows"]),
                "-" if entry["version"] is None else str(entry["version"]),
                "-" if protocol is None else f"{protocol['min_reader']}/{protocol['min_writer']}",
                entry["uri"],
            )
        )
    widths = [max(len(row[column]) for row in rows) for column in range(len(header))]
    return [
        "  ".join(cell.ljust(width) for cell, width in zip(row, widths, strict=True)).rstrip()
        for row in rows
    ]


def _parse_cutoff(value: str | None) -> datetime | None:
    """An ISO 8601 instant (no offset means UTC) or epoch milliseconds, or a usage error.

    Milliseconds are what the backfill answers (``silver_watermark_ms``), so its value can be
    passed as it comes.
    """
    if value is None:
        return None
    if value.isascii() and value.isdigit():
        try:
            return datetime.fromtimestamp(int(value) / 1000, tz=UTC)
        except (OverflowError, OSError, ValueError):
            raise typer.BadParameter(f"{value!r} is out of range as epoch milliseconds") from None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise typer.BadParameter(f"{value!r} is not an ISO 8601 date and time") from None
    return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=UTC)


def _default_producer_id() -> str | None:
    """The configured ``producer_id`` of the simulator, or ``None`` if its settings do not load."""
    try:
        return ProducerSettings().producer_id
    except ValidationError:
        return None


@lakehouse_app.command("reconcile")
def reconcile_command(
    run_id: Annotated[str, typer.Option("--run-id", help="The producer run to check.")],
    manifest: Annotated[
        str | None,
        typer.Option(
            help="Where the manifests live: a path or URI holding <run-id>/part-*.parquet "
            "(default: s3://<lakehouse bucket>/manifests)."
        ),
    ] = None,
    late_cutoff: Annotated[
        str | None,
        typer.Option(
            "--late-cutoff",
            help="ISO 8601 instant (no offset means UTC) or epoch milliseconds, the "
            "'silver_watermark_ms' of the last backfill: expected events from then on that "
            "Silver lacks are pending, not missing.",
        ),
    ] = None,
    producer_id: Annotated[
        str | None,
        typer.Option(
            "--producer-id",
            help="Count only quarantine rows with this producer_id header whose Kafka timestamp "
            "lies within the run's emissions (default: the simulator's "
            "STREAMHOUSE_PRODUCER_PRODUCER_ID; none if it is not configured, which counts every "
            "row: only right for an isolated run). Runs of one producer whose emissions overlap "
            "still count each other's rows.",
        ),
    ] = None,
    as_json: Annotated[bool, typer.Option("--json", help="Print JSON instead of text.")] = False,
) -> None:
    """Check that Silver and the quarantine hold exactly what a producer run emitted.

    Compares the run's manifest with the six Silver tables and the quarantine through DuckDB.
    Exits 1 when an event is missing or duplicated or a malformed record is not quarantined;
    expected events that a backfill cannot restore yet (``--late-cutoff``) only print a warning.
    """
    cutoff = _parse_cutoff(late_cutoff)
    errors: list[str] = []
    streaming = _table_settings(errors)
    s3 = load_settings(S3Settings, errors)
    if streaming is None or s3 is None:
        for line in errors:
            typer.echo(line, err=True)
        raise typer.Exit(code=1)

    import duckdb

    from streamhouse.lakehouse import duck
    from streamhouse.lakehouse import reconcile as reconciler
    from streamhouse.lakehouse.specs import SILVER_BY_TYPE, SILVER_QUARANTINE, table_uri

    uris = {
        event_type.value: table_uri(streaming, spec) for event_type, spec in SILVER_BY_TYPE.items()
    }
    uris[reconciler.QUARANTINE] = table_uri(streaming, SILVER_QUARANTINE)
    if producer_id is None:
        producer_id = _default_producer_id()
        if producer_id is None:
            typer.echo("note: no producer_id: counting every quarantine row", err=True)
    try:
        with sigterm_interrupts():
            con = duck.connect(s3)
            try:
                result = reconciler.reconcile(
                    con,
                    manifest or f"s3://{s3.lakehouse_bucket}/manifests",
                    run_id,
                    uris,
                    late_cutoff=cutoff,
                    producer_id=producer_id,
                )
            finally:
                con.close()
    except (RuntimeError, ValueError, duckdb.Error) as error:
        typer.echo(f"lakehouse reconcile failed: {error}", err=True)
        raise typer.Exit(code=1) from None

    if as_json:
        typer.echo(json.dumps(result.to_dict()))
    else:
        for line in result.render():
            typer.echo(line)
    if result.pending_late:
        typer.echo(
            f"warning: {result.pending_late} expected event(s) are newer than the late cutoff "
            "and may still arrive: not counted as missing",
            err=True,
        )
    if not result.ok:
        raise typer.Exit(code=1)
