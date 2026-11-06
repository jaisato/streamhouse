"""``streamhouse lakehouse show``: what each known Delta table holds, read through DuckDB.

DuckDB is imported inside the command so that importing the CLI works without the optional
extras; the table specifications need neither PySpark nor Delta.
"""

from __future__ import annotations

import json
from typing import Annotated, Any

import typer

from streamhouse.config import S3Settings, StreamingSettings, load_settings

lakehouse_app = typer.Typer(help="Inspect the lakehouse tables.", no_args_is_help=True)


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
    streaming = load_settings(StreamingSettings, errors)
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
