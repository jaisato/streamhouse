"""Command line entry point (``streamhouse``)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated

import typer
from pydantic import ValidationError

from streamhouse import __version__
from streamhouse.api.cli import api_app
from streamhouse.config import (
    DatabaseSettings,
    KafkaSettings,
    S3Settings,
    Settings,
    describe_settings_error,
    get_settings,
    load_settings,
)
from streamhouse.contracts import export_schemas
from streamhouse.dashboard.cli import dashboard_app
from streamhouse.gold.cli import gold_app
from streamhouse.lakehouse.cli import lakehouse_app
from streamhouse.logging import configure_logging
from streamhouse.parity.cli import parity_app
from streamhouse.producer.cli import produce, topics_app
from streamhouse.quality.cli import quality_app
from streamhouse.streaming.cli import streaming_app

app = typer.Typer(
    name="streamhouse",
    help="streamhouse: Kafka + Spark streaming lakehouse with an EU Data Act portability API.",
    no_args_is_help=True,
    add_completion=False,
)
config_app = typer.Typer(help="Inspect the effective configuration.", no_args_is_help=True)
app.add_typer(config_app, name="config")
ops_app = typer.Typer(
    help="Check that the platform is up and wired correctly.", no_args_is_help=True
)
app.add_typer(ops_app, name="ops")
contracts_app = typer.Typer(help="Work with the event contracts.", no_args_is_help=True)
app.add_typer(contracts_app, name="contracts")
app.add_typer(topics_app, name="topics")
app.command("produce")(produce)
app.add_typer(streaming_app, name="streaming")
app.add_typer(lakehouse_app, name="lakehouse")
app.add_typer(gold_app, name="gold")
app.add_typer(quality_app, name="quality")
# FastAPI, uvicorn and SQLAlchemy load inside the commands of `api`, never for the help.
app.add_typer(api_app, name="api")
# Streamlit loads in the process `dashboard serve` hands over to, never in this one.
app.add_typer(dashboard_app, name="dashboard")
# PySpark loads lazily inside `parity expected`, never when invoking the CLI or help.
app.add_typer(parity_app, name="parity")


def _print_version(value: bool) -> None:
    if value:
        typer.echo(f"streamhouse {__version__}")
        raise typer.Exit


@app.callback()
def main(
    version: Annotated[
        bool,
        typer.Option(
            "--version",
            callback=_print_version,
            is_eager=True,
            help="Show the version and exit.",
        ),
    ] = False,
) -> None:
    """Run streamhouse components from the command line."""
    try:
        settings = get_settings()
    except ValidationError as error:
        for line in describe_settings_error(error, Settings):
            typer.echo(line, err=True)
        raise typer.Exit(code=1) from None
    configure_logging(settings.log_level, settings.log_json, settings.service)


@config_app.command("show")
def config_show() -> None:
    """Print the effective settings as JSON, with secrets masked."""
    typer.echo(json.dumps(get_settings().redacted(), indent=2, sort_keys=True))


@ops_app.command("smoke")
def ops_smoke() -> None:
    """Check Kafka, the S3 object store and Postgres; exit 1 if any of them fails."""
    errors: list[str] = []
    kafka = load_settings(KafkaSettings, errors)
    s3 = load_settings(S3Settings, errors)
    database = load_settings(DatabaseSettings, errors)
    if kafka is None or s3 is None or database is None:
        for line in errors:
            typer.echo(line, err=True)
        raise typer.Exit(code=1)

    # Imported here because the Kafka, S3 and Postgres clients are optional extras: the rest of the
    # CLI must keep working when they are not installed.
    from streamhouse.ops.smoke import run_smoke

    results = run_smoke(kafka, s3, database)
    for result in results:
        status = "OK" if result.ok else "FALLO"
        typer.echo(f"{status:<5}  {result.name:<8}  {result.duration_ms:>6.0f} ms  {result.detail}")
    if not all(result.ok for result in results):
        raise typer.Exit(code=1)


@contracts_app.command("export-schemas")
def contracts_export_schemas(
    out: Annotated[
        Path, typer.Option("--out", help="Directory to write the JSON Schema files to.")
    ] = Path("schemas"),
) -> None:
    """Write the JSON Schema of every event type, one file each, from the event models."""
    for path in export_schemas(out):
        typer.echo(path)
