"""Command line entry point (``streamhouse``)."""

from __future__ import annotations

import json
from typing import Annotated

import typer
from pydantic import ValidationError

from streamhouse import __version__
from streamhouse.config import Settings, describe_settings_error, get_settings
from streamhouse.logging import configure_logging

app = typer.Typer(
    name="streamhouse",
    help="streamhouse: Kafka + Spark streaming lakehouse with an EU Data Act portability API.",
    no_args_is_help=True,
    add_completion=False,
)
config_app = typer.Typer(help="Inspect the effective configuration.", no_args_is_help=True)
app.add_typer(config_app, name="config")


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
    configure_logging(settings.log_level, settings.log_json)


@config_app.command("show")
def config_show() -> None:
    """Print the effective settings as JSON, with secrets masked."""
    typer.echo(json.dumps(get_settings().redacted(), indent=2, sort_keys=True))
