"""Command line entry point (``streamhouse``)."""

from __future__ import annotations

from typing import Annotated

import typer

from streamhouse import __version__

app = typer.Typer(
    name="streamhouse",
    help="streamhouse: Kafka + Spark streaming lakehouse with an EU Data Act portability API.",
    no_args_is_help=True,
    add_completion=False,
)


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
