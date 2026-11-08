"""``streamhouse gold build``: the Gold star schema, built by dbt over the lakehouse.

dbt is imported inside the command (``dbt_runner``): the producer image's ``streamhouse --help``
never loads it. Two targets:

- ``prod`` (containers and ``make gold-build``): the aggregates the driver writes in the streaming
  bucket (``STREAMHOUSE_STREAMING_BUCKET``, ``StreamingLocationSettings``); the reference under
  ``STREAMHOUSE_STREAMING_REFERENCE_PREFIX`` and the marts (``s3://<lakehouse>/gold``) in the
  lakehouse bucket of ``S3Settings``.
- ``ci`` (a repository checkout and ``make dbt-test``): the versioned tables of
  ``tests/fixtures/lakehouse``, without S3, with the marts written to ``target/gold`` under the
  working directory. The image has no ``tests/``; there ``--fixtures`` must name them. The
  fixtures keep the reference under ``reference/`` whatever the streaming settings say.
"""

from __future__ import annotations

import os
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Literal

import typer

from streamhouse.config import S3Settings, StreamingLocationSettings, load_settings

gold_app = typer.Typer(help="Build the Gold star schema with dbt.", no_args_is_help=True)

#: The repository root when the package runs from a checkout (``src/streamhouse/gold/cli.py``);
#: an installed package (the image) has neither ``dbt/`` nor ``tests/`` there.
SOURCE_CHECKOUT = Path(__file__).resolve().parents[3]
#: Where the application image bakes the extensions (``streamhouse.lakehouse.duck``'s variable).
EXTENSION_DIRECTORY_ENV = "STREAMHOUSE_DUCKDB_EXTENSION_DIRECTORY"


class GoldTarget(StrEnum):
    """The dbt targets of ``dbt/profiles.yml``."""

    prod = "prod"
    ci = "ci"


def _checkout() -> Path | None:
    return SOURCE_CHECKOUT if (SOURCE_CHECKOUT / "dbt" / "dbt_project.yml").is_file() else None


@gold_app.command("build")
def build(
    target: Annotated[
        GoldTarget,
        typer.Option("--target", help="prod: the S3 lakehouse; ci: tests/fixtures/lakehouse."),
    ] = GoldTarget.prod,
    select: Annotated[
        str | None,
        typer.Option("--select", help="dbt selection, e.g. staging or marts.", show_default=False),
    ] = None,
    fixtures: Annotated[
        Path | None,
        typer.Option(
            "--fixtures",
            help="ci: the lakehouse to read; default tests/fixtures/lakehouse of the checkout.",
            show_default=False,
        ),
    ] = None,
    project_dir: Annotated[
        Path | None,
        typer.Option(
            "--project-dir",
            help="The dbt project; default: the checkout's dbt/, else ./dbt (/app/dbt).",
            show_default=False,
        ),
    ] = None,
) -> None:
    """Run ``dbt build`` on the Gold project; exit 0 if every model and test passed, 1 otherwise."""
    checkout = _checkout()
    project = (project_dir or (checkout / "dbt" if checkout else Path("dbt"))).resolve()
    extension_directory = os.environ.get(EXTENSION_DIRECTORY_ENV, "")
    s3: S3Settings | None = None
    reference_prefix: str | None = None
    if target is GoldTarget.ci:
        if fixtures is not None:
            lakehouse = fixtures.resolve()
        elif checkout is not None:
            lakehouse = checkout / "tests" / "fixtures" / "lakehouse"
        else:
            typer.echo(
                "gold build --target ci needs the lakehouse fixtures: run it from a repository "
                "checkout or pass --fixtures",
                err=True,
            )
            raise typer.Exit(code=1)
        if not lakehouse.is_dir():
            typer.echo(f"gold build: no fixtures directory at {lakehouse}", err=True)
            raise typer.Exit(code=1)
        # DuckDB's COPY ... TO writes the file but does not create its directory.
        gold = Path("target", "gold").resolve()
        gold.mkdir(parents=True, exist_ok=True)
        lakehouse_uri, aggregates_uri, external_root = str(lakehouse), str(lakehouse), str(gold)
    else:
        errors: list[str] = []
        s3 = load_settings(S3Settings, errors)
        location = load_settings(StreamingLocationSettings, errors)
        if s3 is None or location is None:
            for line in errors:
                typer.echo(line, err=True)
            raise typer.Exit(code=1)
        reference_prefix = location.reference_prefix
        lakehouse_uri = f"s3://{s3.lakehouse_bucket}"
        aggregates_uri = f"s3://{location.bucket}"
        external_root = f"{lakehouse_uri}/gold"

    from streamhouse.gold import dbt_runner

    name: Literal["prod", "ci"] = "ci" if target is GoldTarget.ci else "prod"
    code = dbt_runner.build_gold(
        target=name,
        select=select,
        project_dir=project,
        environ=dbt_runner.dbt_environment(
            s3,
            lakehouse_uri,
            aggregates_uri,
            external_root,
            extension_directory,
            reference_prefix=reference_prefix or dbt_runner.DEFAULT_REFERENCE_PREFIX,
        ),
    )
    if code != 0:
        typer.echo(f"gold build failed (target {name}): see dbt's output above", err=True)
        raise typer.Exit(code=code)
    typer.echo(f"gold build ok (target {name})")
