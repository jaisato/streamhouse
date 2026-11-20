"""Command line interface for ``streamhouse parity`` (sample, expected, report).

Optional extras (DuckDB, PySpark, dbt) are imported lazily inside each command so importing
``streamhouse.cli`` works with only the core dependencies installed.
"""

from __future__ import annotations

import json
import os
import secrets
import shutil
import tempfile
from pathlib import Path
from typing import Annotated, Literal

import typer
from pydantic import SecretStr

from streamhouse.config import S3Settings, StreamingLocationSettings, load_settings

parity_app = typer.Typer(
    help="Exportar muestras de paridad, calcular el lado esperado y publicar el informe.",
    no_args_is_help=True,
)

DEFAULT_FIXTURES_DIR = Path("tests/fixtures/lakehouse")


@parity_app.command("sample")
def parity_sample(
    source: Annotated[
        Literal["fixtures", "lakehouse"],
        typer.Option("--source", help="Origen de la muestra: fixtures o lakehouse."),
    ] = "fixtures",
    from_iso: Annotated[
        str | None,
        typer.Option("--from", help="Inicio de la ventana UTC (ISO-8601)."),
    ] = None,
    to_iso: Annotated[
        str | None,
        typer.Option("--to", help="Fin exclusivo de la ventana UTC (ISO-8601)."),
    ] = None,
    out: Annotated[
        Path,
        typer.Option("--out", help="Directorio padre donde crear <sample_id>/."),
    ] = Path("target/parity"),
    fixtures_dir: Annotated[
        Path,
        typer.Option("--fixtures-dir", help="Ruta a tests/fixtures/lakehouse."),
    ] = DEFAULT_FIXTURES_DIR,
) -> None:
    """Exporta una muestra de Silver y referencia a Parquet con su manifiesto."""
    from streamhouse.parity.sample import (
        FIXTURES_END,
        FIXTURES_START,
        export_sample,
        parse_utc_iso,
    )

    if source == "fixtures":
        start = parse_utc_iso(from_iso) if from_iso is not None else FIXTURES_START
        end = parse_utc_iso(to_iso) if to_iso is not None else FIXTURES_END
        lakehouse_uri = str(fixtures_dir.resolve())
        s3: S3Settings | None = None
        reference_prefix = "reference"
    else:
        if from_iso is None or to_iso is None:
            typer.echo("Con --source lakehouse son obligatorios --from y --to", err=True)
            raise typer.Exit(code=2)
        start = parse_utc_iso(from_iso)
        end = parse_utc_iso(to_iso)
        errors: list[str] = []
        s3 = load_settings(S3Settings, errors)
        location = load_settings(StreamingLocationSettings, errors)
        if s3 is None or location is None:
            for line in errors:
                typer.echo(line, err=True)
            raise typer.Exit(code=1)
        lakehouse_uri = f"s3://{location.bucket}"
        reference_prefix = location.reference_prefix

    out.mkdir(parents=True, exist_ok=True)
    staging = Path(tempfile.mkdtemp(prefix=".sample-", dir=out))
    try:
        manifest = export_sample(
            lakehouse_uri=lakehouse_uri,
            out=staging,
            start=start,
            end=end,
            source=source,
            s3=s3,
            reference_prefix=reference_prefix,
        )
        final_dir = out / manifest.sample_id
        if final_dir.exists():
            shutil.rmtree(final_dir)
        staging.rename(final_dir)
    except ValueError as error:
        shutil.rmtree(staging, ignore_errors=True)
        typer.echo(str(error), err=True)
        raise typer.Exit(code=1) from None
    except Exception:
        shutil.rmtree(staging, ignore_errors=True)
        raise

    typer.echo(manifest.sample_id)


def _local_spark_session(work: Path) -> object:
    """Start a local Delta Spark session for ``parity expected`` (requires ``streaming`` extra)."""
    from streamhouse.config import StreamingSettings
    from streamhouse.streaming.session import build_spark_session
    from streamhouse.streaming.versions import SPARK_PACKAGES

    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    settings = StreamingSettings(control_token=SecretStr(secrets.token_hex(10))).model_copy(
        update={"master": "local[2]"}
    )
    s3 = S3Settings(
        endpoint="http://127.0.0.1:1",
        access_key=SecretStr(secrets.token_hex(10)),
        secret_key=SecretStr(secrets.token_hex(20)),
    )
    session = build_spark_session(
        settings,
        s3,
        "streamhouse-parity-expected",
        packages=SPARK_PACKAGES,
        warehouse=work / "warehouse",
    )
    session.conf.set("spark.databricks.delta.snapshotPartitions", "2")
    return session


@parity_app.command("expected")
def parity_expected(
    sample: Annotated[
        Path,
        typer.Option("--sample", help="Directorio de la muestra con manifest.json."),
    ],
    out: Annotated[
        Path | None,
        typer.Option(
            "--out",
            help="Directorio donde escribir expected.json (por defecto --sample).",
        ),
    ] = None,
) -> None:
    """Calcula expected.json en local con Spark y dbt-duckdb sobre una muestra."""
    try:
        from pyspark.sql import SparkSession

        from streamhouse.parity.expected import compute_expected
    except ImportError:
        typer.echo(
            "streamhouse parity expected requiere el extra streaming (PySpark y delta-spark). "
            "Instálalo con `uv sync --locked --extra streaming --extra quality`.",
            err=True,
        )
        raise typer.Exit(code=2) from None

    target_dir = out if out is not None else sample
    with tempfile.TemporaryDirectory(prefix="streamhouse-parity-spark-") as work:
        spark = _local_spark_session(Path(work))
        assert isinstance(spark, SparkSession)  # noqa: S101
        try:
            compute_expected(sample, target_dir, spark=spark)
        finally:
            spark.stop()
    typer.echo(str((target_dir / "expected.json").resolve()))


@parity_app.command("report")
def parity_report(
    parity: Annotated[
        Path,
        typer.Option("--parity", help="Fichero parity.json generado por el job."),
    ],
    manifest: Annotated[
        Path,
        typer.Option("--manifest", help="Fichero manifest.json de la muestra."),
    ],
    doc: Annotated[
        Path | None,
        typer.Option("--doc", help="Documento Markdown que actualizar entre marcadores."),
    ] = None,
    run_url: Annotated[
        str | None,
        typer.Option("--run-url", help="URL de la ejecución del job (opcional)."),
    ] = None,
) -> None:
    """Renderiza la tabla de paridad y opcionalmente actualiza un documento Markdown."""
    from streamhouse.parity.compare import ParityResult
    from streamhouse.parity.report import render_table, update_doc
    from streamhouse.parity.sample import SampleManifest

    raw = json.loads(parity.read_text(encoding="utf-8"))
    result_data = raw.get("result", raw)
    result = ParityResult.from_dict(result_data)
    loaded_manifest = SampleManifest.read(manifest)
    if result.manifest_sha256 != loaded_manifest.sha256():
        typer.echo(
            "El manifest_sha256 de parity.json no coincide con manifest.json: "
            f"{result.manifest_sha256} != {loaded_manifest.sha256()}",
            err=True,
        )
        raise typer.Exit(code=3)
    table = render_table(result, loaded_manifest, run_url=run_url)
    if doc is not None:
        update_doc(doc, table)
        typer.echo(f"Actualizado {doc}")
    else:
        typer.echo(table)
