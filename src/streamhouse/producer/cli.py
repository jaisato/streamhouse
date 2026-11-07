"""``streamhouse topics init`` and ``streamhouse produce``.

This module only parses options, loads settings and wires objects; the work is in
:mod:`streamhouse.ops.topics` and :mod:`streamhouse.producer.runner`. Both commands import the
Kafka, Parquet and YAML libraries (the ``producer`` extra) inside the function, so that importing
the CLI works without them.
"""

from __future__ import annotations

import json
import re
import secrets
import signal
import threading
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from types import FrameType
from typing import Annotated
from urllib.parse import urlsplit

import typer

from streamhouse.config import KafkaSettings, ProducerSettings, S3Settings, load_settings
from streamhouse.contracts.topics import ALL_TOPICS

#: A run id names a directory of the manifest: one safe path segment, never ``.`` or ``..``.
_RUN_ID = re.compile(r"[A-Za-z0-9._-]{1,64}")
_RUN_ID_ERROR = (
    "--run-id: solo letras, dígitos, «.», «_» y «-», de 1 a 64 caracteres, y no solo puntos"
)
#: What the error of a fleet too large says about the default configuration (measured).
_MAX_RATE_HINT = "≈ 2 500 ev/s con la configuración por defecto"

topics_app = typer.Typer(help="Manage the Kafka topics.", no_args_is_help=True)


def _fail(lines: list[str]) -> typer.Exit:
    """Print ``lines`` to stderr and return the exit that ends the command with code 1."""
    for line in lines:
        typer.echo(line, err=True)
    return typer.Exit(code=1)


@topics_app.command("init")
def topics_init() -> None:
    """Create the platform's Kafka topics (the dead-letter topic included); safe to repeat."""
    from streamhouse.ops.topics import TopicProvisioningError, ensure_topics

    kafka = KafkaSettings()
    try:
        created = ensure_topics(kafka.bootstrap_servers, ALL_TOPICS)
    except TopicProvisioningError as error:
        raise _fail([str(error)]) from None
    for spec in ALL_TOPICS:
        typer.echo(f"{'creado' if spec.name in created else 'ya existía'} {spec.name}")


def _spaced(number: int) -> str:
    """Write ``number`` with a space between groups of three digits (``9 999``)."""
    return f"{number:,}".replace(",", " ")


def _parse_instant(option: str, text: str) -> datetime:
    """Parse an ISO-8601 instant with a UTC offset (``Z`` allowed), or fail with a clear line."""
    try:
        value = datetime.fromisoformat(text)
    except ValueError:
        raise _fail([f"{option}: «{text}» no es una fecha ISO-8601"]) from None
    if value.utcoffset() is None:
        raise _fail([f"{option}: «{text}» no tiene zona horaria; añade Z o un desfase como +02:00"])
    return value


def _manifest_target(location: str) -> tuple[str, bool]:
    """Return the base URI for the manifest writer and whether it lives on S3.

    ``s3://bucket/prefix`` becomes ``bucket/prefix`` (the form pyarrow's S3 filesystem takes), a
    URI of another scheme is kept, and a plain path is made absolute because pyarrow rejects
    relative ones.
    """
    if location.startswith("s3://"):
        parts = urlsplit(location)
        return "/".join(part for part in (parts.netloc, parts.path.strip("/")) if part), True
    if "://" in location:
        return location, False
    return str(Path(location).resolve()), False


def _stop_on_signals(stop: threading.Event) -> Callable[[], None]:
    """Make SIGTERM and SIGINT set ``stop``; return the function that restores the old handlers."""

    def handler(_number: int, _frame: FrameType | None) -> None:
        stop.set()

    previous = {
        number: signal.signal(number, handler) for number in (signal.SIGTERM, signal.SIGINT)
    }

    def restore() -> None:
        for number, old in previous.items():
            signal.signal(number, old)

    return restore


def produce(
    rate: Annotated[
        float, typer.Option("--rate", help="Target events per second the fleet is sized for.")
    ] = 50,
    duration: Annotated[
        float | None, typer.Option("--duration", help="Seconds to run; omit to run until stopped.")
    ] = None,
    seed: Annotated[int, typer.Option("--seed", help="Seed of the fleet and of the faults.")] = 42,
    faults: Annotated[
        Path | None,
        typer.Option(
            "--faults",
            exists=True,
            dir_okay=False,
            help="YAML with fault rates and the burst schedule; omit for the documented defaults.",
        ),
    ] = None,
    manifest: Annotated[
        str,
        typer.Option(
            "--manifest",
            help="Where to write the manifest: a directory, a URI or s3://bucket/path.",
        ),
    ] = "manifests",
    reference: Annotated[
        str | None,
        typer.Option(
            "--reference",
            help=(
                "Where to write the reference tables of the network (charge_points, sites, "
                "tariffs) as Parquet: a directory, a URI or s3://bucket/path. Default: "
                "s3://<bucket of the manifest>/reference when the manifest is on S3, else "
                "./reference."
            ),
        ),
    ] = None,
    no_reference: Annotated[
        bool,
        typer.Option("--no-reference", help="Do not export the reference tables."),
    ] = False,
    run_id: Annotated[
        str | None,
        typer.Option(
            "--run-id",
            help="Run identifier, used once; default: the UTC start time plus 6 random hex digits.",
        ),
    ] = None,
    backfill_from: Annotated[
        str | None,
        typer.Option("--backfill-from", help="Start of a backfill (ISO-8601 with time zone)."),
    ] = None,
    backfill_to: Annotated[
        str | None,
        typer.Option("--backfill-to", help="End of a backfill (ISO-8601 with time zone)."),
    ] = None,
) -> None:
    """Simulate the charging network and publish its events to Kafka; print the totals as JSON.

    Real time by default, until --duration or SIGTERM/SIGINT; with --backfill-from and
    --backfill-to, that interval as fast as Kafka accepts it. Before producing, the reference tables
    of the network are written as Parquet (see --reference, --no-reference). Exit code 1 if any
    record was not delivered.
    """
    import yaml

    from streamhouse.producer.faults import FaultConfig
    from streamhouse.producer.manifest import ManifestExistsError, ManifestWriter, s3_filesystem
    from streamhouse.producer.network import MAX_CHARGE_POINTS_PER_REGION
    from streamhouse.producer.runner import (
        ReferenceExportError,
        RunConfig,
        SystemClock,
        charge_points_in_busiest_region,
        run,
    )
    from streamhouse.producer.sinks import (
        DeliveryCallback,
        EventSink,
        KafkaSink,
        kafka_producer_config,
    )

    if run_id is not None and (not _RUN_ID.fullmatch(run_id) or not run_id.strip(".")):
        raise _fail([_RUN_ID_ERROR])
    if (backfill_from is None) != (backfill_to is None):
        raise _fail(["--backfill-from y --backfill-to deben darse juntas o ninguna"])
    start = None if backfill_from is None else _parse_instant("--backfill-from", backfill_from)
    end = None if backfill_to is None else _parse_instant("--backfill-to", backfill_to)

    try:
        fault_config = FaultConfig() if faults is None else FaultConfig.from_yaml(faults)
    except (ValueError, yaml.YAMLError) as error:
        raise _fail([f"{faults}: {error}"]) from None

    base_uri, on_s3 = _manifest_target(manifest)
    if no_reference and reference is not None:
        raise _fail(["--reference y --no-reference son excluyentes"])
    if reference == "":
        raise _fail(["--reference: la ruta está vacía; usa --no-reference para no exportar"])
    reference_base: str | None = None
    reference_on_s3 = False
    if not no_reference:
        # By default the tables go next to the manifest: the same bucket on S3, else ./reference.
        default = f"s3://{base_uri.split('/')[0]}/reference" if on_s3 else "reference"
        reference_base, reference_on_s3 = _manifest_target(reference or default)
    errors: list[str] = []
    kafka = load_settings(KafkaSettings, errors)
    producer = load_settings(ProducerSettings, errors)
    needs_s3 = on_s3 or reference_on_s3
    s3 = load_settings(S3Settings, errors) if needs_s3 else None
    if kafka is None or producer is None or (needs_s3 and s3 is None):
        raise _fail(errors)

    # The suffix only makes two producers started in the same second differ; it is not a secret.
    filesystem = None if s3 is None else s3_filesystem(s3)
    run_id = run_id or f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{secrets.token_hex(3)}"
    try:
        config = RunConfig(
            target_eps=rate,
            duration_s=duration,
            seed=seed,
            faults=fault_config,
            burst=fault_config.burst,
            backfill_from=start,
            backfill_to=end,
            run_id=run_id,
            producer_id=producer.producer_id,
            pepper=producer.pepper.get_secret_value().encode(),
            reference_uri=reference_base,
            reference_filesystem=filesystem if reference_on_s3 else None,
        )
    except ValueError as error:
        raise _fail([str(error)]) from None
    needed = charge_points_in_busiest_region(config)
    if needed > MAX_CHARGE_POINTS_PER_REGION:
        raise _fail(
            [
                f"la tasa {rate:g} exige {_spaced(needed)} puntos de carga en la región más "
                f"poblada; el máximo es {_spaced(MAX_CHARGE_POINTS_PER_REGION)} ({_MAX_RATE_HINT})"
            ]
        )

    stop = threading.Event()

    def sink_factory(on_delivery: DeliveryCallback) -> EventSink:
        client = kafka_producer_config(kafka.bootstrap_servers, producer.producer_id)
        return KafkaSink(client, on_delivery, should_stop=stop.is_set)

    writer = ManifestWriter(run_id, base_uri, filesystem if on_s3 else None)
    try:
        writer.ensure_unused()  # fail before producing anything
    except ManifestExistsError as error:
        raise _fail([str(error)]) from None
    restore = _stop_on_signals(stop)
    try:
        stats = run(config, sink_factory, writer, SystemClock(), stop)
    except (ManifestExistsError, ReferenceExportError) as error:
        raise _fail([str(error)]) from None
    finally:
        restore()
    typer.echo(json.dumps(asdict(stats)))
    if stats.failed > 0:
        raise typer.Exit(code=1)
