"""The context composes the S3 locations every streaming query uses."""

from __future__ import annotations

import dataclasses

import pytest

from streamhouse.config import KafkaSettings, S3Settings, StreamingSettings
from streamhouse.lakehouse.tables import BRONZE_EVENTS
from streamhouse.streaming.context import StreamingContext, kafka_client_options


@pytest.fixture
def ctx(streaming_settings: StreamingSettings, s3_settings: S3Settings) -> StreamingContext:
    return StreamingContext(
        settings=streaming_settings.model_copy(
            update={"bucket": "lake", "checkpoint_prefix": "cp"}
        ),
        kafka=KafkaSettings(bootstrap_servers="broker:9092", _env_file=None),
        s3=s3_settings,
    )


def test_uri_is_the_table_location_in_the_bucket(ctx: StreamingContext) -> None:
    assert ctx.uri(BRONZE_EVENTS) == "s3a://lake/bronze/events"


def test_checkpoint_lives_under_the_checkpoint_prefix(ctx: StreamingContext) -> None:
    assert ctx.checkpoint("bronze") == "s3a://lake/cp/bronze"


def test_reference_uri_is_the_table_directory_under_the_reference_prefix(
    ctx: StreamingContext,
) -> None:
    assert ctx.reference_uri("charge_points") == "s3a://lake/reference/charge_points"
    other = dataclasses.replace(
        ctx, settings=ctx.settings.model_copy(update={"reference_prefix": "ref-2"})
    )
    assert other.reference_uri("sites") == "s3a://lake/ref-2/sites"


def test_the_context_is_frozen(ctx: StreamingContext) -> None:
    with pytest.raises(dataclasses.FrozenInstanceError):
        ctx.kafka = KafkaSettings(_env_file=None)  # type: ignore[misc]


def test_kafka_client_options_carry_the_broker_of_the_settings(ctx: StreamingContext) -> None:
    # Every Kafka client of the job (Bronze's source, the DLQ sink) takes these: one place for
    # TLS/SASL once the broker needs them.
    assert kafka_client_options(ctx) == {"kafka.bootstrap.servers": "broker:9092"}
