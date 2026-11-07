"""What a streaming query needs to know about its environment, in one immutable object."""

from __future__ import annotations

from dataclasses import dataclass

from streamhouse.config import KafkaSettings, S3Settings, StreamingSettings
from streamhouse.lakehouse.specs import TableSpec, table_uri


@dataclass(frozen=True)
class StreamingContext:
    """The settings of a streaming run and the S3 locations derived from them."""

    settings: StreamingSettings
    kafka: KafkaSettings
    s3: S3Settings

    def uri(self, spec: TableSpec) -> str:
        """The ``s3a://`` location of the table ``spec``."""
        return table_uri(self.settings, spec)

    def checkpoint(self, name: str) -> str:
        """The ``s3a://`` checkpoint location of the query called ``name``."""
        return f"s3a://{self.settings.bucket}/{self.settings.checkpoint_prefix}/{name}"

    def reference_uri(self, table: str) -> str:
        """The ``s3a://`` directory of the reference table ``table`` the producer exports."""
        return f"s3a://{self.settings.bucket}/{self.settings.reference_prefix}/{table}"


def kafka_client_options(ctx: StreamingContext) -> dict[str, str]:
    """The options every Kafka client of the job takes: Bronze's source and the DLQ sink.

    Only the broker address today. TLS/SASL options (``kafka.security.protocol``,
    ``kafka.sasl.*``) go here, once, when the broker needs them.
    """
    return {"kafka.bootstrap.servers": ctx.kafka.bootstrap_servers}
