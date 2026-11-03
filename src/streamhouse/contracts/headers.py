"""Kafka message headers: what a consumer can learn about a message without parsing its value."""

from __future__ import annotations

from streamhouse.contracts.events import Event


def build_headers(
    event: Event, producer_id: str, trace_id: str | None = None
) -> list[tuple[str, bytes]]:
    """Return the headers of the message that carries ``event``, with UTF-8 bytes as values.

    The order is fixed: ``schema_version`` and ``event_type`` repeat what the value says, so a
    consumer can route or reject a message without decoding it; ``content_type`` names the encoding
    of the value; ``producer_id`` says who sent it; and ``trace_id`` closes the list, but only when
    it is not ``None``: any text, an empty one included, is written as a header. The version is the
    one the event carries, which is not always the one this code writes.
    """
    headers = [
        ("schema_version", event.schema_version.encode("utf-8")),
        ("event_type", event.event_type.value.encode("utf-8")),
        ("content_type", b"application/json"),
        ("producer_id", producer_id.encode("utf-8")),
    ]
    if trace_id is not None:
        headers.append(("trace_id", trace_id.encode("utf-8")))
    return headers
