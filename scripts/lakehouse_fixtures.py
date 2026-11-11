"""Write the small, deterministic lakehouse that dbt's ``ci`` target and the GX tests read.

    uv run python scripts/lakehouse_fixtures.py --out tests/fixtures/lakehouse

The tables are written with the project's Spark (``local[2]``, the session of the unit tests) and
created with ``ensure_table``, so each Delta table has its spec's schema, partitioning and the
legacy protocol (1, 2) DuckDB reads. Under ``--out``:

* ``bronze/events``, ``silver/{meter_values,session_started,session_ended,payment_receipts,
  quarantine}``, ``aggregates/{cp_metrics_1m,charging_sessions}``: Delta tables;
* ``reference/{charge_points,sites,tariffs}/part-00000.parquet``: ``export_reference`` of the
  network of seed :data:`SEED`;
* :data:`HOLDERS_FILE`: what the portability tests need of the two holders (below).

Content. Three UTC days, 2026-11-01 to 2026-11-03; every day has one complete session in each of
the six regions (on the charge point ``CP-ES-<region>-0001``, connector 1, starting at 08:00 UTC
plus one hour per region in the order of ``Region``, three minutes long, a reading every 30 s), and
the pinned cases and the holders' sessions below come on top (the pinned cases on
``CP-ES-<region>-0002`` unless said otherwise). The events are real contract events
(``streamhouse.contracts``): Bronze holds their wire JSON, Silver their typed columns, with the
same Kafka coordinates; two malformed records go to Bronze and to the
quarantine (``INVALID_JSON`` on 2026-11-01, ``VALIDATION_FAILED`` on 2026-11-02, reason and detail
from the real decoder). ``cp_metrics_1m`` is the real ``cp_metrics`` over Silver's readings;
``charging_sessions`` the real ``session_rows`` merged as the streaming query merges them, in two
``MERGE`` commits. Every id and instant is fixed, every power a multiple of 120 W (so readings and
averages are exact), so a regeneration gives the same rows; only the Delta logs' timestamps and
file names change. One Parquet file per partition, zstd, without dictionaries, with statistics cut
to 32 characters and without size statistics, and no ``.crc`` files: the tree stays under 300 KB.

Pinned cases (:data:`PINNED` names the session id of each; the README lists them):

* ``complete``: the regular MAD session of 2026-11-01 (start, readings, end, receipt);
* ``midnight``: BCN, connector 2, 2026-11-01 23:58 to 2026-11-02 00:01; its minutes are on both
  dates, ``start_date`` is 2026-11-01;
* ``orphan_end``: VLC, 2026-11-02 14:00 to 14:03, readings and an end but no start: the row has
  ``started_at`` from the end, no ``pepper_version``/``id_tag_type``/``meter_start_wh``, no receipt;
* ``receipt_first``: SVQ, a receipt at 2026-11-02 15:03:30 whose start and end have not arrived:
  ``started_at`` and ``start_date`` NULL (the NULL partition);
* ``late_completion``: BIO, 2026-11-03 16:00 to 16:03; its end and receipt were produced late
  (23:51) and are merged in a second commit: in version 1 of ``charging_sessions`` the row has no
  end, in version 2 it is complete (:data:`FIRST_MERGE_AT`, :data:`SECOND_MERGE_AT`);
* ``unknown_charge_point``: ZAZ, 2026-11-03 17:00 to 17:03 on :data:`UNKNOWN_CHARGE_POINT`, which
  the reference lacks: ``site_id`` NULL;
* ``zero_energy_minute``: MAD, 2026-11-03 18:00 to 18:03, power 0 and a flat meter in the minute
  18:02: that ``cp_metrics_1m`` row has ``samples`` 2 and ``energy_wh`` 0.

The holders (:data:`HOLDER_A`, :data:`HOLDER_B`): two drivers of fixed pseudonyms for the tests of
``streamhouse.api.portability``, on AC charge points no other session uses (the A on
``CP-ES-MAD-0003``, the B on ``CP-ES-BIO-0003``). Each has two complete sessions on 2026-11-02 of
40 readings (19.5 minutes): the A's at 10:00 and at 23:50, which crosses midnight, the B's at 10:00
(all its events tie with the A's: only ``event_id`` orders them) and at 18:00. A regular session of
the A on 2026-11-01 at 11:00 makes the A the driver with the most sessions (three; every other
driver has one, the B two). Five readings without a session or a driver (power 0, the meter where
the session left it) follow the A's session of 10:00 on its connector. :data:`HOLDERS_FILE` gives
the pseudonyms, the session ids and the rows of each holder per Silver table, and the tied instant.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import sys
import tempfile
import zlib
from collections import Counter
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from enum import Enum
from pathlib import Path
from types import MappingProxyType
from typing import Any, cast
from uuid import UUID

from delta.tables import DeltaTable
from pydantic import SecretStr
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from streamhouse.config import S3Settings, StreamingSettings
from streamhouse.contracts.enums import (
    EventType,
    IdTagType,
    PaymentMethod,
    PaymentStatus,
    StopReason,
)
from streamhouse.contracts.events import (
    SCHEMA_VERSION,
    MeterValues,
    MeterValuesPayload,
    PaymentReceipt,
    PaymentReceiptPayload,
    SessionEnded,
    SessionEndedPayload,
    SessionStarted,
    SessionStartedPayload,
)
from streamhouse.contracts.headers import build_headers
from streamhouse.contracts.serde import decode_event_result, encode_event
from streamhouse.contracts.topics import TopicSpec, key_for, topic_for
from streamhouse.lakehouse import duck
from streamhouse.lakehouse.specs import (
    BRONZE_EVENTS,
    CHARGING_SESSIONS,
    CP_METRICS_1M,
    SILVER_BY_TYPE,
    SILVER_METER_VALUES,
    SILVER_PAYMENT_RECEIPTS,
    SILVER_QUARANTINE,
    SILVER_SESSION_ENDED,
    SILVER_SESSION_STARTED,
    TableSpec,
)
from streamhouse.lakehouse.tables import ensure_table
from streamhouse.producer.network import ChargePoint, Network, Region, build_network
from streamhouse.producer.pseudonym import PEPPER_VERSION, pseudonymize
from streamhouse.producer.reference import export_reference
from streamhouse.producer.tariffs import TARIFFS, price_session
from streamhouse.streaming.aggregations.cp_metrics_1m import cp_metrics
from streamhouse.streaming.aggregations.sessions import session_rows, union_kinds
from streamhouse.streaming.session import build_spark_session
from streamhouse.streaming.versions import SPARK_PACKAGES

#: The seed of the network whose reference tables are exported.
SEED = 42
#: The three UTC days of the fixtures.
DAYS: tuple[date, ...] = (date(2026, 11, 1), date(2026, 11, 2), date(2026, 11, 3))
#: The Delta tables written, in the order they are written.
DELTA_TABLES: tuple[TableSpec, ...] = (
    BRONZE_EVENTS,
    SILVER_METER_VALUES,
    SILVER_SESSION_STARTED,
    SILVER_SESSION_ENDED,
    SILVER_PAYMENT_RECEIPTS,
    SILVER_QUARANTINE,
    CP_METRICS_1M,
    CHARGING_SESSIONS,
)
#: The reference tables of ``export_reference``, one Parquet file each.
REFERENCE_TABLES: tuple[str, ...] = ("charge_points", "sites", "tariffs")
#: A charge point of a well-formed id that the network (and so the reference) does not have.
UNKNOWN_CHARGE_POINT = "CP-ES-ZAZ-0999"
#: When the two ``MERGE`` commits of ``charging_sessions`` ran (their ``updated_at``).
FIRST_MERGE_AT = datetime(2026, 11, 3, 23, 50, tzinfo=UTC)
SECOND_MERGE_AT = datetime(2026, 11, 3, 23, 55, tzinfo=UTC)
#: When the late end and receipt of ``late_completion`` were produced.
LATE_PRODUCED_AT = datetime(2026, 11, 3, 23, 51, tzinfo=UTC)
#: The ``producer_id`` header of every record and the pepper of the pseudonyms (not a secret: the
#: fixtures' drivers are as fictitious as the network).
PRODUCER_ID = "lakehouse-fixtures"
PEPPER = b"lakehouse-fixtures"
#: The tolerance ``cp_metrics`` is given (the streaming default); a batch ignores it anyway.
WINDOW_WATERMARK = "10 minutes"

_READING_EVERY = timedelta(seconds=30)
_SESSION_LENGTH = timedelta(minutes=3)
#: The two holders of the portability tests (``streamhouse.api.portability``): fixed pseudonyms of
#: the shape of a real one (64 lowercase hexadecimal digits), so that a test can name them.
HOLDER_A = "a" * 64
HOLDER_B = "b" * 64
#: Where the tests read what they need of the holders, next to the tables.
HOLDERS_FILE = "holders.json"
#: The network driver (of the 50) whose id tag type and tariff each holder's sessions carry: two
#: that no other session uses.
_HOLDER_DRIVERS = {HOLDER_A: 48, HOLDER_B: 49}
#: The holders' sessions of 2026-11-02 last 40 readings, one every 30 s.
_HOLDER_SESSION_LENGTH = 39 * _READING_EVERY
#: The readings without a driver (an idle connector) after a session of the holder A.
_DRIVERLESS_READINGS = 5
#: The delays of a record after its event: produced (the Kafka timestamp), ingested into Bronze,
#: processed into Silver.
_PRODUCED_AFTER = timedelta(milliseconds=200)
_INGESTED_AFTER = timedelta(seconds=2)
_PROCESSED_AFTER = timedelta(seconds=3)
_RECEIPT_AFTER = timedelta(seconds=30)
_METER_BASE_WH = 1_000_000
#: Watts by the charging current of the model, a multiple of 120 W: 30 s add ``power / 120`` Wh.
_POWER_W = {"AC": 7_200, "DC": 48_000}
_VOLTAGE_V = {"AC": 230.0, "DC": 400.0}
_PAYMENT_METHOD = {
    IdTagType.RFID: PaymentMethod.RFID_CONTRACT,
    IdTagType.APP: PaymentMethod.APP_WALLET,
    IdTagType.PLUG_AND_CHARGE: PaymentMethod.CARD,
}

STARTED, ENDED, RECEIPT = "started", "ended", "receipt"
ALL_KINDS = frozenset({STARTED, ENDED, RECEIPT})


def _uuid7(at: datetime, sequence: int) -> UUID:
    """A UUIDv7 with the millisecond of ``at`` and ``sequence`` as its random bits: fixed ids."""
    millis = int(at.timestamp() * 1000)
    return UUID(int=(millis << 80) | (0x7 << 76) | (0b10 << 62) | sequence)


@dataclass(frozen=True)
class SessionPlan:
    """One session of the fixtures: where, when and which of its events exist.

    ``kinds`` are the session events written (start, end, receipt); ``readings`` whether it sends
    meter values; ``late`` whether its end and receipt are produced late (the second merge);
    ``flat_minute`` the minute (0 to 3 from the start) with power 0 and a flat meter; ``holder``
    the pseudonym of a holder's session, instead of its driver's; ``length`` from start to end, a
    reading every 30 s; ``idle_readings`` how many readings without a session or a driver (power 0,
    the meter where the session left it) follow the end on the same connector.
    """

    number: int
    case: str | None
    charge_point_id: str
    start: datetime
    kinds: frozenset[str] = ALL_KINDS
    readings: bool = True
    late: bool = False
    flat_minute: int | None = None
    connector_id: int = 1
    payment_status: PaymentStatus = PaymentStatus.CAPTURED
    holder: str | None = None
    length: timedelta = _SESSION_LENGTH
    idle_readings: int = 0

    @property
    def session_id(self) -> UUID:
        return _uuid7(self.start, 0x5E55_0000_0000 + self.number)

    @property
    def end(self) -> datetime:
        return self.start + self.length

    @property
    def region(self) -> str:
        return self.charge_point_id.split("-")[2]


def _at(day: date, hour: int, minute: int = 0) -> datetime:
    return datetime(day.year, day.month, day.day, hour, minute, tzinfo=UTC)


def _plans() -> tuple[SessionPlan, ...]:
    regular = [
        SessionPlan(
            number=day_index * len(Region) + region_index,
            case="complete" if (day_index, region) == (0, Region.MAD) else None,
            charge_point_id=f"CP-ES-{region.value}-0001",
            start=_at(day, 8 + region_index),
            payment_status=(
                PaymentStatus.FAILED
                if (day_index, region) == (2, Region.VLC)
                else PaymentStatus.CAPTURED
            ),
        )
        for day_index, day in enumerate(DAYS)
        for region_index, region in enumerate(Region)
    ]
    first = len(regular)
    pinned = [
        SessionPlan(first, "midnight", "CP-ES-BCN-0002", _at(DAYS[0], 23, 58), connector_id=2),
        SessionPlan(
            first + 1, "orphan_end", "CP-ES-VLC-0002", _at(DAYS[1], 14), kinds=frozenset({ENDED})
        ),
        SessionPlan(
            first + 2,
            "receipt_first",
            "CP-ES-SVQ-0002",
            _at(DAYS[1], 15),
            kinds=frozenset({RECEIPT}),
            readings=False,
        ),
        SessionPlan(first + 3, "late_completion", "CP-ES-BIO-0002", _at(DAYS[2], 16), late=True),
        SessionPlan(first + 4, "unknown_charge_point", UNKNOWN_CHARGE_POINT, _at(DAYS[2], 17)),
        SessionPlan(
            first + 5, "zero_energy_minute", "CP-ES-MAD-0002", _at(DAYS[2], 18), flat_minute=2
        ),
    ]

    # The holders' sessions, on AC points that no other session uses: the A's on CP-ES-MAD-0003,
    # the B's on CP-ES-BIO-0003. Two of each on 2026-11-02 last 40 readings (the A's of 23:50
    # crosses midnight; each holder has one at 10:00, whose events all tie); a regular one of the A
    # on 2026-11-01 makes the A the driver with the most sessions.
    def held(
        number: int,
        holder: str,
        charge_point_id: str,
        start: datetime,
        length: timedelta = _HOLDER_SESSION_LENGTH,
        idle: int = 0,
    ) -> SessionPlan:
        return SessionPlan(
            number, None, charge_point_id, start, holder=holder, length=length, idle_readings=idle
        )

    first_held = first + len(pinned)
    a_point, b_point = "CP-ES-MAD-0003", "CP-ES-BIO-0003"
    held_plans = [
        held(first_held, HOLDER_A, a_point, _at(DAYS[0], 11), length=_SESSION_LENGTH),
        held(first_held + 1, HOLDER_A, a_point, _at(DAYS[1], 10), idle=_DRIVERLESS_READINGS),
        held(first_held + 2, HOLDER_A, a_point, _at(DAYS[1], 23, 50)),
        held(first_held + 3, HOLDER_B, b_point, _at(DAYS[1], 10)),
        held(first_held + 4, HOLDER_B, b_point, _at(DAYS[1], 18)),
    ]
    return (*regular, *pinned, *held_plans)


#: Every session of the fixtures, the regular ones first.
PLANS: tuple[SessionPlan, ...] = _plans()
#: The session id of each pinned case.
PINNED: Mapping[str, str] = MappingProxyType(
    {plan.case: str(plan.session_id) for plan in PLANS if plan.case is not None}
)

AnyEvent = MeterValues | SessionStarted | SessionEnded | PaymentReceipt


@dataclass(frozen=True)
class Rejected:
    """A malformed record: what Bronze holds and the quarantine says of it."""

    topic: TopicSpec
    key: str
    value: bytes
    produced_at: datetime
    reason: str
    detail: str


@dataclass(frozen=True)
class Record:
    """A Kafka record as Bronze stores it, with its event (or its rejection)."""

    topic: str
    partition: int
    offset: int
    kafka_timestamp: datetime
    key: str
    value: bytes
    headers: tuple[tuple[str, str], ...]
    event: AnyEvent | None = None
    rejected: Rejected | None = None

    @property
    def ingested_at(self) -> datetime:
        return self.kafka_timestamp + _INGESTED_AFTER

    @property
    def processed_at(self) -> datetime:
        return self.ingested_at + _PROCESSED_AFTER


@dataclass(frozen=True)
class Fixtures:
    """Everything the tables are made of; built without Spark by :func:`build_fixtures`."""

    network: Network
    events: tuple[AnyEvent, ...]
    rejected: tuple[Rejected, ...]
    records: tuple[Record, ...] = field(repr=False)
    late_event_ids: frozenset[UUID]


class _Ids:
    """Event ids in creation order: the instant of the event and a running number."""

    def __init__(self) -> None:
        self.count = 0

    def __call__(self, at: datetime) -> UUID:
        self.count += 1
        return _uuid7(at, self.count)


def _charge_point(network: Network, charge_point_id: str) -> tuple[str, str]:
    """The current (AC/DC) and firmware of a charge point; the unknown one is a DC point."""
    found: dict[str, ChargePoint] = {cp.charge_point_id: cp for cp in network.charge_points}
    if charge_point_id in found:
        return found[charge_point_id].model.current, found[charge_point_id].firmware_version
    return "DC", "3.2.1"


def _session_events(
    plan: SessionPlan, network: Network, ids: _Ids
) -> tuple[list[AnyEvent], set[UUID]]:
    """The events of one session (readings, start, end, receipt, idle readings) and the late ids."""
    number = plan.number if plan.holder is None else _HOLDER_DRIVERS[plan.holder]
    driver = network.drivers[number % len(network.drivers)]
    pseudo = pseudonymize(driver.id_tag, PEPPER) if plan.holder is None else plan.holder
    tariff = TARIFFS[driver.tariff_id]
    current, _ = _charge_point(network, plan.charge_point_id)
    power = _POWER_W[current]
    voltage = _VOLTAGE_V[current]
    meter_start = _METER_BASE_WH + 10_000 * plan.number
    envelope: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "charge_point_id": plan.charge_point_id,
        "connector_id": plan.connector_id,
    }

    def stamped(at: datetime) -> dict[str, Any]:
        produced = at + _PRODUCED_AFTER
        return {**envelope, "event_id": ids(at), "event_time": at, "produced_at": produced}

    events: list[AnyEvent] = []
    meter = meter_start
    steps = int(plan.length / _READING_EVERY)
    for step in range(steps + 1):
        at = plan.start + step * _READING_EVERY
        flat = plan.flat_minute is not None and (at - plan.start) // timedelta(minutes=1) == (
            plan.flat_minute
        )
        watts = 0 if flat else power
        meter += 0 if step == 0 else watts // 120
        if plan.readings:
            soc = 20.0 + 2 * step if current == "DC" else None
            payload = MeterValuesPayload(
                session_id=plan.session_id,
                driver_pseudo_id=pseudo,
                meter_wh=meter,
                power_w=float(watts),
                voltage_v=voltage,
                current_a=round(watts / voltage, 1),
                soc_pct=soc,
                temperature_c=24.5,
            )
            events.append(
                MeterValues(**stamped(at), event_type=EventType.MeterValues, payload=payload)
            )
    meter_stop = meter
    energy_kwh = (Decimal(meter_stop - meter_start) / 1000).quantize(Decimal("0.001"))
    price = price_session(tariff, energy_kwh, Decimal(plan.length.seconds) / 60)
    late: set[UUID] = set()
    if STARTED in plan.kinds:
        start = SessionStartedPayload(
            session_id=plan.session_id,
            driver_pseudo_id=pseudo,
            pepper_version=PEPPER_VERSION,
            id_tag_type=driver.id_tag_type,
            meter_start_wh=meter_start,
            tariff_id=tariff.tariff_id,
        )
        events.append(
            SessionStarted(
                **stamped(plan.start), event_type=EventType.SessionStarted, payload=start
            )
        )
    if ENDED in plan.kinds:
        end = SessionEndedPayload(
            session_id=plan.session_id,
            driver_pseudo_id=pseudo,
            meter_stop_wh=meter_stop,
            stop_reason=StopReason.EVDisconnected,
            started_at=plan.start,
        )
        ended = SessionEnded(**stamped(plan.end), event_type=EventType.SessionEnded, payload=end)
        events.append(ended)
        if plan.late:
            late.add(ended.event_id)
    if RECEIPT in plan.kinds:
        receipt_at = plan.end + _RECEIPT_AFTER
        receipt = PaymentReceiptPayload(
            receipt_id=_uuid7(receipt_at, 0x0EC0_0000_0000 + plan.number),
            session_id=plan.session_id,
            driver_pseudo_id=pseudo,
            energy_kwh=energy_kwh,
            tariff_id=tariff.tariff_id,
            price_energy=price.energy,
            price_time=price.time,
            price_total=price.total,
            currency="EUR",
            vat_rate=tariff.vat_rate,
            payment_method=_PAYMENT_METHOD[driver.id_tag_type],
            status=plan.payment_status,
        )
        paid = PaymentReceipt(
            **stamped(receipt_at), event_type=EventType.PaymentReceipt, payload=receipt
        )
        events.append(paid)
        if plan.late:
            late.add(paid.event_id)
    for step in range(1, plan.idle_readings + 1):
        idle = MeterValuesPayload(
            meter_wh=meter_stop, power_w=0.0, voltage_v=voltage, current_a=0.0, temperature_c=24.5
        )
        events.append(
            MeterValues(
                **stamped(plan.end + step * _READING_EVERY),
                event_type=EventType.MeterValues,
                payload=idle,
            )
        )
    if plan.late:
        events = [
            e.model_copy(update={"produced_at": LATE_PRODUCED_AT}) if e.event_id in late else e
            for e in events
        ]
    return events, late


def _rejected() -> tuple[Rejected, ...]:
    """Two malformed records, with the reason and detail the real decoder gives them."""
    invalid = b'{"event_type": "MeterValues", "schema_version": "1.0", '
    negative = (
        b'{"event_id": "019a3ed0-6f00-7000-8000-00000000bad1", "event_type": "SessionStarted", '
        b'"schema_version": "1.0", "event_time": "2026-11-02T12:00:00Z", '
        b'"produced_at": "2026-11-02T12:00:00Z", "charge_point_id": "CP-ES-MAD-0001", '
        b'"connector_id": 1, "payload": {"session_id": "019a3ed0-6f00-7000-8000-00000000bad2", '
        b'"driver_pseudo_id": "' + b"0" * 64 + b'", "pepper_version": 1, '
        b'"id_tag_type": "RFID", "meter_start_wh": -5, "tariff_id": "AC_STANDARD"}}'
    )
    out: list[Rejected] = []
    for event_type, key, value, at in (
        (EventType.MeterValues, "CP-ES-MAD-0001", invalid, _at(DAYS[0], 12)),
        (EventType.SessionStarted, "CP-ES-MAD-0001", negative, _at(DAYS[1], 12)),
    ):
        result = decode_event_result(value)
        if result.reason is None:  # pragma: no cover - both are malformed by construction
            raise AssertionError(f"{value!r} decodes")
        detail = result.detail or ""
        out.append(Rejected(topic_for(event_type), key, value, at, result.reason.value, detail))
    return tuple(out)


def _records(events: Sequence[AnyEvent], rejected: Sequence[Rejected]) -> tuple[Record, ...]:
    """The Kafka records: partition by a CRC of the key, offsets in time order per partition."""
    drafts: list[tuple[TopicSpec, datetime, int, str, bytes, AnyEvent | None, Rejected | None]] = []
    for order, event in enumerate(events):
        produced = event.produced_at
        drafts.append(
            (
                topic_for(event.event_type),
                produced,
                order,
                key_for(event).decode(),
                encode_event(event),
                event,
                None,
            )
        )
    for order, bad in enumerate(rejected, start=len(drafts)):
        drafts.append((bad.topic, bad.produced_at, order, bad.key, bad.value, None, bad))
    drafts.sort(key=lambda d: (d[0].name, d[1], d[2]))
    offsets: dict[tuple[str, int], int] = {}
    records: list[Record] = []
    for topic, produced, _, key, value, source, reject in drafts:
        partition = zlib.crc32(key.encode()) % topic.partitions
        offset = offsets.get((topic.name, partition), 0)
        offsets[(topic.name, partition)] = offset + 1
        if source is not None:
            headers = build_headers(source, PRODUCER_ID)
        else:
            headers = [("content_type", b"application/json"), ("producer_id", PRODUCER_ID.encode())]
        records.append(
            Record(
                topic.name,
                partition,
                offset,
                produced,
                key,
                value,
                tuple((name, raw.decode()) for name, raw in headers),
                source,
                reject,
            )
        )
    return tuple(records)


def build_fixtures() -> Fixtures:
    """The events, rejections and Kafka records of the fixtures; the same on every call."""
    network = build_network(SEED, n_sites=12, cps_per_site=4, n_drivers=50)
    known = {cp.charge_point_id for cp in network.charge_points}
    missing = {p.charge_point_id for p in PLANS if p.case != "unknown_charge_point"} - known
    if missing:  # pragma: no cover - every region has a site of four points with this seed
        raise AssertionError(f"the network of seed {SEED} lacks {sorted(missing)}")
    ids = _Ids()
    events: list[AnyEvent] = []
    late: set[UUID] = set()
    for plan in PLANS:
        planned, produced_late = _session_events(plan, network, ids)
        events.extend(planned)
        late |= produced_late
    rejected = _rejected()
    return Fixtures(network, tuple(events), rejected, _records(events, rejected), frozenset(late))


def holders_json(fixtures: Fixtures) -> str:
    """``holders.json``: the holders, their sessions and rows per Silver table, and the tie.

    ``rows`` counts the rows of each holder in each table (named as the record types of the API);
    ``sessions`` lists their session ids by start; ``tied_event_time`` is the start (10:00 on
    2026-11-02) of a session of each. Sorted keys, an indent of two and a final newline.
    """
    holders = (HOLDER_A, HOLDER_B)
    rows: dict[str, Counter[str]] = {holder: Counter() for holder in holders}
    for event in fixtures.events:
        pseudo = event.payload.driver_pseudo_id
        if pseudo in rows:
            rows[pseudo][SILVER_BY_TYPE[event.event_type].path.removeprefix("silver/")] += 1
    plans = {holder: [plan for plan in PLANS if plan.holder == holder] for holder in holders}
    [tied] = sorted({p.start for p in plans[HOLDER_A]} & {p.start for p in plans[HOLDER_B]})
    driverless = [
        e
        for e in fixtures.events
        if isinstance(e, MeterValues) and e.payload.driver_pseudo_id is None
    ]
    document = {
        "HOLDER_A": HOLDER_A,
        "HOLDER_B": HOLDER_B,
        "driverless_readings": len(driverless),
        "rows": {holder: dict(rows[holder]) for holder in holders},
        "sessions": {holder: [str(p.session_id) for p in plans[holder]] for holder in holders},
        "tied_event_time": tied.isoformat().replace("+00:00", "Z"),
    }
    return json.dumps(document, indent=2, sort_keys=True) + "\n"


# --- rows ----------------------------------------------------------------------------------------


def _value(value: object) -> object:
    """A model value as a Spark row takes it: ids and enums as text, the rest unchanged."""
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    return value


def bronze_rows(fixtures: Fixtures) -> list[dict[str, object]]:
    """Bronze's rows: every record, valid or not."""
    return [
        {
            "topic": r.topic,
            "partition": r.partition,
            "offset": r.offset,
            "kafka_timestamp": r.kafka_timestamp,
            "timestamp_type": 0,
            "key": r.key,
            "value": r.value,
            "headers": [{"key": k, "value": v} for k, v in r.headers],
            "ingested_at": r.ingested_at,
            "ingest_date": r.ingested_at.date(),
        }
        for r in fixtures.records
    ]


def silver_rows(fixtures: Fixtures, event_type: EventType) -> list[dict[str, object]]:
    """The rows of the typed Silver table of ``event_type``: the envelope, then the payload."""
    rows: list[dict[str, object]] = []
    for r in fixtures.records:
        event = r.event
        if event is None or event.event_type is not event_type:
            continue
        payload = {name: _value(v) for name, v in event.payload}
        rows.append(
            {
                "event_id": str(event.event_id),
                "event_type": event.event_type.value,
                "schema_version": event.schema_version,
                "event_time": event.event_time,
                "produced_at": event.produced_at,
                "charge_point_id": event.charge_point_id,
                "region": event.charge_point_id.split("-")[2],
                "connector_id": event.connector_id,
                "topic": r.topic,
                "partition": r.partition,
                "offset": r.offset,
                "kafka_timestamp": r.kafka_timestamp,
                "ingested_at": r.ingested_at,
                "processed_at": r.processed_at,
                "event_date": event.event_time.date(),
                **payload,
            }
        )
    return rows


def quarantine_rows(fixtures: Fixtures) -> list[dict[str, object]]:
    """The quarantine's rows: the rejected records with their reason."""
    return [
        {
            "topic": r.topic,
            "partition": r.partition,
            "offset": r.offset,
            "kafka_timestamp": r.kafka_timestamp,
            "key": r.key,
            "value": r.value,
            "headers": [{"key": k, "value": v} for k, v in r.headers],
            "reason": r.rejected.reason,
            "detail": r.rejected.detail,
            "ingested_at": r.ingested_at,
            "quarantined_at": r.processed_at,
            "ingest_date": r.ingested_at.date(),
        }
        for r in fixtures.records
        if r.rejected is not None
    ]


# --- Spark ---------------------------------------------------------------------------------------


def _uri(out: Path, spec: TableSpec) -> str:
    return str(out / spec.path)


def _write(
    spark: SparkSession,
    out: Path,
    spec: TableSpec,
    rows: Iterable[Mapping[str, object]] | DataFrame,
    order: Sequence[str],
) -> None:
    """Create ``spec`` with ``ensure_table`` and append ``rows``: one file per partition, sorted."""
    uri = _uri(out, spec)
    ensure_table(spark, uri, spec)
    schema = cast(StructType, StructType.fromDDL(spec.schema_ddl))
    if isinstance(rows, DataFrame):
        frame = rows
    else:
        tuples = [tuple(row[f.name] for f in schema.fields) for row in rows]
        frame = spark.createDataFrame(tuples, schema=schema)
    (
        frame.repartition(1, *spec.partition_by)
        .sortWithinPartitions(*order)
        .write.format("delta")
        .mode("append")
        .save(uri)
    )


def _merge_sessions(spark: SparkSession, uri: str, source: DataFrame) -> None:
    """Merge ``source`` into ``charging_sessions`` as the streaming query does (fill-only)."""
    fill = {
        name: F.coalesce(F.col(f"t.{name}"), F.col(f"s.{name}"))
        for name in source.columns
        if name not in {"session_id", "updated_at"}
    }
    (
        DeltaTable.forPath(spark, uri)
        .alias("t")
        .merge(source.alias("s"), "t.session_id = s.session_id")
        .whenMatchedUpdate(set={**fill, "updated_at": F.col("s.updated_at")})
        .whenNotMatchedInsertAll()
        .execute()
    )


def _clear(out: Path) -> None:
    """Remove what a previous run wrote under ``out`` (and nothing else, such as the README)."""
    for name in ("bronze", "silver", "aggregates", "reference"):
        shutil.rmtree(out / name, ignore_errors=True)


def _strip_checksums(out: Path) -> None:
    """Delete the ``.crc`` files of Hadoop and Delta: optional for any reader, noise in git."""
    for path in out.rglob("*.crc"):
        path.unlink()


def generate(spark: SparkSession, out: Path) -> None:
    """Write the fixtures under ``out``, replacing what an earlier run wrote there."""
    out = out.resolve()
    built = build_fixtures()
    _clear(out)
    # One task per shuffle: one file per partition, and the MERGE writes no more. The files are
    # mostly metadata: zstd, no dictionaries (a page each for a few rows), statistics cut to 32
    # characters and no size statistics or page checksums keep the tree under 300 KB.
    confs = {
        "spark.sql.shuffle.partitions": "1",
        "spark.sql.parquet.compression.codec": "zstd",
        "parquet.enable.dictionary": "false",
        "parquet.statistics.truncate.length": "32",
        "parquet.columnindex.truncate.length": "32",
        "parquet.size.statistics.enabled": "false",
        "parquet.page.write-checksum.enabled": "false",
    }
    previous = {name: spark.conf.get(name, None) for name in confs}
    for name, value in confs.items():
        spark.conf.set(name, value)
    try:
        export_reference(built.network, list(TARIFFS.values()), str(out / "reference"))
        _write(spark, out, BRONZE_EVENTS, bronze_rows(built), ("topic", "partition", "offset"))
        typed = (
            SILVER_METER_VALUES,
            SILVER_SESSION_STARTED,
            SILVER_SESSION_ENDED,
            SILVER_PAYMENT_RECEIPTS,
        )
        for spec in typed:
            event_type = next(t for t, s in SILVER_BY_TYPE.items() if s is spec)
            _write(spark, out, spec, silver_rows(built, event_type), ("event_time", "event_id"))
        _write(spark, out, SILVER_QUARANTINE, quarantine_rows(built), ("topic", "offset"))

        def read(spec: TableSpec) -> DataFrame:
            return spark.read.format("delta").load(_uri(out, spec))

        metrics = cp_metrics(read(SILVER_METER_VALUES), WINDOW_WATERMARK)
        order = ("charge_point_id", "connector_id", "window_start")
        _write(spark, out, CP_METRICS_1M, metrics, order)

        events = union_kinds(
            read(SILVER_SESSION_STARTED), read(SILVER_SESSION_ENDED), read(SILVER_PAYMENT_RECEIPTS)
        )
        charge_points = spark.read.parquet(str(out / "reference" / "charge_points")).select(
            "charge_point_id", "site_id", "region"
        )
        late = F.col("event_id").isin([str(i) for i in sorted(built.late_event_ids)])
        uri = _uri(out, CHARGING_SESSIONS)
        ensure_table(spark, uri, CHARGING_SESSIONS)
        for batch, merged_at in ((~late, FIRST_MERGE_AT), (late, SECOND_MERGE_AT)):
            rows = session_rows(events.where(batch), charge_points).withColumn(
                "updated_at", F.lit(merged_at)
            )
            _merge_sessions(spark, uri, rows)
    finally:
        for name, before in previous.items():
            if before is None:
                spark.conf.unset(name)
            else:
                spark.conf.set(name, before)
    _strip_checksums(out)
    (out / HOLDERS_FILE).write_text(holders_json(built), encoding="utf-8")


# --- the inventory and the command line ----------------------------------------------------------


@dataclass(frozen=True)
class TableSize:
    """A table of the fixtures: rows, last Delta version (None for Parquet) and bytes on disk."""

    name: str
    rows: int
    version: int | None
    size: int


def inventory(out: Path) -> list[TableSize]:
    """Rows, version and size of every table under ``out``, read with DuckDB."""

    def size(directory: Path) -> int:
        return sum(p.stat().st_size for p in directory.rglob("*") if p.is_file())

    con = duck.connect()
    try:
        tables: list[TableSize] = []
        for spec in DELTA_TABLES:
            uri = _uri(out, spec)
            log = duck.read_log(con, uri)
            version = log.version if log is not None else None
            tables.append(
                TableSize(spec.path, duck.count_rows(con, uri), version, size(out / spec.path))
            )
        for name in REFERENCE_TABLES:
            directory = out / "reference" / name
            row = con.execute(
                "SELECT count(*) FROM read_parquet(?)", [str(directory / "*.parquet")]
            ).fetchone()
            rows = int(row[0]) if row is not None else 0
            tables.append(TableSize(f"reference/{name}", rows, None, size(directory)))
        return tables
    finally:
        con.close()


def _spark_session(work: Path) -> SparkSession:
    """The session of the unit tests (``tests/unit/conftest.py``): ``local[2]``, a fake store."""
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    settings = StreamingSettings(control_token=SecretStr(secrets.token_hex(10))).model_copy(
        update={"master": "local[2]"}
    )
    s3 = S3Settings(
        endpoint="http://127.0.0.1:1",  # nothing listens: the fixtures never reach S3
        access_key=SecretStr(secrets.token_hex(10)),
        secret_key=SecretStr(secrets.token_hex(20)),
    )
    session = build_spark_session(
        settings,
        s3,
        "streamhouse-lakehouse-fixtures",
        packages=SPARK_PACKAGES,
        warehouse=work / "warehouse",
    )
    session.conf.set("spark.databricks.delta.snapshotPartitions", "2")
    return session


def main(
    argv: Sequence[str] | None = None,
    session: Callable[[Path], SparkSession] = _spark_session,
) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument("--out", type=Path, required=True, help="the fixtures directory")
    args = parser.parse_args(argv)
    out: Path = args.out
    out.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="lakehouse-fixtures-") as work:
        spark = session(Path(work))
        try:
            generate(spark, out)
        finally:
            spark.stop()
    tables = inventory(out)
    for table in tables:
        version = "-" if table.version is None else str(table.version)
        print(f"{table.name:32} {table.rows:6} rows  v{version:>2}  {table.size:8} bytes")
    total = sum(p.stat().st_size for p in out.rglob("*") if p.is_file())
    print(f"total {total} bytes under {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
