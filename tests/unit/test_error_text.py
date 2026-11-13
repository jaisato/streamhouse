"""``streamhouse.error_text``: one line about an error, with or without places, and no URL login."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from streamhouse.error_text import (
    KNOWN_HOSTS,
    MAX_ERROR_TEXT,
    MAX_OPERATOR_ERROR_TEXT,
    describe,
    describe_without_locations,
    log_fields,
    strip_url_credentials,
    without_locations,
)

ROOT = Path(__file__).resolve().parents[2]


# --- describe: for the operator, places included ---------------------------------------------


def test_describe_keeps_the_place_and_drops_the_credentials_of_a_url() -> None:
    error = OSError("cannot connect to http://ana:s3cr3t@objectstore:8333/lakehouse")

    assert describe(error) == "OSError: cannot connect to http://objectstore:8333/lakehouse"


def test_describe_gives_the_first_line_of_a_text_without_a_type() -> None:
    """Spark hands the text of a terminated query over as a string, stack trace included."""
    text = "boom at s3a://u:p@lake/bronze\n\tat org.apache.spark.Something(Foo.java:1)"

    assert describe(text) == "boom at s3a://lake/bronze"


def test_describe_gives_the_type_alone_for_an_error_without_text() -> None:
    assert describe(TimeoutError()) == "TimeoutError"
    assert describe(RuntimeError(" \n ")) == "RuntimeError"


def test_describe_is_bounded_and_takes_a_bound_of_its_own() -> None:
    assert len(describe(RuntimeError("x" * 1_000))) == MAX_ERROR_TEXT
    assert describe(RuntimeError("abcdef"), limit=16) == "RuntimeError: ab"
    assert describe("abcdef", limit=3) == "abc"


def test_describe_takes_the_credentials_out_before_the_cut() -> None:
    """A cut first could keep the beginning of a long password."""
    password = "s" * 400

    line = describe(OSError(f"GET https://ana:{password}@objectstore:8333/x failed"))

    assert line == "OSError: GET https://objectstore:8333/x failed"


# --- an error raised in the JVM, through py4j ------------------------------------------------


class Py4JJavaError(Exception):
    """Named as py4j's error for one raised in the JVM; its text, in :data:`PY4J_TEXT`'s form."""


#: The text of a ``Py4JJavaError`` as py4j writes it: a line that names only the call, then ``: ``
#: and the JVM's error, then the JVM's stack trace.
PY4J_TEXT = (
    "An error occurred while calling o2297451.count.\n"
    ": org.apache.spark.SparkException: Job aborted due to stage failure: Task 2 in stage 153407.0"
    " failed 4 times, most recent failure: Lost task 2.1 in stage 153407.0 (TID 286553)"
    " (172.30.0.7 executor 5): java.lang.OutOfMemoryError: Java heap space\n"
    "\tat org.apache.spark.scheduler.DAGScheduler.abortStage(DAGScheduler.scala:2871)\n"
    "\tat org.apache.spark.rdd.RDD.count(RDD.scala:1295)\n"
)
#: What the operator reads of it: the type, and the JVM's error without py4j's ``: ``.
PY4J_LINE = (
    "Py4JJavaError: org.apache.spark.SparkException: Job aborted due to stage failure: Task 2 in"
    " stage 153407.0 failed 4 times, most recent failure: Lost task 2.1 in stage 153407.0"
    " (TID 286553) (172.30.0.7 executor 5): java.lang.OutOfMemoryError: Java heap space"
)


@pytest.mark.parametrize("limit", [MAX_OPERATOR_ERROR_TEXT, MAX_ERROR_TEXT])
def test_a_py4j_error_gives_its_type_and_the_jvm_error_under_its_call(limit: int) -> None:
    """py4j's own line names only the call (``oN.count``), the same for any failure of it."""
    assert describe(Py4JJavaError(PY4J_TEXT), limit=limit) == PY4J_LINE[:limit]


def test_an_error_of_another_kind_keeps_its_first_line() -> None:
    """Only a text that begins with py4j's line gives the next one."""
    later = RuntimeError("retry: An error occurred while calling o1.count.\n: the cause")

    assert describe(ValueError("first\n: second")) == "ValueError: first"
    assert describe(later) == "RuntimeError: retry: An error occurred while calling o1.count."


def test_the_jvm_error_of_a_py4j_error_loses_its_credentials_and_its_places() -> None:
    error = Py4JJavaError(
        "An error occurred while calling o7.save.\n"
        ": java.io.IOException: cannot write s3a://ana:s3cr3t@lakehouse/silver/part-0.parquet\n"
        "\tat org.apache.hadoop.fs.s3a.S3AFileSystem.create(S3AFileSystem.java:1)\n"
    )
    without_places = "java.io.IOException: cannot write <location>"

    assert describe(error) == (
        "Py4JJavaError: java.io.IOException: cannot write s3a://lakehouse/silver/part-0.parquet"
    )
    assert describe_without_locations(error) == f"Py4JJavaError: {without_places}"
    assert log_fields(error) == {"error": "Py4JJavaError", "message": without_places}


PY4J_CALL_ALONE = "An error occurred while calling o1.count."


@pytest.mark.parametrize(
    "text",
    [PY4J_CALL_ALONE, f"{PY4J_CALL_ALONE}\n:\n\n"],
    ids=["one-line", "empty-error-under-it"],
)
def test_a_py4j_text_without_an_error_under_its_call_keeps_its_line(text: str) -> None:
    assert describe(text) == PY4J_CALL_ALONE
    assert describe(Py4JJavaError(text)) == f"Py4JJavaError: {PY4J_CALL_ALONE}"


# --- strip_url_credentials -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("http://ana:s3cr3t@objectstore:8333/x", "http://objectstore:8333/x"),
        ("postgresql://ana@postgres:5432/db", "postgresql://postgres:5432/db"),
        ("redis://:s3cr3t@cache", "redis://cache"),
        ("HTTPS://ana:p@ss@host/x", "HTTPS://host/x"),
        ("a http://u:p@one/ and s3a://v:q@two/b", "a http://one/ and s3a://two/b"),
        ("s3://lake/key@v1 and mail@example.org", "s3://lake/key@v1 and mail@example.org"),
        ("http://objectstore:8333/x?user=a@b", "http://objectstore:8333/x?user=a@b"),
        ("x -http://ana:s3cr3t@h/x and 9s3a://u:p@lake", "x -http://h/x and 9s3a://lake"),
    ],
    ids=[
        "user-password",
        "user",
        "password",
        "upper-at-in-password",
        "two",
        "no-url-at",
        "query",
        "signs-and-digits-before-the-scheme-stay",
    ],
)
def test_strip_url_credentials_takes_out_only_the_user_and_password_of_each_url(
    text: str, expected: str
) -> None:
    assert strip_url_credentials(text) == expected


#: URLs whose scheme does not begin a word: after an underscore or a letter outside ASCII (in upper
#: case too), or after signs and digits, which a scheme may hold but not begin with.
SCHEMES_INSIDE_WORDS = {
    "underscore": "cannot open url_http://ana:s3cr3t@objectstore:8333/x",
    "kafka-protocol": "sasl_ssl://ana:s3cr3t@kafka:19092 is down",
    "kafka-protocol-upper": "SASL_SSL://ana:s3cr3t@kafka:19092 is down",
    "accented-letter": "éhttp://ana:s3cr3t@objectstore:8333/x",
    "accented-letter-upper": "ÉHTTP://ana:s3cr3t@objectstore:8333/x",
    "letter-outside-ascii": "ñs3a://ana:s3cr3t@lakehouse/x",
    "after-a-dash": "x -http://ana:s3cr3t@h/x",
    "after-dots": "x ...http://ana:s3cr3t@h/x",
    "after-a-plus": "(+http://ana:s3cr3t@h/x",
    "after-dashes-at-the-start": "--http://ana:s3cr3t@h",
    "after-an-equals-and-a-dash": "x=-s3a://ana:s3cr3t@h/x",
    "after-a-digit-and-a-dot": "1.http://ana:s3cr3t@h",
    "after-many-dashes": "-----http://ana:s3cr3t@h/x",
    "after-a-digit": "9http://ana:s3cr3t@h/x",
}


@pytest.mark.parametrize("text", SCHEMES_INSIDE_WORDS.values(), ids=SCHEMES_INSIDE_WORDS.keys())
def test_a_scheme_inside_a_word_still_loses_its_login_and_its_place(text: str) -> None:
    error = OSError(text)
    without_places = (describe_without_locations(error), log_fields(error)["message"])

    for line in (describe(error), *without_places):
        assert "s3cr3t" not in line
        assert "ana" not in line
    for line in without_places:
        assert "://" not in line


# --- without places --------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("read 's3://lake/silver/x' failed", "OSError: read <location> failed"),
        ("can't open 'x.parquet'", "OSError: can't open <location>"),
        ("bad value at line:12", "OSError: bad value at line:12"),
        ("at 2026-11-12T08:03:12Z", "OSError: at 2026-11-12T08:03:12Z"),
        ("host objectstore refused", "OSError: host <location> refused"),
        ("[::1]:5432 down", "OSError: <location> down"),
        ("/var/lib/data/part-1.parquet missing", "OSError: <location> missing"),
        ("silver/meter_values/part-1.parquet missing", "OSError: <location> missing"),
    ],
    ids=[
        "quoted-url",
        "apostrophe-and-quoted-file",
        "line-number",
        "timestamp",
        "bare-service",
        "ipv6",
        "absolute-path",
        "relative-path",
    ],
)
def test_without_locations_replaces_every_place(text: str, expected: str) -> None:
    assert describe_without_locations(OSError(text)) == expected


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("connect to kafka:19092 failed", "connect to <location> failed"),
        ("spark-master:7077 and spark-worker down.", "<location> and <location> down."),
        ("api-migrate exited, ask kafka.", "<location> exited, ask <location>."),
        ("Kafka is not ready", "Kafka is not ready"),
        ("localhost:5432 and localhost", "<location> and <location>"),
        ("broker minio:9000 gone", "broker <location> gone"),
        ("db.internal:5432 or 172.18.0.3:19092", "<location> or <location>"),
        ("GET /health of _delta_log/0001.json", "GET <location> of <location>"),
        ("HTTP/1.1 and/or application/json at 3/4", "HTTP/1.1 and/or application/json at 3/4"),
        ("proxy web:80 refused, then web:443", "proxy <location> refused, then <location>"),
        ("column:3, Line:7, offset:12 and index:0", "column:3, Line:7, offset:12 and index:0"),
        ("No such file: b'/data/lake/x'", "No such file: <location>"),
        ("read r'raw' and u'text'", "read <location> and <location>"),
    ],
    ids=[
        "service-port",
        "hyphenated-services",
        "longer-service-name",
        "product-name",
        "localhost",
        "unknown-host-service-port",
        "dotted-host-and-ipv4-ports",
        "route-and-log-file",
        "slashes-that-are-not-paths",
        "short-ports",
        "counters",
        "bytes-repr",
        "raw-and-unicode-repr",
    ],
)
def test_without_locations_tells_places_from_words(text: str, expected: str) -> None:
    assert without_locations(text) == expected


def test_the_path_of_an_os_error_given_as_bytes_is_a_place() -> None:
    error = OSError(2, "No such file", b"/data/lake/x")

    line = describe_without_locations(error)

    assert line == "FileNotFoundError: [Errno 2] No such file: <location>"


def test_a_known_place_is_replaced_before_the_first_line_is_kept() -> None:
    known = "s3://lake/ro\not"

    line = describe_without_locations(ValueError(f"cannot read {known}/gold"), known)

    assert line == "ValueError: cannot read <source>/gold"


def test_an_empty_known_place_replaces_nothing() -> None:
    assert without_locations("cannot read it", "") == "cannot read it"


def test_a_known_place_with_credentials_is_still_the_source() -> None:
    known = "http://ana:s3cr3t@objectstore:8333/lake"

    line = describe_without_locations(OSError(f"cannot read {known}: gone"), known)

    assert line == "OSError: cannot read <source>: gone"


def test_the_text_is_cut_after_the_places_are_out() -> None:
    url = "s3://lake/" + "x" * 300
    error = OSError(f"{url} cannot be read " + "y" * 80)

    line = describe_without_locations(error)

    assert len(str(error)) >= 400
    assert len(line) <= MAX_ERROR_TEXT
    assert "://" not in line
    assert line.startswith("OSError: <location> cannot be read y")


def test_a_line_without_places_of_a_text_has_no_type_and_takes_a_bound() -> None:
    assert describe_without_locations("refused by 'x'") == "refused by <location>"
    assert describe_without_locations(OSError("abcdef"), limit=10) == "OSError: a"
    assert describe_without_locations(OSError()) == "OSError"


def test_a_log_has_the_type_and_the_first_line_without_places_or_credentials() -> None:
    error = OSError("GET 'http://ana:s3cr3t@store:8333/bucket/key' at /srv/lake\nmore")

    assert log_fields(error, "/srv/lake") == {
        "error": "OSError",
        "message": "GET <location> at <source>",
    }


def test_a_log_is_bounded_once_the_places_are_out() -> None:
    path = "/" + "p" * 400
    error = RuntimeError("x" * (MAX_ERROR_TEXT - 10) + f" '{path}' tail")

    message = log_fields(error)["message"]

    assert len(message) == MAX_ERROR_TEXT
    assert "ppp" not in message


# --- the hosts of the stack ------------------------------------------------------------------


def test_every_compose_service_is_a_known_host() -> None:
    compose = yaml.safe_load((ROOT / "compose.yaml").read_text(encoding="utf-8"))

    assert set(compose["services"]) <= KNOWN_HOSTS
