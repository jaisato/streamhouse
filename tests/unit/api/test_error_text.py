"""One line about an error: what the CLI tells the operator, and what a server's log keeps."""

import duckdb
import pytest

from streamhouse.api.error_text import (
    MAX_ERROR_TEXT,
    describe,
    describe_without_locations,
    log_fields,
    without_locations,
)
from streamhouse.lakehouse.duck import DuckDBSetupError
from tests.unit.test_error_text import PY4J_LINE, PY4J_TEXT, SCHEMES_INSIDE_WORDS, Py4JJavaError


def test_describe_gives_the_type_and_the_first_line_keeping_the_places() -> None:
    error = duckdb.IOException("IO Error: cannot open 's3://streaming/silver'\nLINE 1: SELECT ...")

    assert describe(error) == "IOException: IO Error: cannot open 's3://streaming/silver'"


def test_describe_gives_the_type_alone_for_an_error_without_text() -> None:
    assert describe(RuntimeError()) == "RuntimeError"
    assert describe(RuntimeError("  \n ")) == "RuntimeError"


def test_describe_is_bounded() -> None:
    assert len(describe(RuntimeError("x" * 1_000))) == MAX_ERROR_TEXT


def test_every_line_of_the_api_gives_the_jvm_error_under_a_py4j_call() -> None:
    error = Py4JJavaError(PY4J_TEXT)
    without_places = PY4J_LINE.replace("172.30.0.7", "<location>")

    assert describe(error) == PY4J_LINE
    assert describe_without_locations(error) == without_places
    assert log_fields(error) == {
        "error": "Py4JJavaError",
        "message": without_places.removeprefix("Py4JJavaError: "),
    }


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("cannot open \"/data/silver\" or 'bucket/key'", "cannot open <location> or <location>"),
        ("HTTP GET to http://store:8333/bucket/key failed", "HTTP GET to <location> failed"),
        ("No files match S3://bucket/aggregates/*", "No files match <location>"),
        ("connection to db.internal:5432 refused", "connection to <location> refused"),
        ("server at (172.18.0.3), port 5432", "server at (<location>), port 5432"),
        ("IO Error: 404 at 2026-11-10T12:30:00Z", "IO Error: 404 at 2026-11-10T12:30:00Z"),
    ],
    ids=["quoted", "url", "upper-scheme", "host-port", "ipv4", "no-place"],
)
def test_without_locations_cuts_every_place_out(text: str, expected: str) -> None:
    assert without_locations(text) == expected


def test_without_locations_names_the_known_places_as_the_source() -> None:
    text = "cannot read /srv/lake/sessions: gone"

    assert without_locations(text, "/srv/lake/sessions") == "cannot read <source>: gone"


def test_a_log_keeps_the_type_and_the_first_line_without_places() -> None:
    error = duckdb.IOException("IO Error: GET 'http://store:8333/bucket/key'\nmore")

    assert log_fields(error) == {
        "error": "IOException",
        "message": "IO Error: GET <location>",
    }


def test_a_log_is_bounded_only_once_the_places_are_out() -> None:
    """A quoted path across the bound would leave half of it, without its closing quote."""
    path = "/" + "p" * 400
    error = RuntimeError("x" * (MAX_ERROR_TEXT - 10) + f" '{path}' tail")

    message = log_fields(error)["message"]

    assert len(message) == MAX_ERROR_TEXT
    assert "ppp" not in message


def test_a_log_of_a_connection_not_set_up_has_its_cause_and_never_its_text() -> None:
    error = DuckDBSetupError("store.internal.example:8333", "IOException")

    assert log_fields(error) == {"error": "DuckDBSetupError", "cause": "IOException"}


def test_a_line_without_places_gives_the_type_and_the_first_line_and_no_place() -> None:
    """What someone who must not see where it happened may read: a holder, about their export."""
    error = OSError(
        "could not write s3://key:secret@exports/holders/x/meter_values.parquet to 'exports'"
        " at seaweedfs:8333 (10.0.0.7)\nthe second line of the error"
    )

    assert describe_without_locations(error) == (
        "OSError: could not write <location> to <location> at <location> (<location>)"
    )


def test_a_line_without_places_names_the_known_ones_as_the_source() -> None:
    error = RuntimeError("cannot write /srv/exports/x: full")

    assert describe_without_locations(error, "/srv/exports/x") == (
        "RuntimeError: cannot write <source>: full"
    )


def test_a_line_without_places_gives_the_type_alone_without_text_and_the_cause_without_setup() -> (
    None
):
    error = DuckDBSetupError("store.internal.example:8333", "IOException")

    assert describe_without_locations(RuntimeError()) == "RuntimeError"
    assert describe_without_locations(error) == "DuckDBSetupError: IOException"


def test_no_line_of_the_api_carries_the_credentials_of_a_url() -> None:
    error = OSError("GET http://ana:s3cr3t@store.internal:8333/bucket/key failed")

    assert describe(error) == "OSError: GET http://store.internal:8333/bucket/key failed"
    assert describe_without_locations(error) == "OSError: GET <location> failed"
    assert log_fields(error) == {"error": "OSError", "message": "GET <location> failed"}


@pytest.mark.parametrize("text", SCHEMES_INSIDE_WORDS.values(), ids=SCHEMES_INSIDE_WORDS.keys())
def test_no_line_of_the_api_carries_the_login_of_a_scheme_inside_a_word(text: str) -> None:
    error = OSError(text)

    for line in (describe(error), describe_without_locations(error), log_fields(error)["message"]):
        assert "s3cr3t" not in line
        assert "ana" not in line


def test_a_line_without_places_is_bounded_once_the_places_are_out() -> None:
    path = "/" + "p" * 400
    long = RuntimeError("x" * 1_000)
    across = RuntimeError("x" * (MAX_ERROR_TEXT - 30) + f" '{path}' tail")

    assert describe_without_locations(long) == ("RuntimeError: " + "x" * 1_000)[:MAX_ERROR_TEXT]
    assert len(describe_without_locations(across)) == MAX_ERROR_TEXT
    assert "ppp" not in describe_without_locations(across)
