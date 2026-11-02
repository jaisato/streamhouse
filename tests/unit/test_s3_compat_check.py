"""The parts of scripts/poc/s3_compat_check.py that do not need Spark, DuckDB or a store.

The checks themselves are the proof of concept and run for real through ``make s3-compat``. What
is worth guarding here is what surrounds them: the cleanup deletes objects from the lakehouse
bucket, nothing may print a credential, and the exit code has to tell a failure from a pass.
"""

from __future__ import annotations

import http.server
import importlib.util
import os
import re
import sys
import threading
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest

from streamhouse.config import S3Settings

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts" / "poc" / "s3_compat_check.py"

ACCESS_KEY = "claveDeAccesoDePrueba"
SECRET_KEY = "claveSecretaDePrueba"
RUN_ID = "0123456789ab"


@pytest.fixture
def poc() -> Iterator[ModuleType]:
    """Load the script as a module (it is not part of the package)."""
    spec = importlib.util.spec_from_file_location("s3_compat_check", SCRIPT)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
        yield module
    finally:
        del sys.modules[spec.name]


@pytest.fixture
def settings() -> S3Settings:
    return S3Settings(access_key=ACCESS_KEY, secret_key=SECRET_KEY, _env_file=None)


class FakeS3:
    """Just enough of boto3's S3 client for the cleanup: head, listing, multi-delete and delete.

    ``keep_folders`` makes it behave like SeaweedFS, which keeps the empty "directories" of the
    keys it deletes and lists them as common prefixes until their ``dir/`` key is deleted.
    """

    PAGE_SIZE = 1000

    def __init__(self, *, keep_folders: bool = False, **buckets: set[str]) -> None:
        self.objects: dict[str, set[str]] = {name: set() for name in buckets}
        self.folders: dict[str, set[str]] = {name: set() for name in buckets}
        self.keep_folders = keep_folders
        self.delete_batches: list[int] = []
        self.refuse: dict[str, str] = {}  # key -> error code the store answers with
        self.delete_nothing = False  # accepts the deletes of keys but removes nothing
        self.unreachable = False  # every request fails the way a closed port does
        self.keep_all_folders = False  # accepts the deletes of "dir/" keys but removes nothing
        for name, keys in buckets.items():
            self.add(name, *keys)

    def add(self, bucket: str, *keys: str) -> None:
        self.objects[bucket].update(keys)
        if self.keep_folders:
            for key in keys:
                parts = key.split("/")[:-1]
                self.folders[bucket].update(
                    "/".join(parts[:depth]) + "/" for depth in range(1, len(parts) + 1)
                )

    def head_bucket(self, *, Bucket: str) -> dict[str, Any]:
        if self.unreachable:
            raise ConnectionError(
                f'Could not connect to the endpoint URL: "http://almacen/{Bucket}"'
            )
        if Bucket not in self.objects:
            raise LookupError(f"404 Not Found: {Bucket}")
        return {}

    def get_paginator(self, operation: str) -> FakeS3:
        assert operation == "list_objects_v2"
        return self

    def paginate(
        self, *, Bucket: str, Prefix: str, Delimiter: str | None = None
    ) -> Iterator[dict[str, Any]]:
        keys = sorted(key for key in self.objects[Bucket] if key.startswith(Prefix))
        prefixes: list[str] = []
        if Delimiter:
            rests = {key: key[len(Prefix) :] for key in keys}
            implied = {
                Prefix + rest.split(Delimiter)[0] + Delimiter
                for rest in rests.values()
                if Delimiter in rest
            }
            # SeaweedFS does not list an empty directory when asked for it by a prefix that
            # does not end in the delimiter (it does when listing its parent).
            kept = {
                folder
                for folder in self.folders[Bucket]
                if Prefix.endswith(Delimiter)
                and folder.startswith(Prefix)
                and folder != Prefix
                and Delimiter not in folder[len(Prefix) : -1]
            }
            prefixes = sorted(implied | kept)
            keys = [key for key, rest in rests.items() if Delimiter not in rest]
        chunks = [
            keys[start : start + self.PAGE_SIZE] for start in range(0, len(keys), self.PAGE_SIZE)
        ]
        for number, chunk in enumerate(chunks or [[]]):
            page: dict[str, Any] = {"KeyCount": len(chunk)}  # boto3 omits empty "Contents"
            if chunk:
                page["Contents"] = [{"Key": key} for key in chunk]
            if number == 0 and prefixes:
                page["CommonPrefixes"] = [{"Prefix": prefix} for prefix in prefixes]
            yield page

    def delete_objects(self, *, Bucket: str, Delete: dict[str, Any]) -> dict[str, Any]:
        keys = [item["Key"] for item in Delete["Objects"]]
        self.delete_batches.append(len(keys))
        errors = [{"Key": key, "Code": self.refuse[key]} for key in keys if key in self.refuse]
        if not self.delete_nothing:
            self.objects[Bucket] -= {key for key in keys if key not in self.refuse}
        return {"Errors": errors} if errors else {}

    def delete_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        if not Key.endswith("/"):
            self.objects[Bucket].discard(Key)
            return {}
        occupied = any(key.startswith(Key) for key in self.objects[Bucket]) or any(
            folder.startswith(Key) and folder != Key for folder in self.folders[Bucket]
        )
        if not occupied and not self.keep_all_folders:  # a non-empty directory is left alone
            self.folders[Bucket].discard(Key)
        return {}


def _run_keys(prefix: str, count: int) -> set[str]:
    return {f"{prefix}events/part-{number:05d}.parquet" for number in range(count)}


# --- scrub and describe ---------------------------------------------------------------------


def test_scrub_replaces_every_occurrence_of_every_secret(poc: ModuleType) -> None:
    text = "a ABC b XYZ c ABC"

    assert poc.scrub(text, ["ABC", "XYZ"]) == "a *** b *** c ***"


def test_scrub_ignores_empty_secrets(poc: ModuleType) -> None:
    assert poc.scrub("sin cambios", ["", "otra"]) == "sin cambios"


def test_describe_keeps_the_type_and_puts_the_message_on_one_line(poc: ModuleType) -> None:
    error = ValueError("primera línea\n\tsegunda   línea")

    assert poc.describe(error, []) == "ValueError: primera línea segunda línea"


def test_describe_without_a_message_is_just_the_type(poc: ModuleType) -> None:
    assert poc.describe(TimeoutError(), []) == "TimeoutError"


def test_describe_truncates_long_messages(poc: ModuleType) -> None:
    text = poc.describe(RuntimeError("x" * 5000), [])

    assert text.endswith("…")
    assert len(text) < 500


def test_describe_uses_the_java_message_of_a_py4j_error(poc: ModuleType) -> None:
    class Py4JJavaError(Exception):
        def __init__(self) -> None:
            super().__init__("An error occurred while calling o49.save.\n" + "\tat frame\n" * 50)
            self.java_exception = "java.nio.file.AccessDeniedException: s3a://lakehouse/x: 403"

    assert poc.describe(Py4JJavaError(), []) == (
        "Py4JJavaError: java.nio.file.AccessDeniedException: s3a://lakehouse/x: 403"
    )


def test_describe_removes_the_secrets_from_the_message(poc: ModuleType) -> None:
    error = PermissionError(f"AccessDenied para {ACCESS_KEY} con {SECRET_KEY}")

    text = poc.describe(error, [ACCESS_KEY, SECRET_KEY])

    assert text == "PermissionError: AccessDenied para *** con ***"


def _cut_through(poc: ModuleType, secret: str, *, kept: int = 9) -> str:
    """A message in which only the first ``kept`` characters of ``secret`` are before the cut."""
    return "x" * (poc.MAX_DETAIL - kept - 1) + f" {secret} y el resto del mensaje"


def test_describe_removes_a_secret_that_the_cut_would_split(poc: ModuleType) -> None:
    # Cut first and scrub later, and what is left of the key is no longer the key: scrub would not
    # find it and the head of the secret would go out in the report.
    error = RuntimeError(_cut_through(poc, SECRET_KEY))

    text = poc.describe(error, [SECRET_KEY])

    assert SECRET_KEY[:6] not in text
    assert "***" in text
    assert len(text) <= len("RuntimeError: ") + poc.MAX_DETAIL + 1


# --- the run and its prefix -----------------------------------------------------------------


def test_the_prefix_of_a_run_is_one_the_cleanup_accepts(
    poc: ModuleType, settings: S3Settings
) -> None:
    run = poc.Run(settings=settings, client=FakeS3(), run_id=RUN_ID)

    assert run.prefix == f"_poc/{RUN_ID}/"
    assert poc.RUN_PREFIX.fullmatch(run.prefix)


def test_the_expected_figures_are_those_of_twelve_commits(poc: ModuleType) -> None:
    # 12 x 250 rows; energy_wh = event_id * 7 % 1000 walks a full 0..999 cycle three times
    # (3 x 499 500), over the three days the batches rotate through.
    assert poc.TableStats(rows=3000, energy_wh=1_498_500, days=3) == poc.EXPECTED


# --- the Spark session ----------------------------------------------------------------------


class FakeBuilder:
    """Records what ``SparkSession.builder`` is given, without starting a JVM."""

    def __init__(self) -> None:
        self.options: dict[str, str] = {}

    def master(self, _master: str) -> FakeBuilder:
        return self

    def appName(self, _name: str) -> FakeBuilder:
        return self

    def config(self, key: str, value: str) -> FakeBuilder:
        self.options[key] = value
        return self

    def getOrCreate(self) -> FakeBuilder:
        return self


@pytest.fixture
def builder(monkeypatch: pytest.MonkeyPatch) -> FakeBuilder:
    recorded = FakeBuilder()
    fake_sql = ModuleType("pyspark.sql")
    fake_sql.SparkSession = type("SparkSession", (), {"builder": recorded})
    monkeypatch.setitem(sys.modules, "pyspark", ModuleType("pyspark"))
    monkeypatch.setitem(sys.modules, "pyspark.sql", fake_sql)
    # The session sets SPARK_LOCAL_IP for the JVM; have the test undo it, whatever it was before.
    monkeypatch.setenv("SPARK_LOCAL_IP", "placeholder")
    monkeypatch.delenv("SPARK_LOCAL_IP")
    return recorded


def test_the_spark_session_points_s3a_at_the_store_with_path_style_access(
    poc: ModuleType, settings: S3Settings, builder: FakeBuilder
) -> None:
    poc._spark_session(settings)

    options = builder.options
    assert options["spark.hadoop.fs.s3a.endpoint"] == "http://localhost:8333"
    assert options["spark.hadoop.fs.s3a.endpoint.region"] == "us-east-1"
    assert options["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert options["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert options["spark.hadoop.fs.s3a.aws.credentials.provider"] == (
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
    )


def test_the_spark_session_enables_tls_for_an_https_endpoint(
    poc: ModuleType, builder: FakeBuilder
) -> None:
    secure = S3Settings(
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        endpoint="https://s3.example.com",
        _env_file=None,
    )

    poc._spark_session(secure)

    assert builder.options["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"


def test_the_spark_session_loads_delta_and_the_s3a_jars(
    poc: ModuleType, settings: S3Settings, builder: FakeBuilder
) -> None:
    poc._spark_session(settings)

    options = builder.options
    assert options["spark.jars.packages"] == (
        "io.delta:delta-spark_4.1_2.13:4.4.1,org.apache.hadoop:hadoop-aws:3.4.2"
    )
    assert options["spark.sql.extensions"] == "io.delta.sql.DeltaSparkSessionExtension"
    assert options["spark.sql.catalog.spark_catalog"] == (
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )


def test_the_spark_session_binds_to_loopback_unless_told_otherwise(
    poc: ModuleType, settings: S3Settings, builder: FakeBuilder, monkeypatch: pytest.MonkeyPatch
) -> None:
    poc._spark_session(settings)
    assert os.environ["SPARK_LOCAL_IP"] == "127.0.0.1"

    monkeypatch.setenv("SPARK_LOCAL_IP", "10.1.2.3")
    poc._spark_session(settings)
    assert os.environ["SPARK_LOCAL_IP"] == "10.1.2.3"


def test_the_spark_session_keeps_the_keys_off_the_jvm_command_line(
    poc: ModuleType, settings: S3Settings, builder: FakeBuilder
) -> None:
    # PySpark turns every builder option into a `--conf k=v` argument of the JVM process, and
    # `ps` shows those to every user of the machine. The keys go in with `spark.conf.set`.
    poc._spark_session(settings)

    assert not {ACCESS_KEY, SECRET_KEY} & set(builder.options.values())
    assert not [key for key in builder.options if re.search(r"(access|secret)\.key", key)]


# --- the Delta log the store holds ----------------------------------------------------------


def _delta_log(
    prefix: str, *, versions: int = 13, checkpoint: bool = True, last: bool = True
) -> set[str]:
    log = f"{prefix}events/_delta_log/"
    keys = {f"{log}{number:020d}.json" for number in range(versions)}
    keys |= {f"{log}{number:020d}.crc" for number in range(versions)}  # Delta writes these too
    if checkpoint:
        keys.add(f"{log}{10:020d}.checkpoint.parquet")
    if last:
        keys.add(f"{log}_last_checkpoint")
    return keys


def _run(poc: ModuleType, settings: S3Settings, client: Any) -> Any:
    return poc.Run(settings=settings, client=client, run_id=RUN_ID)


def test_check_delta_log_counts_the_versions_and_ignores_the_checksum_files(
    poc: ModuleType, settings: S3Settings
) -> None:
    client = FakeS3(lakehouse=_delta_log(f"_poc/{RUN_ID}/"))

    assert poc._check_delta_log(_run(poc, settings, client)) == 13


@pytest.mark.parametrize(
    ("log", "missing"),
    [
        (
            _delta_log(f"_poc/{RUN_ID}/", checkpoint=False),
            "00000000000000000010.checkpoint.parquet",
        ),
        (_delta_log(f"_poc/{RUN_ID}/", last=False), "_last_checkpoint"),
    ],
    ids=["checkpoint", "last-checkpoint"],
)
def test_check_delta_log_fails_without_the_checkpoint_a_reader_starts_from(
    poc: ModuleType, settings: S3Settings, log: set[str], missing: str
) -> None:
    client = FakeS3(lakehouse=log)

    with pytest.raises(RuntimeError, match=f"falta {missing}"):
        poc._check_delta_log(_run(poc, settings, client))


def test_check_delta_log_fails_if_a_commit_is_missing(
    poc: ModuleType, settings: S3Settings
) -> None:
    client = FakeS3(lakehouse=_delta_log(f"_poc/{RUN_ID}/", versions=12))

    with pytest.raises(RuntimeError, match="12 versiones, se esperaban 13"):
        poc._check_delta_log(_run(poc, settings, client))


# --- the DuckDB secret ----------------------------------------------------------------------


def test_the_duckdb_secret_follows_the_endpoint_and_the_path_style_of_the_store(
    poc: ModuleType, settings: S3Settings
) -> None:
    statement = poc._duckdb_s3_secret(settings)

    assert statement.startswith("CREATE OR REPLACE TEMPORARY SECRET ")  # never written to disk
    assert "TYPE S3" in statement
    assert "ENDPOINT 'localhost:8333'" in statement  # no scheme
    assert "URL_STYLE 'path'" in statement
    assert "USE_SSL false" in statement
    assert "REGION 'us-east-1'" in statement
    assert f"KEY_ID '{ACCESS_KEY}'" in statement
    assert f"SECRET '{SECRET_KEY}'" in statement


def test_the_duckdb_secret_uses_tls_for_an_https_endpoint(poc: ModuleType) -> None:
    secure = S3Settings(
        access_key=ACCESS_KEY,
        secret_key=SECRET_KEY,
        endpoint="https://s3.example.com:9000",
        _env_file=None,
    )

    statement = poc._duckdb_s3_secret(secure)

    assert "ENDPOINT 's3.example.com:9000'" in statement
    assert "USE_SSL true" in statement


def test_the_duckdb_secret_doubles_the_quotes_of_what_it_embeds(poc: ModuleType) -> None:
    odd = S3Settings(access_key="a'b", secret_key="c''d", _env_file=None)

    statement = poc._duckdb_s3_secret(odd)

    assert "KEY_ID 'a''b'" in statement
    assert "SECRET 'c''''d'" in statement


# --- the presigned URL ----------------------------------------------------------------------


class FakePresigner:
    """An S3 client that stores what it is given and presigns a URL that holds a signature."""

    SIGNATURE = "firmaDeLaUrlDePrueba"

    def __init__(self) -> None:
        self.stored: dict[tuple[str, str], bytes] = {}
        self.presigned: list[dict[str, Any]] = []

    def put_object(self, *, Bucket: str, Key: str, Body: bytes) -> None:
        self.stored[(Bucket, Key)] = Body

    def generate_presigned_url(self, method: str, *, Params: dict[str, str], ExpiresIn: int) -> str:
        self.presigned.append({"method": method, "params": Params, "expires": ExpiresIn})
        location = f"{Params['Bucket']}/{Params['Key']}"
        return f"http://localhost:8333/{location}?X-Amz-Signature={self.SIGNATURE}"


def test_the_presigned_download_compares_what_was_uploaded_without_printing_the_url(
    poc: ModuleType,
    settings: S3Settings,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    client = FakePresigner()
    monkeypatch.setattr(poc, "_download", lambda _url: next(iter(client.stored.values())))

    detail = poc.check_presigned_url(_run(poc, settings, client))

    (bucket, key), payload = next(iter(client.stored.items()))
    assert (bucket, key) == (
        "exports",
        f"_poc/{RUN_ID}/presigned.txt",
    )  # inside the cleanup's reach
    assert client.presigned == [
        {"method": "get_object", "params": {"Bucket": "exports", "Key": key}, "expires": 60}
    ]
    assert f"{len(payload)} bytes idénticos" in detail
    assert FakePresigner.SIGNATURE not in detail
    assert FakePresigner.SIGNATURE not in capsys.readouterr().out


def test_the_presigned_download_fails_if_the_bytes_differ(
    poc: ModuleType, settings: S3Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(poc, "_download", lambda _url: b"otra cosa")

    with pytest.raises(ValueError, match="no coincide con el subido"):
        poc.check_presigned_url(_run(poc, settings, FakePresigner()))


def test_download_refuses_a_url_that_is_not_http(poc: ModuleType) -> None:
    with pytest.raises(ValueError, match="no es http ni https"):
        poc._download("file:///etc/hostname")


def test_download_reads_the_body_of_an_http_url(
    poc: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("no_proxy", "*")  # a proxy in the environment must not sit in between

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"contenido")

        def log_message(self, format: str, *args: Any) -> None:
            """Keep the test output clean."""

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        body = poc._download(f"http://127.0.0.1:{server.server_port}/x")
    finally:
        server.shutdown()
        server.server_close()
        thread.join()

    assert body == b"contenido"


# --- cleanup --------------------------------------------------------------------------------


def test_delete_prefix_removes_only_the_prefix_of_the_run(poc: ModuleType) -> None:
    mine = _run_keys(f"_poc/{RUN_ID}/", 5)
    others = _run_keys("_poc/aaaaaaaaaaaa/", 2) | {"silver/events/part-0.parquet", "_init/warmup"}
    client = FakeS3(lakehouse=mine | others, exports={f"_poc/{RUN_ID}/x.txt"})

    removed = poc.delete_prefix(client, "lakehouse", f"_poc/{RUN_ID}/")

    assert removed == 5
    assert client.objects["lakehouse"] == others
    assert client.objects["exports"] == {f"_poc/{RUN_ID}/x.txt"}


def test_delete_prefix_of_an_empty_prefix_deletes_nothing(poc: ModuleType) -> None:
    client = FakeS3(exports={"otro"})

    assert poc.delete_prefix(client, "exports", f"_poc/{RUN_ID}/") == 0
    assert client.delete_batches == []


def test_delete_prefix_deletes_in_batches_of_a_thousand(poc: ModuleType) -> None:
    client = FakeS3(lakehouse=_run_keys(f"_poc/{RUN_ID}/", 2345))

    removed = poc.delete_prefix(client, "lakehouse", f"_poc/{RUN_ID}/")

    assert removed == 2345
    assert client.delete_batches == [1000, 1000, 345]
    assert client.objects["lakehouse"] == set()


@pytest.mark.parametrize(
    "prefix",
    [
        "",
        "_poc/",
        "_poc",
        f"_poc/{RUN_ID}",
        "_poc/abc/",
        "_poc/0123456789AB/",
        f"_poc/{RUN_ID}/../",
        f"_poc/{RUN_ID}/events/",
        f"x/_poc/{RUN_ID}/",
        "silver/",
    ],
)
def test_delete_prefix_refuses_anything_but_the_prefix_of_a_run(
    poc: ModuleType, prefix: str
) -> None:
    client = FakeS3(lakehouse={"silver/a", f"_poc/{RUN_ID}/a"})

    with pytest.raises(ValueError, match="prefijo no permitido"):
        poc.delete_prefix(client, "lakehouse", prefix)

    assert client.delete_batches == []
    assert len(client.objects["lakehouse"]) == 2


def test_delete_prefix_reports_the_objects_the_store_refused_to_delete(poc: ModuleType) -> None:
    key = f"_poc/{RUN_ID}/events/part-00000.parquet"
    client = FakeS3(lakehouse={key})
    client.refuse[key] = "AccessDenied"

    with pytest.raises(RuntimeError, match=r"1 objeto\(s\) sin borrar.*part-00000.*AccessDenied"):
        poc.delete_prefix(client, "lakehouse", f"_poc/{RUN_ID}/")


def test_delete_prefix_fails_if_the_store_still_lists_objects_afterwards(poc: ModuleType) -> None:
    client = FakeS3(lakehouse=_run_keys(f"_poc/{RUN_ID}/", 3))
    client.delete_nothing = True

    with pytest.raises(RuntimeError, match=r"quedan 3 objeto\(s\) en lakehouse/_poc/"):
        poc.delete_prefix(client, "lakehouse", f"_poc/{RUN_ID}/")


def test_delete_prefix_removes_the_empty_directories_a_store_keeps(poc: ModuleType) -> None:
    client = FakeS3(keep_folders=True, lakehouse=_run_keys(f"_poc/{RUN_ID}/", 3))
    assert client.folders["lakehouse"] == {"_poc/", f"_poc/{RUN_ID}/", f"_poc/{RUN_ID}/events/"}

    removed = poc.delete_prefix(client, "lakehouse", f"_poc/{RUN_ID}/")

    assert removed == 3
    assert client.objects["lakehouse"] == set()
    assert client.folders["lakehouse"] == set()  # the run's directories and `_poc/` itself


def test_delete_prefix_removes_nested_directories_from_the_deepest_up(poc: ModuleType) -> None:
    # The layout of a partitioned Delta table: a directory only goes once what is in it has gone.
    prefix = f"_poc/{RUN_ID}/"
    keys = {
        f"{prefix}events/_delta_log/{0:020d}.json",
        f"{prefix}events/event_date=2026-11-02/part-00000.parquet",
        f"{prefix}events/event_date=2026-11-03/sub/part-00001.parquet",
    }
    client = FakeS3(keep_folders=True, lakehouse=keys)

    assert poc.delete_prefix(client, "lakehouse", prefix) == 3

    assert client.folders["lakehouse"] == set()


def test_delete_prefix_removes_the_directory_of_a_run_without_subdirectories(
    poc: ModuleType,
) -> None:
    # The exports bucket holds one object straight under the prefix of the run. Once deleted the
    # run's directory is empty, and no listing of it by name shows it any more.
    client = FakeS3(keep_folders=True, exports={f"_poc/{RUN_ID}/presigned.txt"})

    removed = poc.delete_prefix(client, "exports", f"_poc/{RUN_ID}/")

    assert removed == 1
    assert client.folders["exports"] == set()


def test_delete_prefix_leaves_the_directories_of_another_run_alone(poc: ModuleType) -> None:
    other = "_poc/aaaaaaaaaaaa/"
    client = FakeS3(
        keep_folders=True, lakehouse=_run_keys(f"_poc/{RUN_ID}/", 2) | _run_keys(other, 2)
    )

    poc.delete_prefix(client, "lakehouse", f"_poc/{RUN_ID}/")

    assert client.objects["lakehouse"] == _run_keys(other, 2)
    assert client.folders["lakehouse"] == {"_poc/", other, f"{other}events/"}


def test_delete_prefix_fails_if_the_store_keeps_listing_the_directories(poc: ModuleType) -> None:
    client = FakeS3(keep_folders=True, lakehouse=_run_keys(f"_poc/{RUN_ID}/", 2))
    client.keep_all_folders = True

    with pytest.raises(RuntimeError, match=r"quedan 2 prefijo\(s\) vacío\(s\) en lakehouse/_poc/"):
        poc.delete_prefix(client, "lakehouse", f"_poc/{RUN_ID}/")


def test_the_cleanup_does_not_report_the_head_of_a_secret_the_cut_splits(
    poc: ModuleType, settings: S3Settings
) -> None:
    class Refusing(FakeS3):
        def get_paginator(self, operation: str) -> FakeS3:
            raise PermissionError(_cut_through(poc, SECRET_KEY))

    result = poc.clean_up(_run(poc, settings, Refusing(lakehouse=set(), exports=set())))

    assert not result.ok
    assert SECRET_KEY[:6] not in result.detail


# --- main: output and exit code -------------------------------------------------------------


@pytest.fixture
def platform(
    poc: ModuleType, settings: S3Settings, monkeypatch: pytest.MonkeyPatch
) -> tuple[ModuleType, FakeS3]:
    """The script wired to an in-memory store and to checks that pass without Spark."""
    client = FakeS3(lakehouse=set(), exports=set())

    def passing(_run: Any) -> str:
        return "todo bien"

    monkeypatch.setattr(poc, "S3Settings", lambda **_kwargs: settings)
    monkeypatch.setattr(poc, "make_s3_client", lambda _settings: client)
    monkeypatch.setattr(poc, "check_delta_write", passing)
    monkeypatch.setattr(poc, "check_duckdb_read", passing)
    monkeypatch.setattr(poc, "check_presigned_url", passing)
    return poc, client


def test_main_prints_a_row_per_check_and_exits_0_when_all_pass(
    platform: tuple[ModuleType, FakeS3], capsys: pytest.CaptureFixture[str]
) -> None:
    poc, _client = platform

    code = poc.main()

    out = capsys.readouterr().out
    assert code == 0
    for name in ("delta-spark", "duckdb", "url-firmada", "limpieza"):
        assert name in out
    assert len(re.findall(r"^OK ", out, re.MULTILINE)) == 4  # three checks and the cleanup
    assert "FALLO" not in out
    assert "3/3 OK" in out


def test_main_exits_1_when_a_check_fails_and_still_runs_the_others(
    platform: tuple[ModuleType, FakeS3],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    poc, _client = platform

    def failing(_run: Any) -> str:
        raise ConnectionError("el almacén no contesta")

    monkeypatch.setattr(poc, "check_duckdb_read", failing)

    code = poc.main()

    out = capsys.readouterr().out
    assert code == 1
    assert "FALLO" in out
    assert "duckdb" in out
    assert "ConnectionError: el almacén no contesta" in out
    assert "url-firmada" in out
    assert "2/3 OK" in out


def test_main_skips_duckdb_when_the_table_was_not_written(
    platform: tuple[ModuleType, FakeS3],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    poc, _client = platform
    reads: list[str] = []

    def failing(_run: Any) -> str:
        raise RuntimeError("Spark no arranca")

    def reading(_run: Any) -> str:
        reads.append("duckdb")
        return "no debería ejecutarse"

    monkeypatch.setattr(poc, "check_delta_write", failing)
    monkeypatch.setattr(poc, "check_duckdb_read", reading)

    code = poc.main()

    out = capsys.readouterr().out
    assert code == 1
    assert reads == []
    assert "omitida" in out
    assert "1/3 OK" in out


def test_main_never_prints_a_credential_even_if_an_error_carries_it(
    platform: tuple[ModuleType, FakeS3],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    poc, _client = platform

    def leaking(_run: Any) -> str:
        raise PermissionError(f"AccessDenied para {ACCESS_KEY} con {SECRET_KEY}")

    monkeypatch.setattr(poc, "check_presigned_url", leaking)

    code = poc.main()

    captured = capsys.readouterr()
    assert code == 1
    assert "PermissionError: AccessDenied para *** con ***" in captured.out
    for secret in (ACCESS_KEY, SECRET_KEY):
        assert secret not in captured.out
        assert secret not in captured.err


def test_main_cleans_up_what_the_checks_left_in_both_buckets(
    platform: tuple[ModuleType, FakeS3],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    poc, client = platform
    survivors = {"silver/events/part-0.parquet"}
    client.objects["lakehouse"] |= survivors

    def writing(run: Any) -> str:
        client.objects["lakehouse"] |= _run_keys(run.prefix, 4)
        client.objects["exports"].add(f"{run.prefix}presigned.txt")
        return "escrito"

    monkeypatch.setattr(poc, "check_delta_write", writing)

    code = poc.main()

    out = capsys.readouterr().out
    assert code == 0
    assert client.objects["lakehouse"] == survivors
    assert client.objects["exports"] == set()
    assert "4 objeto(s) en lakehouse y 1 en exports" in out


def test_main_cleans_up_even_when_a_check_raises_something_unexpected(
    platform: tuple[ModuleType, FakeS3], monkeypatch: pytest.MonkeyPatch
) -> None:
    poc, client = platform

    def interrupted(run: Any) -> str:
        client.objects["lakehouse"] |= _run_keys(run.prefix, 2)
        raise KeyboardInterrupt

    monkeypatch.setattr(poc, "check_delta_write", interrupted)

    with pytest.raises(KeyboardInterrupt):
        poc.main()

    assert client.objects["lakehouse"] == set()


def test_main_exits_1_when_the_cleanup_leaves_objects_behind(
    platform: tuple[ModuleType, FakeS3],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    poc, client = platform
    client.delete_nothing = True

    def writing(run: Any) -> str:
        client.objects["lakehouse"].add(f"{run.prefix}stuck")
        return "escrito"

    monkeypatch.setattr(poc, "check_delta_write", writing)

    code = poc.main()

    out = capsys.readouterr().out
    assert code == 1
    assert "FALLO  limpieza" in out
    assert "quedan 1 objeto(s)" in out
    assert "3/3 OK" in out  # the checks passed; the leftovers are what fails the run


def test_main_stops_before_starting_spark_when_the_store_does_not_answer(
    platform: tuple[ModuleType, FakeS3],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    poc, client = platform
    client.unreachable = True
    monkeypatch.setattr(poc, "check_delta_write", pytest.fail)

    code = poc.main()

    captured = capsys.readouterr()
    assert code == 1
    assert "No se puede usar el almacén S3 de http://localhost:8333" in captured.err
    assert "ConnectionError" in captured.err
    assert "make up" in captured.err
    assert captured.out == ""  # no table: nothing ran, so nothing was written to clean up


def test_main_stops_when_a_bucket_is_missing(
    platform: tuple[ModuleType, FakeS3], capsys: pytest.CaptureFixture[str]
) -> None:
    poc, client = platform
    del client.objects["exports"]

    code = poc.main()

    err = capsys.readouterr().err
    assert code == 1
    assert "404 Not Found: exports" in err


def test_main_reports_missing_settings_by_variable_and_exits_1(
    poc: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.setattr(poc, "ROOT", tmp_path)  # no .env here

    code = poc.main()

    err = capsys.readouterr().err
    assert code == 1
    assert "Falta la variable STREAMHOUSE_S3_ACCESS_KEY" in err
    assert "Falta la variable STREAMHOUSE_S3_SECRET_KEY" in err


def test_main_reads_the_env_file_of_the_project_root(
    poc: ModuleType,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / ".env").write_text(
        f"STREAMHOUSE_S3_ACCESS_KEY={ACCESS_KEY}\nSTREAMHOUSE_S3_SECRET_KEY={SECRET_KEY}\n"
        "STREAMHOUSE_S3_ENDPOINT=http://almacen:9000\n"
    )
    monkeypatch.setattr(poc, "ROOT", tmp_path)
    monkeypatch.setattr(
        poc, "make_s3_client", lambda _settings: FakeS3(lakehouse=set(), exports=set())
    )
    monkeypatch.setattr(poc, "check_delta_write", lambda _run: "ok")
    monkeypatch.setattr(poc, "check_duckdb_read", lambda _run: "ok")
    monkeypatch.setattr(poc, "check_presigned_url", lambda _run: "ok")
    monkeypatch.chdir(tmp_path.parent)  # the working directory must not matter

    code = poc.main()

    out = capsys.readouterr().out
    assert code == 0
    assert "http://almacen:9000" in out


def test_main_reports_a_client_that_cannot_be_built(
    platform: tuple[ModuleType, FakeS3],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    poc, _client = platform

    def broken(_settings: Any) -> None:
        raise ValueError(f"Invalid endpoint: {ACCESS_KEY}")

    monkeypatch.setattr(poc, "make_s3_client", broken)

    code = poc.main()

    err = capsys.readouterr().err
    assert code == 1
    assert "crear el cliente" in err
    assert ACCESS_KEY not in err


def test_a_failed_check_does_not_report_the_head_of_a_secret_the_cut_splits(
    poc: ModuleType, settings: S3Settings
) -> None:
    def leaking(_run: Any) -> str:
        raise RuntimeError(_cut_through(poc, SECRET_KEY))

    result = poc._timed(1, "delta-spark", _run(poc, settings, FakeS3()), leaking)

    assert not result.ok
    assert SECRET_KEY[:6] not in result.detail


def test_main_does_not_print_the_head_of_a_secret_the_cut_splits_when_the_client_fails(
    platform: tuple[ModuleType, FakeS3],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    poc, _client = platform

    def broken(_settings: Any) -> None:
        raise ValueError(_cut_through(poc, SECRET_KEY))

    monkeypatch.setattr(poc, "make_s3_client", broken)

    code = poc.main()

    captured = capsys.readouterr()
    assert code == 1
    assert "crear el cliente" in captured.err
    assert SECRET_KEY[:6] not in captured.out + captured.err


def test_main_does_not_print_the_head_of_a_secret_the_cut_splits_when_the_store_fails(
    platform: tuple[ModuleType, FakeS3],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    poc, client = platform

    def refusing(*, Bucket: str) -> dict[str, Any]:
        raise PermissionError(_cut_through(poc, SECRET_KEY))

    monkeypatch.setattr(client, "head_bucket", refusing)

    code = poc.main()

    captured = capsys.readouterr()
    assert code == 1
    assert "No se puede usar el almacén S3" in captured.err
    assert SECRET_KEY[:6] not in captured.out + captured.err
