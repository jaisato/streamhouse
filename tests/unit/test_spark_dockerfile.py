"""House rules of the Spark image (``docker/spark/Dockerfile``), checked statically.

`make hadolint` lints it and `integration.yml` builds it and runs it; what is asserted here is what
would break silently: a base tag that drifts from ``versions.py``, a pyspark in the virtual
environment that shadows the distribution's, a root user, a COPY that the build context hides.
"""

import json
import os
import re
import subprocess
from pathlib import Path

import pytest

from streamhouse.streaming import versions

ROOT = Path(__file__).resolve().parents[2]
SPARK_DIR = ROOT / "docker" / "spark"
DOCKERFILE = (SPARK_DIR / "Dockerfile").read_text()
ENTRYPOINT = SPARK_DIR / "entrypoint.sh"
BAKE_JARS = SPARK_DIR / "bake-jars.sh"


def _instructions(text: str) -> list[str]:
    """Return the instructions with their continuation lines joined."""
    joined = re.sub(r"\\\n\s*", " ", text)
    return [
        line.strip() for line in joined.splitlines() if line.strip() and not line.startswith("#")
    ]


INSTRUCTIONS = _instructions(DOCKERFILE)
RUNTIME = _instructions(DOCKERFILE.split("\nFROM ")[-1])


def _arg_default(name: str, text: str = DOCKERFILE) -> str:
    match = re.search(rf"^ARG {name}=(\S+)$", text, re.M)
    assert match, f"falta ARG {name} con valor por defecto"
    return match.group(1)


def test_the_build_args_default_to_the_pinned_versions() -> None:
    assert _arg_default("SPARK_IMAGE_TAG") == versions.SPARK_IMAGE_TAG
    assert _arg_default("UV_VERSION") == versions.UV_VERSION


def test_the_digest_defaults_are_the_ones_of_versions_env() -> None:
    env = versions.versions_env()

    assert _arg_default("SPARK_IMAGE_DIGEST") == env["SPARK_IMAGE_DIGEST"]
    assert _arg_default("UV_IMAGE_DIGEST") == env["UV_IMAGE_DIGEST"]


def _stages() -> dict[str, list[str]]:
    """The instructions of each stage, by name (the last one, unnamed, is ``runtime``)."""
    stages: dict[str, list[str]] = {}
    current: list[str] = []
    for line in INSTRUCTIONS:
        if line.startswith("FROM "):
            words = line.split()
            current = stages.setdefault(words[3] if len(words) > 3 else "runtime", [])
        current.append(line)
    return stages


STAGES = _stages()


def test_the_spark_stages_start_from_the_tag_of_versions_env() -> None:
    froms = [line for line in INSTRUCTIONS if line.startswith("FROM ")]

    assert froms == [
        "FROM ghcr.io/astral-sh/uv:${UV_VERSION}@${UV_IMAGE_DIGEST} AS uv",
        "FROM apache/spark:${SPARK_IMAGE_TAG}@${SPARK_IMAGE_DIGEST} AS python",
        "FROM python AS jars",
        "FROM python AS builder",
        "FROM apache/spark:${SPARK_IMAGE_TAG}@${SPARK_IMAGE_DIGEST}",
    ]


def test_every_from_is_pinned_by_digest() -> None:
    pinned = re.compile(r"^FROM \S+@(?:\$\{\w+_DIGEST\}|sha256:[0-9a-f]{64})(?: AS \w+)?$")
    seen_stages: set[str] = set()
    for line in INSTRUCTIONS:
        if not line.startswith("FROM "):
            continue
        words = line.split()
        base = words[1]
        if base not in seen_stages:
            assert pinned.fullmatch(line), line
        if len(words) > 3 and words[2] == "AS":
            seen_stages.add(words[3])


def test_the_images_carry_version_revision_and_licenses() -> None:
    runtime_raw = DOCKERFILE.split("\nFROM ")[-1]
    labels = " ".join(line for line in RUNTIME if line.startswith("LABEL "))

    assert _arg_default("VERSION", runtime_raw) == "dev"
    assert _arg_default("REVISION", runtime_raw) == "unknown"
    assert 'org.opencontainers.image.version="${VERSION}"' in labels
    assert 'org.opencontainers.image.revision="${REVISION}"' in labels
    assert 'org.opencontainers.image.licenses="MIT"' in labels


def test_the_jars_stage_depends_only_on_python_and_its_three_files() -> None:
    # Any input of this stage invalidates the Ivy download (about 1.1 GB): no source, no lock file.
    copies = [line for line in STAGES["jars"] if line.startswith("COPY ")]

    assert copies == [
        "COPY docker/versions.env docker/spark/bake-jars.sh docker/spark/noop.py /opt/streamhouse/"
    ]
    assert not any("src" in line or "uv.lock" in line for line in STAGES["jars"])


def test_the_runtime_copies_the_jars_before_python_and_the_virtual_environment() -> None:
    # Layers go from what changes least to what changes most: a code change rewrites only the venv.
    copies = [line for line in STAGES["runtime"] if line.startswith("COPY ")]

    def index(prefix: str) -> int:
        return next(i for i, line in enumerate(copies) if line.startswith(prefix))

    assert index("COPY --from=jars /opt/streamhouse/jars/") == 0
    assert index("COPY --from=jars") < index("COPY --from=python /opt/python")
    assert index("COPY --from=python /opt/python") < index("COPY --from=builder /app/.venv")


def test_only_the_python_stage_runs_as_root() -> None:
    for name, lines in STAGES.items():
        users = [line for line in lines if line.startswith("USER ")]
        if name == "python":
            assert users == ["USER 0", "USER 185"]
        elif name in ("jars", "builder"):
            assert users == []  # they inherit USER 185 from the python stage


def test_the_uv_cache_lives_in_a_build_mount_not_in_a_layer() -> None:
    syncs = [line for line in STAGES["builder"] if "uv sync" in line]

    assert syncs
    assert all("--mount=type=cache,target=/tmp/uv-cache" in line for line in syncs)


def test_the_virtual_environment_comes_from_the_lock_without_pyspark() -> None:
    # PySpark comes from the distribution (PYTHONPATH): a wheel in the venv would shadow it and the
    # Python side could drift from the jars.
    syncs = [line for line in INSTRUCTIONS if "uv sync" in line]

    assert len(syncs) == 2
    for line in syncs:
        assert "--locked" in line
        assert "--no-dev" in line
        assert "--extra streaming" in line
        assert "--no-install-package pyspark" in line
    assert "--no-install-project" in syncs[0]
    assert "uv python install 3.12" in DOCKERFILE
    assert "UV_PYTHON_INSTALL_DIR=/opt/python" in DOCKERFILE


def test_python_points_spark_at_the_virtual_environment() -> None:
    env = " ".join(line for line in RUNTIME if line.startswith("ENV "))

    assert "PYSPARK_PYTHON=/app/.venv/bin/python" in env
    assert "PYSPARK_DRIVER_PYTHON=/app/.venv/bin/python" in env
    # The entrypoint computes it from the py4j zip the distribution ships.
    assert "PYTHONPATH" not in env


def test_the_image_tells_the_driver_that_the_jars_are_baked() -> None:
    env = " ".join(line for line in RUNTIME if line.startswith("ENV "))

    assert "STREAMHOUSE_STREAMING_JARS_BAKED=true" in env


def test_the_entrypoint_puts_the_pyspark_and_py4j_of_the_distribution_on_the_path() -> None:
    text = ENTRYPOINT.read_text()

    assert "py4j=(/opt/spark/python/lib/py4j-*-src.zip)" in text
    assert 'export PYTHONPATH="/opt/spark/python/lib/pyspark.zip:${py4j[0]}"' in text


def test_the_runtime_runs_as_the_spark_user_of_the_base_image() -> None:
    users = [line for line in RUNTIME if line.startswith("USER ")]

    assert users == ["USER 185"]
    assert "USER 185" in RUNTIME[: next(i for i, x in enumerate(RUNTIME) if x.startswith("RUN "))]


def test_the_runtime_has_no_package_manager_no_uv_and_no_ivy() -> None:
    runtime = " ".join(RUNTIME)

    for word in ("apt-get", "pip ", "uv sync", "astral-sh/uv", "--packages", "spark.jars.ivy"):
        assert word not in runtime


def test_the_jars_are_resolved_once_at_build_time() -> None:
    jars = " ".join(STAGES["jars"])

    assert re.search(r'bake-jars\.sh "\$SPARK_PACKAGES" /opt/streamhouse/jars', jars)
    assert ". /opt/streamhouse/versions.env" in jars
    assert "COPY --from=jars /opt/streamhouse/jars/ /opt/spark/jars/" in RUNTIME


def test_the_image_starts_through_the_entrypoint_and_carries_the_oci_labels() -> None:
    assert 'ENTRYPOINT ["/opt/streamhouse/entrypoint.sh"]' in RUNTIME
    assert 'CMD ["driver", "--help"]' in RUNTIME
    labels = " ".join(line for line in RUNTIME if line.startswith("LABEL "))
    for key in ("source", "title", "description"):
        assert f"org.opencontainers.image.{key}=" in labels


# --- Build context: its own ignore file, closed by default -------------------------------------


def _ignore_patterns() -> list[str]:
    lines = (SPARK_DIR / "Dockerfile.dockerignore").read_text().splitlines()
    return [line.strip() for line in lines if line.strip() and not line.startswith("#")]


def _copied_from_context() -> set[str]:
    sources: set[str] = set()
    for line in INSTRUCTIONS:
        if line.startswith("COPY ") and "--from=" not in line:
            words = [word for word in line.split()[1:] if not word.startswith("--")]
            sources.update(word.rstrip("/") for word in words[:-1])
    return sources


def test_the_build_context_opens_only_what_the_dockerfile_copies() -> None:
    patterns = _ignore_patterns()
    opened = {p.removeprefix("!").rstrip("/") for p in patterns if p.startswith("!")}

    assert patterns[0] == "*"
    assert opened == _copied_from_context()
    assert {"docker/versions.env", "docker/spark/conf", "src", "uv.lock"} <= opened


def test_the_runtime_copies_the_json_log_configuration_for_spark() -> None:
    assert "COPY docker/spark/conf/ /opt/spark/conf/" in RUNTIME

    template = json.loads((SPARK_DIR / "conf" / "streamhouse-log.json").read_text(encoding="utf-8"))
    assert set(template) == {
        "timestamp",
        "level",
        "logger",
        "event",
        "service",
        "thread",
        "exception",
    }

    properties_lines = [
        line.strip()
        for line in (SPARK_DIR / "conf" / "log4j2.properties")
        .read_text(encoding="utf-8")
        .splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    props = {
        key.strip(): value.strip()
        for line in properties_lines
        if "=" in line
        for key, value in [line.split("=", 1)]
    }
    assert props["rootLogger.level"] == "warn"
    assert props["appender.console.target"] == "SYSTEM_ERR"
    assert props["appender.console.layout.type"] == "JsonTemplateLayout"
    assert (
        props["appender.console.layout.eventTemplateUri"]
        == "file:///opt/spark/conf/streamhouse-log.json"
    )
    assert props["logger.jetty.name"] == "org.sparkproject.jetty"
    assert props["logger.jetty.level"] == "warn"


# --- Scripts -----------------------------------------------------------------------------------


@pytest.mark.parametrize("role", ["", "shell", "--help"])
def test_the_entrypoint_rejects_an_unknown_role_with_its_usage(role: str) -> None:
    result = subprocess.run(
        ["bash", str(ENTRYPOINT), *([role] if role else [])],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode == 2
    assert "master | worker | driver" in result.stderr


def test_the_entrypoint_starts_the_three_roles() -> None:
    text = ENTRYPOINT.read_text()

    assert "org.apache.spark.deploy.master.Master" in text
    assert "--host 0.0.0.0 --port 7077 --webui-port 8080" in text
    assert "org.apache.spark.deploy.worker.Worker" in text
    assert '"${SPARK_MASTER_URL:-spark://spark-master:7077}"' in text
    assert "--webui-port 8081 --work-dir /opt/spark/work" in text
    assert 'exec /app/.venv/bin/streamhouse "$@"' in text


def _artifact(name: str) -> str:
    function = re.search(r"^artifact\(\) \{\n.*?^\}\n", BAKE_JARS.read_text(), re.M | re.S)
    assert function
    result = subprocess.run(
        ["bash", "-c", f'{function.group()}\nartifact "$1"', "bash", name],
        capture_output=True,
        text=True,
        check=True,
        env={"PATH": os.environ["PATH"]},
    )
    return result.stdout.strip()


@pytest.mark.parametrize(
    ("jar", "artifact"),
    [
        ("hadoop-aws-3.4.2.jar", "hadoop-aws"),
        ("hadoop-client-runtime-3.4.2.jar", "hadoop-client-runtime"),
        ("jackson-databind-2.21.2.jar", "jackson-databind"),
        ("zstd-jni-1.5.7-3.jar", "zstd-jni"),
        ("wildfly-openssl-2.1.4.Final.jar", "wildfly-openssl"),
        ("spark-sql-kafka-0-10_2.13-4.1.4.jar", "spark-sql-kafka-0-10_2.13"),
        ("delta-spark_4.1_2.13-4.4.1.jar", "delta-spark_4.1_2.13"),
        ("json4s-jackson_2.13-4.0.7.jar", "json4s-jackson_2.13"),
    ],
)
def test_jars_are_compared_by_artifact_without_the_version(jar: str, artifact: str) -> None:
    # A jar Ivy resolves is skipped when the distribution already has the same artifact, whatever
    # the version: two versions of one jar on the classpath fail only at run time.
    assert _artifact(jar) == artifact


def test_ivy_jar_names_lose_their_group_prefix_before_the_comparison() -> None:
    assert '"${name#*_}"' in BAKE_JARS.read_text()
