"""House rules of the application image, checked statically.

`make hadolint` lints the Dockerfile and `integration.yml` builds it; what is asserted here is
what a typo would break silently: a root user, a COPY that `.dockerignore` hides, a build context
without the files the package metadata needs.
"""

import re
import tomllib
from pathlib import Path

from streamlit import config as streamlit_config

from streamhouse.streaming import versions

ROOT = Path(__file__).resolve().parents[2]
DOCKERFILE = (ROOT / "Dockerfile").read_text()
JOINED_INSTRUCTIONS = [
    line.strip()
    for line in re.sub(r"\\\n\s*", " ", DOCKERFILE).splitlines()
    if line.strip() and not line.startswith("#")
]
INSTRUCTIONS = [
    line.strip() for line in DOCKERFILE.splitlines() if line.strip() and not line.startswith("#")
]
ALLOWED_IN_CONTEXT = {"pyproject.toml", "uv.lock", "README.md", "LICENSE", "src", "config", "dbt"}
PINNED_FROM = re.compile(r"^FROM \S+@(?:\$\{\w+_DIGEST\}|sha256:[0-9a-f]{64})(?: AS \w+)?$")


def _dockerignore() -> list[str]:
    lines = (ROOT / ".dockerignore").read_text().splitlines()
    return [line.strip() for line in lines if line.strip() and not line.startswith("#")]


def _copied_from_context() -> set[str]:
    sources: set[str] = set()
    for line in INSTRUCTIONS:
        if line.startswith("COPY ") and "--from=" not in line:
            words = [word for word in line.split()[1:] if not word.startswith("--")]
            sources.update(word.rstrip("/") for word in words[:-1])
    return sources


def test_the_build_context_is_closed_by_default_and_opens_only_what_the_image_needs() -> None:
    patterns = _dockerignore()

    opened = [pattern for pattern in patterns if pattern.startswith("!")]

    assert patterns[0] == "*"
    assert {pattern.removeprefix("!").rstrip("/") for pattern in opened} == ALLOWED_IN_CONTEXT
    # Closed again: the bytecode caches a local run leaves inside src/ and what dbt writes next
    # to its project (compiled SQL, logs, packages).
    assert [pattern for pattern in patterns[1:] if pattern not in opened] == [
        "**/__pycache__/",
        "**/*.py[cod]",
        "dbt/target/",
        "dbt/logs/",
        "dbt/dbt_packages/",
    ]


def test_every_file_the_dockerfile_copies_is_in_the_build_context() -> None:
    assert _copied_from_context() <= ALLOWED_IN_CONTEXT


def test_the_package_metadata_files_are_in_the_build_context() -> None:
    # hatch reads `readme` and `license-files` to build the project: without them the build fails.
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    needed = {project["readme"], *project["license-files"]}

    assert needed <= _copied_from_context() | {"README.md", "LICENSE"}
    assert needed <= ALLOWED_IN_CONTEXT


def test_the_image_runs_as_an_unprivileged_user_without_a_shell() -> None:
    assert "USER 10001" in INSTRUCTIONS
    assert INSTRUCTIONS.index("USER 10001") > max(
        i for i, line in enumerate(INSTRUCTIONS) if line.startswith("RUN ")
    ), "USER debe ir después del último RUN"
    assert any(
        "useradd" in line and "10001" in line and "/usr/sbin/nologin" in line
        for line in INSTRUCTIONS
    )


def test_the_image_starts_the_cli_and_stays_slim() -> None:
    assert 'ENTRYPOINT ["streamhouse"]' in INSTRUCTIONS
    assert 'CMD ["--help"]' in INSTRUCTIONS
    runtime = DOCKERFILE.split("FROM ")[-1]
    assert runtime.count("apt-get install") == 1
    assert "astral-sh/uv" not in runtime


def test_apt_only_upgrades_packages_of_the_base_to_exact_versions() -> None:
    # The one use of apt in the runtime stage: Debian security fixes the pinned base still lacks.
    # No new package, no floating version, no package lists left in the layer.
    step = " ".join(next(x for x in JOINED_INSTRUCTIONS if "apt-get install" in x).split())
    packages = step.split(" --only-upgrade ")[1].split(" && ")[0].split()

    assert step.startswith("RUN apt-get update && apt-get install --yes --no-install-recommends ")
    assert packages
    assert [p for p in packages if not re.fullmatch(r"[a-z0-9.+-]+=\d[^\s=]*", p)] == []
    assert step.endswith(" && rm -rf /var/lib/apt/lists/*")


def test_the_builder_uses_a_pinned_uv_and_the_lock_file() -> None:
    assert "FROM ghcr.io/astral-sh/uv:${UV_VERSION}@${UV_IMAGE_DIGEST} AS uv" in INSTRUCTIONS
    assert "COPY --from=uv /uv /uvx /bin/" in INSTRUCTIONS
    syncs = [line for line in INSTRUCTIONS if "uv sync" in line]
    assert len(syncs) == 2
    assert all("--locked" in line and "--no-dev" in line for line in syncs)
    assert "--no-install-project" in syncs[0]


def _arg_default(name: str, text: str = DOCKERFILE) -> str:
    match = re.search(rf"^ARG {name}=(\S+)$", text, re.M)
    assert match, f"falta ARG {name} con valor por defecto"
    return match.group(1)


def test_every_from_is_pinned_by_digest() -> None:
    froms = [line for line in JOINED_INSTRUCTIONS if line.startswith("FROM ")]

    assert len(froms) == 3
    assert [line for line in froms if not PINNED_FROM.fullmatch(line)] == []


def test_the_digest_defaults_are_the_ones_of_versions_env() -> None:
    env = versions.versions_env()

    assert _arg_default("PYTHON_IMAGE_DIGEST") == env["PYTHON_IMAGE_DIGEST"]
    assert _arg_default("UV_VERSION") == env["UV_VERSION"]
    assert _arg_default("UV_IMAGE_DIGEST") == env["UV_IMAGE_DIGEST"]


def test_the_images_carry_version_revision_and_licenses() -> None:
    runtime = _runtime_stage()
    labels = " ".join(
        line
        for line in re.sub(r"\\\n\s*", " ", runtime).splitlines()
        if line.strip().startswith("LABEL ")
    )

    assert _arg_default("VERSION", runtime) == "dev"
    assert _arg_default("REVISION", runtime) == "unknown"
    assert 'org.opencontainers.image.version="${VERSION}"' in labels
    assert 'org.opencontainers.image.revision="${REVISION}"' in labels
    assert 'org.opencontainers.image.licenses="MIT"' in labels


def test_the_app_image_has_a_spill_directory_owned_by_its_user() -> None:
    runtime_lines = [
        line.strip()
        for line in re.sub(r"\\\n\s*", " ", _runtime_stage()).splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    spill = "install -d -o 10001 -g 10001 -m 700 /var/lib/streamhouse/spill"
    matches = [
        i for i, line in enumerate(runtime_lines) if line.startswith("RUN ") and spill in line
    ]

    assert len(matches) == 1
    assert matches[0] < runtime_lines.index("USER 10001")


def test_hadolint_has_no_silenced_rules_without_a_reason() -> None:
    text = (ROOT / ".hadolint.yaml").read_text()
    ignored = re.search(r"^ignored:\s*(.*)$", text, re.M)

    assert ignored
    assert ignored.group(1).strip() == "[]"


def test_both_syncs_install_the_extras_the_image_runs() -> None:
    """producer (simulator), serving (smoke, and the API: the services api and api-migrate),
    lakehouse (DuckDB: the Airflow reconcile task), quality (dbt and Great Expectations: the
    Gold build and the validations) and dashboard (Streamlit: the service dashboard)."""
    syncs = [line for line in INSTRUCTIONS if "uv sync" in line]

    assert [set(re.findall(r"--extra (\S+)", line)) for line in syncs] == [
        {"producer", "serving", "lakehouse", "quality", "dashboard"}
    ] * 2


def test_streamlit_sends_no_usage_statistics_from_the_image() -> None:
    """``dashboard serve`` says so on its command line too; the variable covers any other
    ``streamlit`` run in the image. Its name is the one Streamlit reads for that option."""
    variable = streamlit_config._config_options_template["browser.gatherUsageStats"].env_var

    assert variable == "STREAMLIT_BROWSER_GATHER_USAGE_STATS"
    assert re.search(rf"\b{variable}=false\b", _runtime_stage())


def test_the_serving_extra_brings_what_the_api_commands_import() -> None:
    # `api serve` runs FastAPI on uvicorn; `api migrate` runs Alembic; both SQLAlchemy on psycopg.
    extras = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"][
        "optional-dependencies"
    ]
    names = {re.split(r"[<>=\[ ]", requirement)[0] for requirement in extras["serving"]}

    assert {"fastapi", "uvicorn", "sqlalchemy", "alembic", "psycopg"} <= names


def test_the_quality_extra_pins_dbt_and_great_expectations_on_the_lakehouse_duckdb() -> None:
    extras = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"][
        "optional-dependencies"
    ]
    quality = set(extras["quality"])

    assert {"dbt-core==1.12.6", "dbt-duckdb==1.11.1", "great-expectations==1.24.1"} <= quality
    # The same DuckDB and pyarrow as the lakehouse extra: dbt and `duck.connect` share one engine.
    assert {r for r in quality if r.startswith(("duckdb", "pyarrow"))} == set(extras["lakehouse"])


def _runtime_stage() -> str:
    return DOCKERFILE.split("\nFROM ")[-1]


def test_the_duckdb_extensions_are_baked_into_the_image_at_build_time() -> None:
    """delta and httpfs are installed in the builder: a read-only container without network
    (and user 10001 has no home for DuckDB's default ~/.duckdb) only loads them."""
    builder = DOCKERFILE.split("AS builder\n")[1].split("\nFROM ")[0]
    bake = [line for line in builder.split("\nRUN ") if "INSTALL delta" in line]

    assert len(bake) == 1
    assert "/app/.venv/bin/python" in bake[0]
    assert "SET extension_directory='/app/duckdb-extensions'" in bake[0]
    assert "INSTALL httpfs" in bake[0]
    assert "COPY --from=builder /app/duckdb-extensions /app/duckdb-extensions" in INSTRUCTIONS


def test_the_runtime_points_duckdb_dbt_and_gx_at_writable_or_baked_places() -> None:
    runtime = _runtime_stage()
    env = dict(
        re.findall(r"(STREAMHOUSE_DUCKDB_EXTENSION_DIRECTORY|DBT_\w+|GX_\w+)=(\S+)", runtime)
    )

    assert env == {
        "STREAMHOUSE_DUCKDB_EXTENSION_DIRECTORY": "/app/duckdb-extensions",
        "DBT_TARGET_PATH": "/tmp/dbt/target",  # noqa: S108 - the tmpfs of the read-only container
        "DBT_LOG_PATH": "/tmp/dbt/logs",  # noqa: S108
        "GX_ANALYTICS_ENABLED": "false",
    }
    assert "ARROW_DEFAULT_MEMORY_POOL=jemalloc" in runtime
    assert 'DUCKDB_JE_MALLOC_CONF="narenas:4"' in runtime


def test_the_lakehouse_extra_brings_duckdb_without_spark() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    extras = project["optional-dependencies"]
    names = {re.split(r"[<>=\[ ]", requirement)[0] for requirement in extras["lakehouse"]}

    assert names == {"duckdb", "pyarrow"}
    duckdb = {r for r in extras["lakehouse"] if r.startswith("duckdb")}
    assert duckdb == {r for r in extras["streaming"] if r.startswith("duckdb")}


def test_the_dbt_project_ships_in_the_runtime_image() -> None:
    """``streamhouse gold build --target prod`` runs the project at /app/dbt (the WORKDIR's dbt/):
    copied into the runtime stage, root-owned and world-readable, never writable by 10001."""
    runtime = _runtime_stage()

    assert "COPY dbt ./dbt" in [line.strip() for line in runtime.splitlines()]
    assert "WORKDIR /app" in runtime
    assert "--chown" not in runtime
    assert (ROOT / "dbt" / "dbt_project.yml").is_file()
    assert (ROOT / "dbt" / "profiles.yml").is_file()
