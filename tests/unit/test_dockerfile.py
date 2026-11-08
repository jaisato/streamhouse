"""House rules of the application image, checked statically.

`make hadolint` lints the Dockerfile and `integration.yml` builds it; what is asserted here is
what a typo would break silently: a root user, a COPY that `.dockerignore` hides, a build context
without the files the package metadata needs.
"""

import re
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOCKERFILE = (ROOT / "Dockerfile").read_text()
INSTRUCTIONS = [
    line.strip() for line in DOCKERFILE.splitlines() if line.strip() and not line.startswith("#")
]
ALLOWED_IN_CONTEXT = {"pyproject.toml", "uv.lock", "README.md", "LICENSE", "src", "config"}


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
    # The only thing closed again are the bytecode caches a local run leaves inside src/.
    assert [pattern for pattern in patterns[1:] if pattern not in opened] == [
        "**/__pycache__/",
        "**/*.py[cod]",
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
    assert "apt-get" not in runtime
    assert "astral-sh/uv" not in runtime


def test_the_builder_uses_a_pinned_uv_and_the_lock_file() -> None:
    assert re.search(r"COPY --from=ghcr\.io/astral-sh/uv:\d+\.\d+\.\d+ /uv /uvx /bin/", DOCKERFILE)
    syncs = [line for line in INSTRUCTIONS if "uv sync" in line]
    assert len(syncs) == 2
    assert all("--locked" in line and "--no-dev" in line for line in syncs)
    assert "--no-install-project" in syncs[0]


def test_hadolint_has_no_silenced_rules_without_a_reason() -> None:
    text = (ROOT / ".hadolint.yaml").read_text()
    ignored = re.search(r"^ignored:\s*(.*)$", text, re.M)

    assert ignored
    assert ignored.group(1).strip() == "[]"


def test_both_syncs_install_the_extras_the_image_runs() -> None:
    """producer (simulator), serving (smoke) and lakehouse (DuckDB: the Airflow reconcile task)."""
    syncs = [line for line in INSTRUCTIONS if "uv sync" in line]

    assert [set(re.findall(r"--extra (\S+)", line)) for line in syncs] == [
        {"producer", "serving", "lakehouse"}
    ] * 2


def test_the_lakehouse_extra_brings_duckdb_without_spark() -> None:
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    extras = project["optional-dependencies"]
    names = {re.split(r"[<>=\[ ]", requirement)[0] for requirement in extras["lakehouse"]}

    assert names == {"duckdb", "pyarrow"}
    duckdb = {r for r in extras["lakehouse"] if r.startswith("duckdb")}
    assert duckdb == {r for r in extras["streaming"] if r.startswith("duckdb")}
