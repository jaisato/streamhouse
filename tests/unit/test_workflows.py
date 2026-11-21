"""House rules of the GitHub Actions workflows, checked statically.

A workflow cannot be tried before it is pushed and, in a private repository, every run is paid
minutes: the rules the CI relies on are asserted here, where checking them is free.
"""

import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from streamhouse.streaming import versions

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))
PINNED_ACTION = re.compile(
    r"uses:\s+(?:[\w./-]+@[0-9a-f]{40}\s+#\s+v\d+(?:\.\d+)*|\./\.github/workflows/[\w-]+\.yml)\s*$"
)
LOCAL_WORKFLOW_CALL = re.compile(r"^\./\.github/workflows/[\w-]+\.yml$")

all_workflows = pytest.mark.parametrize("path", WORKFLOWS, ids=lambda path: path.name)
ci_and_integration = pytest.mark.parametrize("name", ["ci.yml", "integration.yml"])


def _load(name: str) -> dict[str, Any]:
    workflow: dict[str, Any] = yaml.safe_load((ROOT / ".github" / "workflows" / name).read_text())
    # YAML 1.1 reads the key `on` as the boolean True.
    workflow["on"] = workflow.pop(True)
    return workflow


def test_the_workflows_are_found() -> None:
    assert {path.name for path in WORKFLOWS} >= {
        "ci.yml",
        "databricks.yml",
        "integration.yml",
        "release.yml",
    }


@all_workflows
def test_workflow_grants_no_permissions_by_default(path: Path) -> None:
    assert _load(path.name)["permissions"] == {}


@ci_and_integration
def test_every_job_has_a_timeout_and_can_only_read_the_repository(name: str) -> None:
    for job_name, job in _load(name)["jobs"].items():
        assert isinstance(job.get("timeout-minutes"), int), f"{job_name} sin timeout-minutes"
        assert job["permissions"] == {"contents": "read"}, f"{job_name} con permisos de más"


@all_workflows
def test_every_job_has_a_timeout_or_calls_a_local_workflow(path: Path) -> None:
    allowed_caller_keys = {
        "name",
        "needs",
        "if",
        "permissions",
        "uses",
        "with",
        "secrets",
        "strategy",
        "concurrency",
    }
    for job_name, job in _load(path.name)["jobs"].items():
        if "steps" in job:
            assert isinstance(job.get("timeout-minutes"), int), f"{job_name} sin timeout-minutes"
            assert "uses" not in job, f"{job_name} mezcla steps y uses"
        else:
            uses = job.get("uses", "")
            assert isinstance(uses, str), f"{job_name}: uses no es cadena ({uses!r})"
            assert LOCAL_WORKFLOW_CALL.fullmatch(uses), f"{job_name}: uses no válido ({uses!r})"
            extra = set(job) - allowed_caller_keys
            assert not extra, f"{job_name} define claves no permitidas con workflow_call: {extra}"


@all_workflows
def test_actions_are_pinned_to_a_commit_with_their_version_in_a_comment(path: Path) -> None:
    uses = [line.strip() for line in path.read_text().splitlines() if "uses:" in line]

    assert uses
    assert [line for line in uses if not PINNED_ACTION.search(line)] == []


@all_workflows
def test_checkout_does_not_leave_credentials_behind(path: Path) -> None:
    steps = [step for job in _load(path.name)["jobs"].values() for step in job.get("steps", [])]
    checkouts = [step for step in steps if step.get("uses", "").startswith("actions/checkout@")]

    assert checkouts
    assert all(step["with"]["persist-credentials"] is False for step in checkouts)


@all_workflows
def test_no_expression_is_interpolated_in_a_run_step(path: Path) -> None:
    for job_name, job in _load(path.name)["jobs"].items():
        for step in job.get("steps", []):
            run_text = step.get("run", "")
            assert "${{" not in run_text, f"{path.name}:{job_name}:{step.get('name')}"


@ci_and_integration
def test_a_newer_run_cancels_the_one_in_progress(name: str) -> None:
    assert _load(name)["concurrency"]["cancel-in-progress"] is True


def test_ci_runs_on_pull_requests_and_when_the_release_calls_it() -> None:
    triggers = _load("ci.yml")["on"]
    assert set(triggers) == {"pull_request", "workflow_call"}
    assert triggers["workflow_call"] is None


def test_integration_runs_by_hand_or_when_the_release_calls_it() -> None:
    assert set(_load("integration.yml")["on"]) == {"workflow_dispatch", "workflow_call"}


def test_the_micro_benchmarks_only_run_on_pull_requests() -> None:
    steps = _load("ci.yml")["jobs"]["quality"]["steps"]
    bench = next(step for step in steps if step.get("id") == "bench")
    assert bench.get("if") == "${{ github.event_name == 'pull_request' }}"


def test_integration_can_skip_the_images_it_builds() -> None:
    workflow = _load("integration.yml")
    for trigger_name in ("workflow_dispatch", "workflow_call"):
        inputs = workflow["on"][trigger_name]["inputs"]
        assert set(inputs) == {"build-images"}
        spec = inputs["build-images"]
        assert spec["type"] == "boolean"
        assert spec["default"] is True

    steps = workflow["jobs"]["integration"]["steps"]
    tests_idx = _index_of_tests(steps)
    assert tests_idx is not None
    image_steps = steps[tests_idx + 1 :]
    assert len(image_steps) == 2
    for step in image_steps:
        assert step.get("if") == "${{ inputs.build-images }}"
    for step in steps[: tests_idx + 1]:
        assert step.get("if") != "${{ inputs.build-images }}"


def test_main_requires_both_ci_jobs_on_a_branch_up_to_date_with_main() -> None:
    # With no run on main, only GitHub can stop a pull request that went green against an older
    # main from being merged untested on top of the newer one.
    protection = json.loads((ROOT / ".github" / "branch-protection.json").read_text())
    checks = protection["required_status_checks"]
    ci_job_names = {job["name"] for job in _load("ci.yml")["jobs"].values()}

    assert set(checks["contexts"]) == {"Calidad", "Repositorio"} == ci_job_names
    assert checks["strict"] is True


def _pushes_only_on_tags_if_at_all(triggers: dict[str, Any]) -> bool:
    if "push" not in triggers:
        return True
    push = triggers["push"]
    return isinstance(push, dict) and set(push) == {"tags"}


@pytest.mark.parametrize(
    ("triggers", "accepted"),
    [
        ({"pull_request": None}, True),
        ({"push": {"tags": ["v*"]}}, True),
        ({"push": None}, False),
        ({"push": {"paths": ["src/**"]}}, False),
        ({"push": {"branches-ignore": ["dependabot/**"]}}, False),
        ({"push": {"branches": ["main"]}}, False),
        ({"push": {"tags": ["v*"], "paths": ["src/**"]}}, False),
    ],
    ids=["no-push", "tags", "empty-push", "paths", "branches-ignore", "branches", "tags-and-paths"],
)
def test_only_a_push_limited_to_tags_is_accepted(triggers: dict[str, Any], accepted: bool) -> None:
    assert _pushes_only_on_tags_if_at_all(triggers) is accepted


@all_workflows
def test_no_workflow_runs_on_a_branch_push_or_on_a_schedule(path: Path) -> None:
    triggers = _load(path.name)["on"]

    assert "schedule" not in triggers
    # A release workflow may start on a tag; nothing may start on a branch.
    assert _pushes_only_on_tags_if_at_all(triggers)


def test_integration_has_a_single_job_that_runs_the_integration_tests() -> None:
    jobs = _load("integration.yml")["jobs"]

    assert list(jobs) == ["integration"]
    assert jobs["integration"]["timeout-minutes"] == 40
    assert _index_of_tests(jobs["integration"]["steps"]) is not None


def _index_of_tests(steps: list[dict[str, Any]]) -> int | None:
    runs = [
        index
        for index, step in enumerate(steps)
        if step.get("run") == "uv run pytest -m integration tests/integration"
    ]
    return runs[0] if len(runs) == 1 else None


def test_integration_builds_both_images_and_runs_them_after_the_tests() -> None:
    # The build is the only place the Dockerfiles are exercised: PRs do not build images (cost).
    steps = _load("integration.yml")["jobs"]["integration"]["steps"]
    tests = _index_of_tests(steps)
    lines = [
        line.strip() for step in steps[tests + 1 :] for line in step.get("run", "").splitlines()
    ]

    # Only what comes after the tests counts, and in this order.
    assert lines == [
        "docker build -t streamhouse-app:ci .",
        "docker run --rm streamhouse-app:ci --version",
        # Renders the API's document: FastAPI, SQLAlchemy, Alembic and DuckDB import in the image.
        "docker run --rm streamhouse-app:ci api openapi --out /tmp/openapi.json",
        # The Spark image takes its build arguments from docker/versions.env, as the Makefile does.
        ". docker/versions.env",
        "docker build -f docker/spark/Dockerfile \\",
        (
            '--build-arg "SPARK_IMAGE_TAG=$SPARK_IMAGE_TAG" '
            '--build-arg "SPARK_IMAGE_DIGEST=$SPARK_IMAGE_DIGEST" \\'
        ),
        '--build-arg "UV_VERSION=$UV_VERSION" --build-arg "UV_IMAGE_DIGEST=$UV_IMAGE_DIGEST" \\',
        "-t streamhouse-spark:ci .",
        "docker run --rm streamhouse-spark:ci driver --version",
        "docker run --rm --entrypoint /opt/spark/bin/spark-submit streamhouse-spark:ci --version",
    ]


def test_integration_pulls_the_images_of_compose_before_running_the_tests() -> None:
    # On a clean runner the tests would pull the images while they start their containers: the
    # time is not predictable, and the Kafka container, whose host port is picked before the pull,
    # may find it taken by the time Docker binds it.
    steps = _load("integration.yml")["jobs"]["integration"]["steps"]
    pulls = [
        (index, line.removeprefix("docker pull ").strip())
        for index, step in enumerate(steps)
        for line in step.get("run", "").splitlines()
        if line.startswith("docker pull ")
    ]
    services = yaml.safe_load((ROOT / "compose.yaml").read_text())["services"]

    assert {image for _, image in pulls} == {
        services[name]["image"] for name in ("kafka", "objectstore", "postgres")
    }
    tests = _index_of_tests(steps)
    assert tests is not None
    assert max(index for index, _ in pulls) < tests


HADOLINT_IMAGE = re.compile(r"hadolint/hadolint:v\d+\.\d+\.\d+@sha256:[0-9a-f]{64}")
DOCKERFILES = ("Dockerfile", "docker/spark/Dockerfile", "docker/airflow/Dockerfile")


def test_ci_lints_the_dockerfile_with_the_same_hadolint_as_the_makefile() -> None:
    steps = _load("ci.yml")["jobs"]["repo-checks"]["steps"]
    step = next(step for step in steps if "hadolint" in step.get("name", ""))
    in_ci = HADOLINT_IMAGE.search(step["run"])
    in_makefile = HADOLINT_IMAGE.search((ROOT / "Makefile").read_text())

    assert in_ci
    assert in_makefile
    assert in_ci.group() == in_makefile.group()
    for dockerfile in DOCKERFILES:
        assert f"< {dockerfile}" in step["run"]


def test_the_makefile_lints_the_three_dockerfiles() -> None:
    target = re.search(r"^hadolint:.*\n((?:\t.*\n)+)", (ROOT / "Makefile").read_text(), re.M)

    assert target
    for dockerfile in DOCKERFILES:
        assert f"< {dockerfile}" in target.group(1)


def test_shellcheck_covers_the_scripts_of_the_images_in_ci_and_in_the_makefile() -> None:
    steps = _load("ci.yml")["jobs"]["repo-checks"]["steps"]
    step = next(step for step in steps if step.get("name", "").startswith("Scripts"))
    makefile = (ROOT / "Makefile").read_text()
    in_makefile = next(
        line for line in makefile.splitlines() if "shellcheck " in line and "-S warning" in line
    )

    for globs in (step["run"], in_makefile):
        assert "docker/spark/*.sh" in globs
        assert "docker/airflow/*.sh" in globs
        assert "deploy/caddy/*.sh" in globs
        assert "deploy/seaweedfs/*.sh" in globs
        assert "deploy/postgres/init/*.sh" in globs
        assert "deploy/ssh/*.sh" in globs
        assert "deploy/scripts/*.sh" in globs
        assert "scripts/*.sh" in globs


APP_BUILD_ARGS = ("PYTHON_IMAGE_DIGEST", "UV_VERSION", "UV_IMAGE_DIGEST")
SPARK_BUILD_ARGS = ("SPARK_IMAGE_TAG", "SPARK_IMAGE_DIGEST", "UV_VERSION", "UV_IMAGE_DIGEST")
AIRFLOW_BUILD_ARGS = (
    "AIRFLOW_IMAGE_TAG",
    "AIRFLOW_IMAGE_DIGEST",
    "AIRFLOW_CONSTRAINTS_SHA256",
    "AIRFLOW_VERSION",
    "AIRFLOW_PROVIDERS_DOCKER_VERSION",
    "AIRFLOW_PROVIDERS_POSTGRES_VERSION",
    "UV_VERSION",
    "UV_IMAGE_DIGEST",
    "PYTHON_IMAGE_DIGEST",
)
TRIVY_IMAGE = (
    "aquasec/trivy:0.76.2@sha256:8f6bb947dbc528902e11f2f5be52f7b519f6a39d5d148f41166f2040499768fb"
)


def test_the_makefile_builds_the_app_image_with_the_versions_of_versions_env() -> None:
    makefile = (ROOT / "Makefile").read_text()
    recipe = _recipe("docker-build")

    assert re.search(r"^IMAGE_PREFIX \?= streamhouse$", makefile, re.M)
    assert re.search(r"^TAG \?= local$", makefile, re.M)
    assert re.search(r"^VERSION \?= dev$", makefile, re.M)
    assert re.search(r"^REVISION \?= \$\(shell git rev-parse --short HEAD\)$", makefile, re.M)
    assert ". docker/versions.env" in recipe
    for name in APP_BUILD_ARGS:
        assert f'--build-arg "{name}=$${name}"' in recipe
    assert '--build-arg "VERSION=$(VERSION)"' in recipe
    assert '--build-arg "REVISION=$(REVISION)"' in recipe
    assert "-t $(IMAGE_PREFIX)-app:$(TAG)" in recipe


def test_the_makefile_builds_the_spark_image_with_the_versions_of_versions_env() -> None:
    recipe = _recipe("docker-build-spark")

    assert ". docker/versions.env" in recipe
    assert "-f docker/spark/Dockerfile" in recipe
    for name in SPARK_BUILD_ARGS:
        assert f'--build-arg "{name}=$${name}"' in recipe
    assert '--build-arg "VERSION=$(VERSION)"' in recipe
    assert '--build-arg "REVISION=$(REVISION)"' in recipe
    assert "-t $(IMAGE_PREFIX)-spark:$(TAG)" in recipe


def test_the_makefile_builds_the_airflow_image_with_the_versions_of_versions_env() -> None:
    recipe = _recipe("docker-build-airflow")

    assert ". docker/versions.env" in recipe
    assert "-f docker/airflow/Dockerfile" in recipe
    for name in AIRFLOW_BUILD_ARGS:
        assert f'--build-arg "{name}=$${name}"' in recipe
    assert '--build-arg "VERSION=$(VERSION)"' in recipe
    assert '--build-arg "REVISION=$(REVISION)"' in recipe
    assert "-t $(IMAGE_PREFIX)-airflow:$(TAG)" in recipe


def test_image_scan_uses_the_pinned_trivy() -> None:
    makefile = (ROOT / "Makefile").read_text()
    dry_run = subprocess.run(
        ["make", "-n", "image-scan", "TAG=x"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    ).stdout

    assert TRIVY_IMAGE in dry_run
    assert "--ignore-unfixed" in dry_run
    assert "--ignorefile .trivyignore.yaml" in dry_run
    assert "streamhouse-trivy-cache" in dry_run
    assert "--severity HIGH,CRITICAL --exit-code 1 streamhouse-app:x" in dry_run
    assert "--severity HIGH,CRITICAL --exit-code 1 streamhouse-airflow:x" in dry_run
    assert "--severity HIGH --exit-code 0 streamhouse-spark:x" in dry_run
    assert "--severity CRITICAL --exit-code 1 streamhouse-spark:x" in dry_run
    assert re.search(r"^\.PHONY:.* image-scan( |$)", makefile, re.M)
    assert re.search(r"^\.PHONY:.* image-digests( |$)", makefile, re.M)
    assert "imagetools inspect" in _recipe("image-digests")


def test_image_scan_can_scan_one_image_without_third_parties() -> None:
    makefile = (ROOT / "Makefile").read_text()
    assert re.search(r"^SCAN_IMAGES \?= app spark airflow$", makefile, re.M)
    assert re.search(r"^SCAN_THIRD_PARTY \?= yes$", makefile, re.M)

    result = subprocess.run(
        ["make", "-n", "image-scan", "TAG=x", "SCAN_IMAGES=spark", "SCAN_THIRD_PARTY=no"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=True,
    )

    assert "streamhouse-spark:x" in result.stdout
    assert "--severity HIGH --exit-code 0 streamhouse-spark:x" in result.stdout
    assert "--severity CRITICAL --exit-code 1 streamhouse-spark:x" in result.stdout
    assert "streamhouse-app:x" not in result.stdout
    assert "streamhouse-airflow:x" not in result.stdout
    assert "compose.yaml" not in result.stdout


@all_workflows
def test_setup_uv_installs_the_uv_of_the_spark_image(path: Path) -> None:
    steps = [step for job in _load(path.name)["jobs"].values() for step in job.get("steps", [])]
    setups = [step for step in steps if step.get("uses", "").startswith("astral-sh/setup-uv@")]

    assert [step["with"]["version"] for step in setups] == [versions.UV_VERSION] * len(setups)


def _recipe(target: str) -> str:
    found = re.search(rf"^{target}:.*\n((?:\t.*\n)+)", (ROOT / "Makefile").read_text(), re.M)
    assert found, target
    return found.group(1)


def test_streaming_logs_finds_the_driver_whatever_compose_profiles_says() -> None:
    # Without --profile '*', `COMPOSE_PROFILES=core make streaming-logs` finds no such service.
    assert _recipe("logs").split("logs -f")[0] == _recipe("streaming-logs").split("logs -f")[0]
    assert "--profile '*'" in _recipe("streaming-logs")
    assert _recipe("streaming-logs").rstrip().endswith("streaming")


@pytest.mark.parametrize(
    ("target", "command"),
    [
        ("optimize", "streamhouse streaming control optimize"),
        ("compact", "streamhouse streaming control compact"),
        ("vacuum", "streamhouse streaming control vacuum"),
        ("retention", "streamhouse streaming control retention"),
        ("backfill", "streamhouse streaming control backfill --hours $(HOURS)"),
        ("streaming-health", "streamhouse streaming control health"),
        ("streaming-metrics", "streamhouse streaming control metrics"),
    ],
)
def test_the_maintenance_targets_call_the_control_plane_through_the_cli(
    target: str, command: str
) -> None:
    makefile = (ROOT / "Makefile").read_text()

    assert _recipe(target).strip() == f"$(UV) run {command}"
    assert re.search(rf"^\.PHONY:.* {re.escape(target)}( |$)", makefile, re.M)
    assert re.search(r"^HOURS \?= 24$", makefile, re.M)


@pytest.mark.parametrize(
    ("target", "command"),
    [
        ("api-serve", "streamhouse api serve"),
        ("api-migrate", "streamhouse api migrate"),
        ("api-audit-verify", "streamhouse api audit verify"),
        ("api-keys", "streamhouse api keys demo"),
        ("export-run", "streamhouse api exports run"),
        ("api-sweep", "streamhouse api sweep"),
        ("openapi", "streamhouse api openapi --out docs/openapi.json"),
    ],
)
def test_the_api_targets_run_the_api_commands_of_the_cli(target: str, command: str) -> None:
    assert _recipe(target).strip() == f"$(UV) run {command}"
    assert re.search(
        rf"^\.PHONY:.* {re.escape(target)}( |$)", (ROOT / "Makefile").read_text(), re.M
    )


def test_the_dashboard_target_serves_it_from_the_host() -> None:
    assert _recipe("dashboard").strip() == "$(UV) run streamhouse dashboard serve"
    assert re.search(r"^\.PHONY:.* dashboard( |$)", (ROOT / "Makefile").read_text(), re.M)


def test_ci_does_not_build_images() -> None:
    # In a private repository every minute is paid: pull requests only lint the Dockerfile.
    text = (ROOT / ".github" / "workflows" / "ci.yml").read_text()

    assert "docker build" not in text


ACTIONS_CACHE = "actions/cache@55cc8345863c7cc4c66a329aec7e433d2d1c52a9"
SPARK_JOBS = [("ci.yml", "quality", 45), ("integration.yml", "integration", 40)]


def _spark_job(workflow: str, job: str) -> dict[str, Any]:
    return _load(workflow)["jobs"][job]  # type: ignore[no-any-return]


@pytest.mark.parametrize(("workflow", "job", "minutes"), SPARK_JOBS)
def test_jobs_that_run_spark_have_room_for_the_first_jar_download(
    workflow: str, job: str, minutes: int
) -> None:
    assert _spark_job(workflow, job)["timeout-minutes"] == minutes


@pytest.mark.parametrize(("workflow", "job", "minutes"), SPARK_JOBS)
def test_jobs_that_run_spark_cache_ivy_before_the_tests(
    workflow: str, job: str, minutes: int
) -> None:
    steps = _spark_job(workflow, job)["steps"]
    cache = next(
        i for i, step in enumerate(steps) if step.get("uses", "").startswith(ACTIONS_CACHE)
    )
    tests = next(i for i, step in enumerate(steps) if "pytest" in step.get("run", ""))

    assert cache < tests
    assert steps[cache]["with"] == {
        "path": "~/.ivy2",
        "key": "ivy-${{ hashFiles('src/streamhouse/streaming/versions.py') }}",
        "restore-keys": "ivy-",
    }


@pytest.mark.parametrize(("workflow", "job", "minutes"), SPARK_JOBS)
def test_jobs_that_run_spark_select_java_21_before_the_tests(
    workflow: str, job: str, minutes: int
) -> None:
    steps = _spark_job(workflow, job)["steps"]
    java = next(i for i, step in enumerate(steps) if "JAVA_HOME_21_X64" in step.get("run", ""))
    tests = next(i for i, step in enumerate(steps) if "pytest" in step.get("run", ""))

    assert java < tests
    assert 'echo "JAVA_HOME=$JAVA_HOME_21_X64" >> "$GITHUB_ENV"' in steps[java]["run"]
    assert 'echo "$JAVA_HOME_21_X64/bin" >> "$GITHUB_PATH"' in steps[java]["run"]


def test_ci_gates_the_micro_benchmarks_after_the_unit_tests_without_coverage() -> None:
    steps = _spark_job("ci.yml", "quality")["steps"]
    names = [step.get("id") for step in steps]
    bench = steps[names.index("bench")]

    assert names.index("tests") < names.index("bench")
    assert "--cov" not in bench["run"]
    assert "pytest tests/perf --benchmark-only --benchmark-json=benchmark.json" in bench["run"]
    assert (
        "scripts/bench_compare.py benchmark.json tests/perf/baseline.json --max-ratio 3.0"
        in bench["run"]
    )
    upload = steps[names.index("bench") + 1]
    assert upload["uses"].startswith("actions/upload-artifact@")
    assert upload["with"] == {"name": "benchmark", "path": "benchmark.json", "retention-days": 14}
    assert "!cancelled()" in upload["if"]


def test_the_makefile_saves_the_benchmark_reference_where_ci_reads_it() -> None:
    makefile = (ROOT / "Makefile").read_text()

    assert "--benchmark-json=tests/perf/baseline.json" in makefile


def test_ci_installs_the_airflow_group_for_the_dag_tests() -> None:
    steps = _spark_job("ci.yml", "quality")["steps"]
    install = next(step for step in steps if step.get("name") == "Instalar dependencias (uv.lock)")

    assert install["run"] == "uv sync --locked --all-extras --group airflow"


def test_ci_runs_the_dag_tests_after_the_unit_tests_and_before_the_benchmarks() -> None:
    steps = _spark_job("ci.yml", "quality")["steps"]
    names = [step.get("id") for step in steps]
    dags = steps[names.index("dags")]

    assert dags["name"] == "Tests de los DAG (Airflow)"
    assert dags["run"] == "make test-dags"
    assert names.index("tests") < names.index("dags") < names.index("bench")


def test_ci_builds_the_gold_project_on_the_fixtures_after_the_dag_tests() -> None:
    # dbt build --target ci: the models and every dbt test (generic, singular, unit) over
    # tests/fixtures/lakehouse, without S3. A few seconds; the job's timeout stays.
    job = _spark_job("ci.yml", "quality")
    steps = job["steps"]
    names = [step.get("id") for step in steps]
    dbt = steps[names.index("dbt")]

    assert dbt["name"] == "dbt build --target ci"
    assert dbt["run"] == "make dbt-test"
    assert names.index("dags") < names.index("dbt") < names.index("bench")
    assert job["timeout-minutes"] == 45


def test_the_makefile_runs_the_dag_tests_by_path_with_the_airflow_group() -> None:
    # testpaths is tests/unit: without the explicit path pytest would not collect tests/dags. With
    # --group airflow, uv installs Airflow (or fails loudly) instead of letting the conftest skip
    # every DAG test.
    makefile = (ROOT / "Makefile").read_text()

    assert _recipe("test-dags").strip() == "$(UV) run --group airflow pytest tests/dags"
    assert re.search(r"^\.PHONY:.* test-dags( |$)", makefile, re.M)


def test_make_install_installs_what_the_ci_installs() -> None:
    steps = _spark_job("ci.yml", "quality")["steps"]
    install = next(step for step in steps if step.get("name") == "Instalar dependencias (uv.lock)")

    assert _recipe("install").strip() == install["run"].replace("uv ", "$(UV) ", 1)


def test_make_ci_runs_the_dag_tests_and_the_gold_build_like_the_workflow() -> None:
    ci = re.search(r"^ci: ([^#]*)##", (ROOT / "Makefile").read_text(), re.M)

    assert ci is not None
    assert ci.group(1).split() == [
        "lint",
        "typecheck",
        "test",
        "test-dags",
        "dbt-test",
        "audit",
        "repo-checks",
    ]


def test_airflow_logs_follows_the_airflow_components_whatever_compose_profiles_says() -> None:
    recipe = _recipe("airflow-logs")

    assert recipe.split("logs -f")[0] == _recipe("logs").split("logs -f")[0]
    assert recipe.rstrip().split("--tail=100 ")[1].split() == [
        "airflow-init",
        "airflow-apiserver",
        "airflow-scheduler",
        "airflow-dag-processor",
    ]
    assert re.search(r"^\.PHONY:.* airflow-logs( |$)", (ROOT / "Makefile").read_text(), re.M)


CADDY_IMAGE = re.compile(r"caddy:2\.11\.9-alpine@sha256:[0-9a-f]{64}")


def test_prod_config_and_caddy_validate_run_in_repo_checks_and_ci() -> None:
    makefile = (ROOT / "Makefile").read_text()
    repo_checks_header = re.search(r"^repo-checks: ([^#]*)##", makefile, re.M)
    assert repo_checks_header is not None
    prereqs = repo_checks_header.group(1).split()

    assert "prod-config" in prereqs
    assert "caddy-validate" in prereqs
    assert re.search(r"^\.PHONY:.* prod-config( |$)", makefile, re.M)
    assert re.search(r"^\.PHONY:.* caddy-validate( |$)", makefile, re.M)

    prod_recipe = _recipe("prod-config")
    assert "-f compose.yaml -f compose.prod.yaml" in prod_recipe
    for profile in ("core", "streaming", "orchestration", "serving"):
        assert f"--profile {profile}" in prod_recipe

    caddy_recipe = _recipe("caddy-validate")
    in_makefile = CADDY_IMAGE.search(makefile)
    assert in_makefile is not None
    assert "caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile" in caddy_recipe
    assert "acme" in caddy_recipe
    assert "internal" in caddy_recipe

    steps = _load("ci.yml")["jobs"]["repo-checks"]["steps"]
    prod_step = next(step for step in steps if step.get("name") == "Ficheros compose (producción)")
    assert "-f compose.yaml -f compose.prod.yaml" in prod_step["run"]
    assert prod_step["env"]["STREAMHOUSE_DOMAIN"] == "streamhouse.example.test"
    for digest_key in (
        "STREAMHOUSE_APP_DIGEST",
        "STREAMHOUSE_SPARK_DIGEST",
        "STREAMHOUSE_AIRFLOW_DIGEST",
    ):
        assert prod_step["env"][digest_key].startswith("sha256:")
        assert len(prod_step["env"][digest_key]) == 71

    caddy_step = next(step for step in steps if step.get("name") == "Caddyfile (caddy validate)")
    in_ci = CADDY_IMAGE.search(caddy_step["run"])
    assert in_ci is not None
    assert in_ci.group() == in_makefile.group()
    assert "caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile" in caddy_step["run"]
    assert "acme" in caddy_step["run"]
    assert "internal" in caddy_step["run"]


TERRAFORM_IMAGE = re.compile(r"hashicorp/terraform:1\.17\.1@sha256:[0-9a-f]{64}")


def test_terraform_and_cloud_init_targets_and_ci_step() -> None:
    makefile = (ROOT / "Makefile").read_text()
    repo_checks_header = re.search(r"^repo-checks: ([^#]*)##", makefile, re.M)
    assert repo_checks_header is not None
    prereqs = repo_checks_header.group(1).split()

    for target in ("tf-fmt", "tf-validate", "cloud-init-check"):
        assert target in prereqs
    for target in (
        "tf-init",
        "tf-fmt",
        "tf-validate",
        "tf-plan",
        "tf-apply",
        "tf-output",
        "tf-lock",
        "cloud-init-check",
    ):
        assert re.search(rf"^\.PHONY:.* {re.escape(target)}( |$)", makefile, re.M)

    in_makefile = TERRAFORM_IMAGE.search(makefile)
    assert in_makefile is not None

    steps = _load("ci.yml")["jobs"]["repo-checks"]["steps"]
    tf_step = next(step for step in steps if step.get("name") == "Terraform y cloud-init")
    in_ci = TERRAFORM_IMAGE.search(tf_step["run"])
    assert in_ci is not None
    assert in_ci.group() == in_makefile.group()

    assert "fmt -check -recursive" in tf_step["run"]
    assert "init -backend=false -lockfile=readonly" in tf_step["run"]
    assert "validate" in tf_step["run"]
    assert "make cloud-init-check" in tf_step["run"]
    for watched_path in ("infra/", "deploy/systemd/", "deploy/ssh/"):
        assert watched_path in tf_step["run"]


def test_terraform_runs_whole_outside_a_pull_request() -> None:
    steps = _load("ci.yml")["jobs"]["repo-checks"]["steps"]
    tf_step = next(step for step in steps if step.get("name") == "Terraform y cloud-init")

    assert tf_step["env"] == {
        "EVENT": "${{ github.event_name }}",
        "BASE_REF": "${{ github.base_ref }}",
    }
    assert "${{" not in tf_step["run"]
    assert '"$EVENT" = "pull_request"' in tf_step["run"]


def test_makefile_defines_production_deploy_and_env_targets() -> None:
    makefile = (ROOT / "Makefile").read_text()

    for target in (
        "env-prod",
        "deploy-bootstrap",
        "deploy-env",
        "deploy-sync",
        "deploy-run",
        "deploy-status",
        "server-check",
    ):
        assert re.search(rf"^\.PHONY:.* {re.escape(target)}( |$)", makefile, re.M)
        assert _recipe(target).strip()
    assert "$(IMAGES)" in _recipe("deploy-sync")


def test_the_release_targets_call_the_release_script() -> None:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")

    assert _recipe("release-check").strip() == "python3 scripts/release.py check --tag $(TAG)"
    assert _recipe("release-notes").strip() == "python3 scripts/release.py notes --tag $(TAG)"
    assert _recipe("release-prepare").strip() == (
        "$(UV) run python scripts/release.py prepare --version $(VERSION) "
        "$(if $(DATE),--date $(DATE))"
    )
    for target in ("release-check", "release-notes", "release-prepare"):
        assert re.search(rf"^\.PHONY:.* {re.escape(target)}( |$)", makefile, re.M)


def test_image_smoke_runs_what_integration_runs() -> None:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    assert re.search(r"^\.PHONY:.* image-smoke( |$)", makefile, re.M)

    steps = _load("integration.yml")["jobs"]["integration"]["steps"]
    app_step = next(
        s for s in steps if s.get("name") == "Imagen de la aplicación (construir y arrancar)"
    )
    spark_step = next(s for s in steps if s.get("name") == "Imagen de Spark (construir y arrancar)")

    expected_app_runs = [
        line.strip()
        for line in app_step["run"].splitlines()
        if line.strip().startswith("docker run ")
    ]
    expected_spark_runs = [
        line.strip()
        for line in spark_step["run"].splitlines()
        if line.strip().startswith("docker run ")
    ]

    clean_env = {k: v for k, v in os.environ.items() if not k.startswith("MAKE")}
    smoke_app = subprocess.run(
        ["make", "--no-print-directory", "-n", "image-smoke", "IMAGE=app", "TAG=ci"],
        cwd=ROOT,
        env=clean_env,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    smoke_spark = subprocess.run(
        ["make", "--no-print-directory", "-n", "image-smoke", "IMAGE=spark", "TAG=ci"],
        cwd=ROOT,
        env=clean_env,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()
    smoke_airflow = subprocess.run(
        ["make", "--no-print-directory", "-n", "image-smoke", "IMAGE=airflow", "TAG=ci"],
        cwd=ROOT,
        env=clean_env,
        capture_output=True,
        text=True,
        check=True,
    ).stdout.splitlines()

    assert [line.strip() for line in smoke_app if line.strip()] == expected_app_runs
    assert [line.strip() for line in smoke_spark if line.strip()] == expected_spark_runs
    assert any("streamhouse-airflow:ci" in line and "version" in line for line in smoke_airflow)
    assert any("import streamhouse.orchestration.schedules" in line for line in smoke_airflow)


def test_deploy_check_reads_the_key_from_the_environment_by_name() -> None:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    for target in ("deploy-check", "deploy-check-e2e"):
        assert re.search(rf"^\.PHONY:.* {re.escape(target)}( |$)", makefile, re.M)

    recipe = _recipe("deploy-check")
    assert "scripts/deploy_check.py" in recipe
    assert "--export-key-env" in recipe
    assert "--export-key " not in recipe

    e2e_recipe = _recipe("deploy-check-e2e")
    assert "scripts/deploy_check.py" in e2e_recipe
    assert "--connect 127.0.0.1:$(E2E_PORT)" in e2e_recipe
    assert "--ca $(E2E_SCRATCH)/caddy-root.crt" in e2e_recipe


def test_databricks_workflow_follows_security_and_cost_rules() -> None:
    wf = _load("databricks.yml")
    assert set(wf["on"]) == {"workflow_dispatch"}
    inputs = wf["on"]["workflow_dispatch"]["inputs"]
    assert set(inputs) == {"sample_id", "run"}
    assert inputs["sample_id"]["required"] is True
    assert inputs["sample_id"]["type"] == "string"
    assert inputs["run"]["type"] == "boolean"
    assert inputs["run"]["default"] is True

    assert wf["permissions"] == {}
    assert list(wf["jobs"]) == ["bundle"]
    job = wf["jobs"]["bundle"]
    assert job["environment"] == "databricks"
    assert job["permissions"] == {"contents": "read"}
    assert job["timeout-minutes"] <= 15
    assert job["concurrency"] == {"group": "databricks", "cancel-in-progress": False}

    ci_actions = {
        step["uses"].split("@", 1)[0]: step["uses"]
        for ci_job in _load("ci.yml")["jobs"].values()
        for step in ci_job.get("steps", [])
        if "uses" in step
    }
    steps = job["steps"]
    for step in steps:
        uses = step.get("uses", "")
        if uses:
            assert not uses.startswith("databricks/"), uses
            repo = uses.split("@", 1)[0]
            assert uses == ci_actions[repo], f"{uses} differs from ci.yml ({ci_actions[repo]})"
        assert "${{" not in step.get("run", "")

    run_texts = "\n".join(step.get("run", "") for step in steps)
    assert "./scripts/install-databricks-cli.sh" in run_texts
    assert "databricks bundle validate -t free" in run_texts
    assert "databricks bundle deploy -t free" in run_texts
    assert "databricks bundle run -t free streamhouse_parity --no-wait" in run_texts
    assert "^[a-z0-9-]{1,64}$" in run_texts


def test_docs_check_runs_in_repo_checks_and_ci() -> None:
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    repo_checks_header = re.search(r"^repo-checks: ([^#]*)##", makefile, re.M)
    assert repo_checks_header is not None
    assert "docs-check" in repo_checks_header.group(1).split()
    assert re.search(r"^\.PHONY:.* docs-check( |$)", makefile, re.M)
    assert _recipe("docs-check").strip() == "python3 scripts/check_docs.py"

    steps = _load("ci.yml")["jobs"]["repo-checks"]["steps"]
    doc_step = next(step for step in steps if step.get("name") == "Documentación (check_docs)")
    assert doc_step["run"] == "python3 scripts/check_docs.py"
    assert "--external" not in doc_step["run"]
