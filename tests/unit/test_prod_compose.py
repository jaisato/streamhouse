"""Checks of ``compose.prod.yaml`` and ``compose.e2e.yaml`` rendered by ``docker compose config``.

Production overrides ``compose.yaml`` so that only Caddy publishes ports (80 and 443) or reaches an
external network, every own image comes from GHCR by release tag without a ``build`` section, every
long-running service has an explicit memory limit equal to ``memswap_limit``, logs rotate locally,
capabilities are dropped, each service receives its scoped S3 identity, and ``api`` plus
``airflow-scheduler`` connect to Postgres as ``streamhouse_app`` while ``api-migrate`` keeps the
schema owner.
"""

from __future__ import annotations

import functools
import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]

PROD_PROFILES = ("core", "streaming", "orchestration", "serving")

_PROD_SECRET_NAMES = (
    "POSTGRES_PASSWORD",
    "STREAMHOUSE_DB_PASSWORD",
    "STREAMHOUSE_DB_APP_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "STREAMHOUSE_S3_ACCESS_KEY",
    "STREAMHOUSE_S3_SECRET_KEY",
    "STREAMHOUSE_S3_LAKEHOUSE_ACCESS_KEY",
    "STREAMHOUSE_S3_LAKEHOUSE_SECRET_KEY",
    "STREAMHOUSE_S3_API_ACCESS_KEY",
    "STREAMHOUSE_S3_API_SECRET_KEY",
    "STREAMHOUSE_S3_SIGNER_ACCESS_KEY",
    "STREAMHOUSE_S3_SIGNER_SECRET_KEY",
    "STREAMHOUSE_S3_DASHBOARD_ACCESS_KEY",
    "STREAMHOUSE_S3_DASHBOARD_SECRET_KEY",
    "STREAMHOUSE_S3_TASKS_ACCESS_KEY",
    "STREAMHOUSE_S3_TASKS_SECRET_KEY",
    "STREAMHOUSE_PRODUCER_PEPPER",
    "STREAMHOUSE_STREAMING_CONTROL_TOKEN",
    "STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN",
    "STREAMHOUSE_API_KEY_PEPPER",
    "STREAMHOUSE_API_METRICS_TOKEN",
    "AIRFLOW_FERNET_KEY",
    "AIRFLOW_JWT_SECRET",
    "AIRFLOW_API_SECRET_KEY",
    "AIRFLOW_ADMIN_PASSWORD",
    "AIRFLOW_DEMO_PASSWORD",
)

PROD_DUMMY_ENV: dict[str, str] = {
    "STREAMHOUSE_DOMAIN": "streamhouse.example.test",
    "ACME_EMAIL": "ops@streamhouse.example.test",
    "STREAMHOUSE_TLS_MODE": "acme",
    "STREAMHOUSE_IMAGE": "ghcr.io/jaisato/streamhouse-app",
    "STREAMHOUSE_SPARK_IMAGE": "ghcr.io/jaisato/streamhouse-spark",
    "STREAMHOUSE_AIRFLOW_IMAGE": "ghcr.io/jaisato/streamhouse-airflow",
    "IMAGE_TAG": "v0.0.0",
    "STREAMHOUSE_APP_DIGEST": "sha256:" + ("1" * 64),
    "STREAMHOUSE_SPARK_DIGEST": "sha256:" + ("2" * 64),
    "STREAMHOUSE_AIRFLOW_DIGEST": "sha256:" + ("3" * 64),
    **{
        name: f"dummy-val-{idx:02d}-" + ("a" * 16)
        for idx, name in enumerate(_PROD_SECRET_NAMES, start=1)
    },
}

OWN_APP_SERVICES = ("topics-init", "producer", "api-migrate", "api", "dashboard")
OWN_SPARK_SERVICES = ("spark-master", "spark-worker", "streaming")
OWN_AIRFLOW_SERVICES = (
    "airflow-init",
    "airflow-apiserver",
    "airflow-scheduler",
    "airflow-dag-processor",
)
OWN_IMAGE_SERVICES = (*OWN_APP_SERVICES, *OWN_SPARK_SERVICES, *OWN_AIRFLOW_SERVICES)

LONG_RUNNING_SERVICES = (
    "kafka",
    "objectstore",
    "postgres",
    "producer",
    "spark-master",
    "spark-worker",
    "streaming",
    "api",
    "dashboard",
    "docker-socket-proxy",
    "airflow-apiserver",
    "airflow-scheduler",
    "airflow-dag-processor",
    "caddy",
)

PROD_REQUIRED_VARIABLES = tuple(key for key in PROD_DUMMY_ENV if key != "STREAMHOUSE_TLS_MODE")

PINNED_THIRD_PARTY = re.compile(r"^\S+:(?!latest@)\S+@sha256:[0-9a-f]{64}$")


def _compose_env(
    overrides: dict[str, str] | None = None,
    unset: tuple[str, ...] = (),
) -> dict[str, str]:
    base = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("STREAMHOUSE_", "AIRFLOW_", "POSTGRES_", "KAFKA_"))
        and key not in {"ACME_EMAIL", "IMAGE_TAG", "COMPOSE_FILE", "COMPOSE_PROFILES"}
    }
    merged = {**base, **PROD_DUMMY_ENV}
    if overrides:
        merged.update(overrides)
    for key in unset:
        merged.pop(key, None)
    return merged


def _run_compose_config(
    files: tuple[str, ...] = ("compose.yaml", "compose.prod.yaml"),
    overrides: dict[str, str] | None = None,
    unset: tuple[str, ...] = (),
) -> subprocess.CompletedProcess[str]:
    cmd = ["docker", "compose"]
    for file_name in files:
        cmd.extend(["-f", str(ROOT / file_name)])
    for profile in PROD_PROFILES:
        cmd.extend(["--profile", profile])
    cmd.extend(["config", "--format", "json"])
    return subprocess.run(
        cmd,
        cwd=ROOT,
        env=_compose_env(overrides=overrides, unset=unset),
        capture_output=True,
        text=True,
        check=False,
    )


class _ComposeTagLoader(yaml.SafeLoader):
    """Safe loader that keeps the value of Compose's own tags (``!reset``, ``!override``)."""


def _untagged(loader: yaml.SafeLoader, tag_suffix: str, node: yaml.Node) -> Any:
    if isinstance(node, yaml.ScalarNode):
        return loader.construct_scalar(node)
    if isinstance(node, yaml.SequenceNode):
        return loader.construct_sequence(node, deep=True)
    assert isinstance(node, yaml.MappingNode)
    return loader.construct_mapping(node, deep=True)


_ComposeTagLoader.add_multi_constructor("!", _untagged)


@functools.lru_cache(maxsize=4)
def _cached_config(files: tuple[str, ...]) -> dict[str, Any]:
    result = _run_compose_config(files=files)
    assert result.returncode == 0, result.stderr
    loaded: dict[str, Any] = json.loads(result.stdout)
    return loaded


def prod_config() -> dict[str, Any]:
    return _cached_config(("compose.yaml", "compose.prod.yaml"))


def memory_budget_mib(config: dict[str, Any]) -> int:
    """Return the sum in MiB of ``deploy.resources.limits.memory`` over long-running services."""
    total_bytes = 0
    for name, service in config["services"].items():
        if service.get("restart") == "no":
            continue
        limit_bytes = int(service["deploy"]["resources"]["limits"]["memory"])
        assert limit_bytes % (1024 * 1024) == 0, f"{name}: límite no múltiplo de 1 MiB"
        total_bytes += limit_bytes
    return total_bytes // (1024 * 1024)


def test_only_caddy_publishes_ports_and_only_80_and_443() -> None:
    services = prod_config()["services"]
    publishing = {name: svc["ports"] for name, svc in services.items() if svc.get("ports")}

    assert list(publishing) == ["caddy"]
    ports = [
        (port.get("host_ip", ""), int(port["published"]), int(port["target"]), port["protocol"])
        for port in publishing["caddy"]
    ]
    ipv4_any = "0.0.0.0"  # noqa: S104 - every IPv4 address of the host and no IPv6 one
    assert sorted(ports) == [(ipv4_any, 80, 80, "tcp"), (ipv4_any, 443, 443, "tcp")]


def test_no_other_service_is_on_a_network_with_egress() -> None:
    config = prod_config()
    networks = config["networks"]

    assert networks["default"]["name"] == "streamhouse"
    assert networks["default"]["internal"] is True
    assert networks["default"]["ipam"]["config"] == [{"subnet": "10.231.18.0/24"}]
    assert networks["docker-api"]["internal"] is True
    assert not networks["edge"].get("internal", False)

    services = config["services"]
    on_edge = [name for name, svc in services.items() if "edge" in svc.get("networks", {})]
    assert on_edge == ["caddy"]
    assert set(services["caddy"]["networks"]) == {"default", "edge"}
    assert set(services["airflow-scheduler"]["networks"]) == {"default", "docker-api"}
    assert set(services["docker-socket-proxy"]["networks"]) == {"docker-api"}
    for name, svc in services.items():
        if name not in {"caddy", "airflow-scheduler", "docker-socket-proxy"}:
            assert set(svc["networks"]) == {"default"}, name


def test_every_own_image_is_pulled_by_the_digest_of_the_release() -> None:
    services = prod_config()["services"]
    app_digest = "sha256:" + ("1" * 64)
    spark_digest = "sha256:" + ("2" * 64)
    airflow_digest = "sha256:" + ("3" * 64)

    assert len(OWN_IMAGE_SERVICES) == 12
    for name in OWN_APP_SERVICES:
        assert services[name]["image"] == f"ghcr.io/jaisato/streamhouse-app:v0.0.0@{app_digest}"
    for name in OWN_SPARK_SERVICES:
        assert services[name]["image"] == f"ghcr.io/jaisato/streamhouse-spark:v0.0.0@{spark_digest}"
    for name in OWN_AIRFLOW_SERVICES:
        assert (
            services[name]["image"]
            == f"ghcr.io/jaisato/streamhouse-airflow:v0.0.0@{airflow_digest}"
        )

    for name in OWN_IMAGE_SERVICES:
        assert "build" not in services[name], f"{name} conserva build en producción"
        assert services[name]["pull_policy"] == "missing", name

    for name, svc in services.items():
        assert "build" not in svc, name
        if name not in OWN_IMAGE_SERVICES:
            assert PINNED_THIRD_PARTY.fullmatch(svc["image"]), f"{name}: {svc['image']}"

    for digest_var in (
        "STREAMHOUSE_APP_DIGEST",
        "STREAMHOUSE_SPARK_DIGEST",
        "STREAMHOUSE_AIRFLOW_DIGEST",
    ):
        missing = _run_compose_config(unset=(digest_var,))
        assert missing.returncode != 0, f"config debería fallar sin {digest_var}"

    # Compose 2.38 strips `!reset` tags placed inside `<<:` merge anchors, so every own-image
    # service must carry `build: !reset null` directly on its service block.
    raw = (ROOT / "compose.prod.yaml").read_text(encoding="utf-8")
    before_services, _, services_section = raw.partition("\nservices:\n")
    assert "!reset" not in before_services
    assert len(re.findall(r"^\s+build:\s+!reset\s+null\s*$", services_section, re.M)) == 12


def test_the_task_image_is_the_app_image_by_digest() -> None:
    scheduler = prod_config()["services"]["airflow-scheduler"]["environment"]
    app_digest = "sha256:" + ("1" * 64)

    assert scheduler["STREAMHOUSE_APP_IMAGE"] == f"ghcr.io/jaisato/streamhouse-app@{app_digest}"
    assert scheduler["STREAMHOUSE_ALERTS_WEBHOOK_RELAY"] == "http://caddy:8099"


def test_caddy_mounts_the_webhook_relay_entrypoint_without_exposing_relay_port() -> None:
    caddy = prod_config()["services"]["caddy"]

    assert caddy["entrypoint"] == ["/bin/sh", "/opt/streamhouse/caddy-entrypoint.sh"]
    targets = {vol["target"]: vol for vol in caddy["volumes"]}
    assert targets["/opt/streamhouse/caddy-entrypoint.sh"]["read_only"] is True
    assert "STREAMHOUSE_ALERTS_WEBHOOK_URL" in caddy["environment"]


def test_release_bound_mount_digests_flow_into_service_configs() -> None:
    services = prod_config()["services"]
    assert services["caddy"]["environment"]["STREAMHOUSE_CADDY_CONFIG_SHA256"] == ""
    assert services["objectstore"]["environment"]["STREAMHOUSE_SEAWEEDFS_CONFIG_SHA256"] == ""
    assert services["objectstore-init"]["environment"]["STREAMHOUSE_SEAWEEDFS_INIT_SHA256"] == ""

    caddy_sha = "a" * 64
    seaweed_sha = "b" * 64
    init_sha = "c" * 64
    rendered = _run_compose_config(
        overrides={
            "STREAMHOUSE_CADDY_CONFIG_SHA256": caddy_sha,
            "STREAMHOUSE_SEAWEEDFS_CONFIG_SHA256": seaweed_sha,
            "STREAMHOUSE_SEAWEEDFS_INIT_SHA256": init_sha,
        }
    )
    assert rendered.returncode == 0, rendered.stderr
    overridden = json.loads(rendered.stdout)["services"]
    assert overridden["caddy"]["environment"]["STREAMHOUSE_CADDY_CONFIG_SHA256"] == caddy_sha
    assert (
        overridden["objectstore"]["environment"]["STREAMHOUSE_SEAWEEDFS_CONFIG_SHA256"]
        == seaweed_sha
    )
    assert (
        overridden["objectstore-init"]["environment"]["STREAMHOUSE_SEAWEEDFS_INIT_SHA256"]
        == init_sha
    )


def test_every_long_running_service_has_a_limit_and_no_swap() -> None:
    services = prod_config()["services"]
    long_running = sorted(name for name, svc in services.items() if svc.get("restart") != "no")

    assert long_running == sorted(LONG_RUNNING_SERVICES)
    assert len(long_running) == 14
    for name in long_running:
        svc = services[name]
        limit = int(svc["deploy"]["resources"]["limits"]["memory"])
        swap = int(svc["memswap_limit"])
        assert limit > 0, name
        assert swap == limit, f"{name}: memswap_limit ({swap}) != memory ({limit})"


def test_the_budget_is_computed_from_every_long_running_limit() -> None:
    assert memory_budget_mib(prod_config()) == 22_976


def test_every_service_logs_locally_with_rotation() -> None:
    for name, svc in prod_config()["services"].items():
        assert svc.get("logging") == {
            "driver": "local",
            "options": {"max-file": "5", "max-size": "20m"},
        }, name


def test_the_hardened_services_drop_every_capability() -> None:
    services = prod_config()["services"]

    for name, svc in services.items():
        assert svc.get("cap_drop") == ["ALL"], f"{name} no descarta ALL"
        assert svc.get("security_opt") == ["no-new-privileges:true"], name

    assert services["caddy"]["cap_add"] == ["NET_BIND_SERVICE"]
    assert services["caddy"]["read_only"] is True
    assert "/tmp" in services["caddy"]["tmpfs"]  # noqa: S108 - container tmpfs

    assert set(services["objectstore"]["cap_add"]) == {"CHOWN", "FOWNER", "SETUID", "SETGID"}
    assert services["objectstore"]["read_only"] is True
    assert {"/run/seaweedfs", "/tmp"} <= set(services["objectstore"]["tmpfs"])  # noqa: S108

    assert set(services["postgres"]["cap_add"]) == {
        "CHOWN",
        "DAC_OVERRIDE",
        "FOWNER",
        "SETUID",
        "SETGID",
    }
    assert services["postgres"]["read_only"] is True
    assert {"/tmp", "/var/run/postgresql"} <= set(services["postgres"]["tmpfs"])  # noqa: S108

    for name in (
        "topics-init",
        "objectstore-init",
        "producer",
        "spark-master",
        "spark-worker",
        "streaming",
        "api-migrate",
        "api",
        "dashboard",
        "docker-socket-proxy",
        *OWN_AIRFLOW_SERVICES,
        "kafka",
    ):
        assert not services[name].get("cap_add"), f"{name} añade capacidades inesperadas"


def test_the_driver_stays_single() -> None:
    streaming = prod_config()["services"]["streaming"]

    assert "scale" not in streaming
    assert "container_name" not in streaming
    assert "replicas" not in streaming.get("deploy", {})
    assert streaming["stop_grace_period"] in {"60s", "1m0s"}
    assert set(streaming["networks"]) == {"default"}


def test_secrets_stay_required() -> None:
    prod_text = (ROOT / "compose.prod.yaml").read_text(encoding="utf-8")
    combined_text = (ROOT / "compose.yaml").read_text(encoding="utf-8") + "\n" + prod_text

    # Nested ${A:-${B:?}} breaks Docker Compose 2.38 on CI runners.
    assert not re.search(r"\$\{[^}]*\$\{", prod_text), (
        "compose.prod.yaml no puede anidar interpolaciones"
    )

    for variable in PROD_REQUIRED_VARIABLES:
        refs = re.findall(r"\$\{" + re.escape(variable) + r"([^}]*)\}", prod_text)
        if not refs:
            refs = re.findall(r"\$\{" + re.escape(variable) + r"([^}]*)\}", combined_text)
        assert refs, f"{variable} no aparece en compose"
        assert all(ref.startswith(":?") for ref in refs), (
            f"{variable} debe exigirse con :? en producción: {refs}"
        )

    for probe in (
        "STREAMHOUSE_DB_APP_PASSWORD",
        "STREAMHOUSE_S3_SIGNER_SECRET_KEY",
        "STREAMHOUSE_API_METRICS_TOKEN",
        "STREAMHOUSE_STREAMING_CONTROL_READ_TOKEN",
        "IMAGE_TAG",
    ):
        failed = _run_compose_config(unset=(probe,))
        assert failed.returncode != 0, f"config debería fallar sin {probe}"


def test_the_export_links_point_at_the_public_files_name() -> None:
    services = prod_config()["services"]

    assert (
        services["api"]["environment"]["STREAMHOUSE_API_PUBLIC_S3_ENDPOINT"]
        == "https://files.streamhouse.example.test"
    )
    assert (
        services["dashboard"]["environment"]["STREAMHOUSE_DASHBOARD_PUBLIC_API_URL"]
        == "https://api.streamhouse.example.test"
    )
    assert (
        services["dashboard"]["environment"]["STREAMHOUSE_DASHBOARD_DATA_DOCS_URL"] == "/quality/"
    )

    missing_domain = _run_compose_config(unset=("STREAMHOUSE_DOMAIN",))
    assert missing_domain.returncode != 0


def test_the_api_keeps_its_sysctls_dns_options_and_allocators() -> None:
    api = prod_config()["services"]["api"]
    env = api["environment"]

    assert api["sysctls"] == {
        "net.ipv4.tcp_tw_reuse": "1",
        "net.ipv4.ip_local_port_range": "1024 65535",
    }
    assert api["dns_opt"] == ["timeout:1", "attempts:1"]
    assert env["ARROW_DEFAULT_MEMORY_POOL"] == "jemalloc"
    assert env["DUCKDB_JE_MALLOC_CONF"] == "narenas:4"
    assert env["STREAMHOUSE_API_FORWARDED_ALLOW_IPS"] == "10.231.18.0/24"
    assert env["STREAMHOUSE_ENV"] == "production"


def test_each_service_gets_its_own_store_identity() -> None:
    services = prod_config()["services"]

    admin_pair = (
        PROD_DUMMY_ENV["STREAMHOUSE_S3_ACCESS_KEY"],
        PROD_DUMMY_ENV["STREAMHOUSE_S3_SECRET_KEY"],
    )
    lakehouse_pair = (
        PROD_DUMMY_ENV["STREAMHOUSE_S3_LAKEHOUSE_ACCESS_KEY"],
        PROD_DUMMY_ENV["STREAMHOUSE_S3_LAKEHOUSE_SECRET_KEY"],
    )
    api_pair = (
        PROD_DUMMY_ENV["STREAMHOUSE_S3_API_ACCESS_KEY"],
        PROD_DUMMY_ENV["STREAMHOUSE_S3_API_SECRET_KEY"],
    )
    signer_pair = (
        PROD_DUMMY_ENV["STREAMHOUSE_S3_SIGNER_ACCESS_KEY"],
        PROD_DUMMY_ENV["STREAMHOUSE_S3_SIGNER_SECRET_KEY"],
    )
    dashboard_pair = (
        PROD_DUMMY_ENV["STREAMHOUSE_S3_DASHBOARD_ACCESS_KEY"],
        PROD_DUMMY_ENV["STREAMHOUSE_S3_DASHBOARD_SECRET_KEY"],
    )
    tasks_pair = (
        PROD_DUMMY_ENV["STREAMHOUSE_S3_TASKS_ACCESS_KEY"],
        PROD_DUMMY_ENV["STREAMHOUSE_S3_TASKS_SECRET_KEY"],
    )

    obj_env = services["objectstore"]["environment"]
    assert obj_env["SEAWEEDFS_CONFIG_DIR"] == "/run/seaweedfs"
    for key in (
        "STREAMHOUSE_S3_ACCESS_KEY",
        "STREAMHOUSE_S3_SECRET_KEY",
        "STREAMHOUSE_S3_LAKEHOUSE_ACCESS_KEY",
        "STREAMHOUSE_S3_LAKEHOUSE_SECRET_KEY",
        "STREAMHOUSE_S3_API_ACCESS_KEY",
        "STREAMHOUSE_S3_API_SECRET_KEY",
        "STREAMHOUSE_S3_SIGNER_ACCESS_KEY",
        "STREAMHOUSE_S3_SIGNER_SECRET_KEY",
        "STREAMHOUSE_S3_DASHBOARD_ACCESS_KEY",
        "STREAMHOUSE_S3_DASHBOARD_SECRET_KEY",
        "STREAMHOUSE_S3_TASKS_ACCESS_KEY",
        "STREAMHOUSE_S3_TASKS_SECRET_KEY",
    ):
        assert obj_env[key] == PROD_DUMMY_ENV[key]

    init_env = services["objectstore-init"]["environment"]
    assert (
        init_env["STREAMHOUSE_S3_ACCESS_KEY"],
        init_env["STREAMHOUSE_S3_SECRET_KEY"],
    ) == admin_pair

    for svc_name in ("producer", "streaming"):
        env = services[svc_name]["environment"]
        assert (
            env["STREAMHOUSE_S3_ACCESS_KEY"],
            env["STREAMHOUSE_S3_SECRET_KEY"],
        ) == lakehouse_pair
        assert set(admin_pair).isdisjoint(env.values())

    api_env = services["api"]["environment"]
    assert (api_env["STREAMHOUSE_S3_ACCESS_KEY"], api_env["STREAMHOUSE_S3_SECRET_KEY"]) == api_pair
    assert (
        api_env["STREAMHOUSE_API_SIGNING_ACCESS_KEY"],
        api_env["STREAMHOUSE_API_SIGNING_SECRET_KEY"],
    ) == signer_pair
    assert set((*admin_pair, *lakehouse_pair, *dashboard_pair, *tasks_pair)).isdisjoint(
        api_env.values()
    )

    dash_env = services["dashboard"]["environment"]
    assert (
        dash_env["STREAMHOUSE_S3_ACCESS_KEY"],
        dash_env["STREAMHOUSE_S3_SECRET_KEY"],
    ) == dashboard_pair
    assert set((*admin_pair, *lakehouse_pair, *api_pair, *signer_pair, *tasks_pair)).isdisjoint(
        dash_env.values()
    )

    sched_env = services["airflow-scheduler"]["environment"]
    assert (
        sched_env["STREAMHOUSE_S3_ACCESS_KEY"],
        sched_env["STREAMHOUSE_S3_SECRET_KEY"],
    ) == tasks_pair
    assert set(admin_pair).isdisjoint(sched_env.values())


def test_the_api_and_the_scheduler_use_the_service_role_and_migrations_the_owner() -> None:
    services = prod_config()["services"]
    owner_pw = PROD_DUMMY_ENV["STREAMHOUSE_DB_PASSWORD"]
    app_pw = PROD_DUMMY_ENV["STREAMHOUSE_DB_APP_PASSWORD"]

    for name in ("api", "airflow-scheduler"):
        env = services[name]["environment"]
        assert env["STREAMHOUSE_DB_USER"] == "streamhouse_app"
        assert env["STREAMHOUSE_DB_PASSWORD"] == app_pw
        assert owner_pw not in env.values()

    migrate_env = services["api-migrate"]["environment"]
    assert migrate_env.get("STREAMHOUSE_DB_USER", "streamhouse") == "streamhouse"
    assert migrate_env["STREAMHOUSE_DB_PASSWORD"] == owner_pw
    assert app_pw not in migrate_env.values()

    pg_env = services["postgres"]["environment"]
    assert pg_env["STREAMHOUSE_DB_PASSWORD"] == owner_pw
    assert pg_env["STREAMHOUSE_DB_APP_PASSWORD"] == app_pw


def test_dags_are_active_in_production() -> None:
    services = prod_config()["services"]

    for name in OWN_AIRFLOW_SERVICES:
        paused = services[name]["environment"]["AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION"]
        assert paused == "false"


def test_silver_keeps_ninety_days_in_production() -> None:
    streaming = prod_config()["services"]["streaming"]["environment"]

    assert streaming["STREAMHOUSE_STREAMING_SILVER_RETENTION_DAYS"] == "90"


def test_the_driver_reads_the_backup_state_read_only() -> None:
    # The driver reports the age of the last nightly backup from the host's state directory,
    # which only `deploy.sh` creates: Docker must not create it (as root) when it mounts it.
    streaming = prod_config()["services"]["streaming"]
    [state] = [mount for mount in streaming["volumes"] if mount["target"] == "/host-state"]

    assert streaming["environment"]["STREAMHOUSE_STREAMING_BACKUP_STATE_DIR"] == "/host-state"
    assert state["type"] == "bind"
    assert state["source"] == "/opt/streamhouse/state"
    assert state["read_only"] is True
    # `create_host_path` is checked in the source file: `docker compose config` cannot tell it
    # apart, since Compose 2.38 omits `false` and Compose 5 omits `true` (each one's default).
    # The behavior itself is checked with real Docker in the e2e.
    source = yaml.load((ROOT / "compose.prod.yaml").read_text(), Loader=_ComposeTagLoader)  # noqa: S506 - safe subclass
    [source_state] = [
        mount
        for mount in source["services"]["streaming"]["volumes"]
        if mount["target"] == "/host-state"
    ]
    assert source_state["bind"]["create_host_path"] is False
    # The driver's /tmp volume, whose disk it reports, is still there.
    tmp = "/tmp"  # noqa: S108 - the target of the driver's own volume
    assert {mount["target"] for mount in streaming["volumes"]} == {tmp, "/host-state"}

    # The local stack watches no backup: neither the variable nor the mount.
    local = _cached_config(("compose.yaml",))["services"]["streaming"]
    assert "STREAMHOUSE_STREAMING_BACKUP_STATE_DIR" not in local["environment"]
    assert [mount["target"] for mount in local["volumes"]] == [tmp]


def test_the_airflow_api_server_trusts_only_the_proxy() -> None:
    apiserver = prod_config()["services"]["airflow-apiserver"]
    env = apiserver["environment"]

    assert apiserver["command"] == ["api-server", "--proxy-headers"]
    assert env["FORWARDED_ALLOW_IPS"] == "10.231.18.0/24"
    assert env["AIRFLOW__API__BASE_URL"] == "https://airflow.streamhouse.example.test"
    assert env["AIRFLOW__API__ENABLE_SWAGGER_UI"] == "False"


def test_the_e2e_override_isolates_the_stack() -> None:
    config = _cached_config(("compose.yaml", "compose.prod.yaml", "compose.e2e.yaml"))
    services = config["services"]

    assert config["networks"]["default"]["name"] == "streamhouse-e2e"
    assert (
        services["airflow-scheduler"]["environment"]["STREAMHOUSE_DOCKER_NETWORK"]
        == "streamhouse-e2e"
    )

    publishing = {name: svc["ports"] for name, svc in services.items() if svc.get("ports")}
    assert list(publishing) == ["caddy"]
    ports = [
        (port.get("host_ip", ""), int(port["published"]), int(port["target"]), port["protocol"])
        for port in publishing["caddy"]
    ]
    assert sorted(ports) == [
        ("127.0.0.1", 18080, 80, "tcp"),
        ("127.0.0.1", 18443, 443, "tcp"),
    ]

    for name in OWN_IMAGE_SERVICES:
        assert services[name]["pull_policy"] == "missing", name


def test_every_required_variable_of_production_is_in_the_template() -> None:
    prod_text = (ROOT / "compose.prod.yaml").read_text(encoding="utf-8")
    base_text = (ROOT / "compose.yaml").read_text(encoding="utf-8")
    required_in_compose = set(re.findall(r"\$\{([A-Z0-9_]+):\?", base_text + "\n" + prod_text))

    template_text = (ROOT / "deploy" / "env.production.example").read_text(encoding="utf-8")
    template_keys = set(re.findall(r"^([A-Z0-9_]+)=", template_text, re.M))

    dynamic_release_keys = {
        "IMAGE_TAG",
        "STREAMHOUSE_APP_DIGEST",
        "STREAMHOUSE_SPARK_DIGEST",
        "STREAMHOUSE_AIRFLOW_DIGEST",
    }
    assert required_in_compose - template_keys == dynamic_release_keys
    assert dynamic_release_keys.isdisjoint(template_keys)


HOST_GIB: dict[str, int] = {"cx43": 16, "cax31": 16, "cx53": 32}
RESERVED_GIB = 3
TASK_MEMORY_MIB = 1536


def _default_server_type() -> str:
    variables_tf = (ROOT / "infra" / "terraform" / "variables.tf").read_text(encoding="utf-8")
    match = re.search(
        r'variable\s+"server_type"\s*\{[^}]*?\bdefault\s*=\s*"([^"]+)"',
        variables_tf,
        re.S,
    )
    assert match is not None, "variable server_type sin default en variables.tf"
    return match.group(1)


def test_the_memory_budget_fits_the_default_server_type() -> None:
    default_type = _default_server_type()
    assert default_type in HOST_GIB, f"server_type desconocido: {default_type}"
    cap_mib = (HOST_GIB[default_type] - RESERVED_GIB) * 1024
    assert memory_budget_mib(prod_config()) + TASK_MEMORY_MIB <= cap_mib
