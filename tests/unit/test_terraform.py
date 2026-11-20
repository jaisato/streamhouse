"""Static and template-rendering checks for ``infra/terraform/``, ``cloud-init`` and systemd."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
TF_DIR = ROOT / "infra" / "terraform"
SYSTEMD_DIR = ROOT / "deploy" / "systemd"
SSH_GATE = ROOT / "deploy" / "ssh" / "ssh-gate.sh"

SAMPLE_ADMIN_KEY = (
    "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIAdminTestKey000000000000000000000000000 admin"
)
SAMPLE_CI_KEY = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAICiTestKey000000000000000000000000000000 ci"


def _indent(spaces: int, text: str) -> str:
    prefix = " " * spaces
    lines = text.splitlines(keepends=True)
    if not lines:
        return ""
    return lines[0] + "".join(prefix + line if line.strip() else line for line in lines[1:])


def render_cloud_init(
    *,
    admin_ssh_key: str = SAMPLE_ADMIN_KEY,
    ci_ssh_key: str = "",
    ssh_allowed_cidrs: list[str] | None = None,
    docker_version: str = "5:29.9.3-1~ubuntu.24.04~noble",
) -> str:
    """Render ``cloud-init.yaml.tftpl`` offline for unit tests (matching Terraform's template)."""
    raw = (TF_DIR / "cloud-init.yaml.tftpl").read_text(encoding="utf-8")
    cidrs = ssh_allowed_cidrs or []
    admin_entry = f'from="{",".join(cidrs)}" {admin_ssh_key}' if cidrs else admin_ssh_key
    ci_entry = (
        f'restrict,command="/usr/local/lib/streamhouse/ssh-gate" {ci_ssh_key}' if ci_ssh_key else ""
    )
    values = {
        "admin_authorized_key": admin_entry,
        "ci_authorized_key": ci_entry,
        "docker_version": docker_version,
        "backup_service": _indent(
            6, (SYSTEMD_DIR / "streamhouse-backup.service").read_text(encoding="utf-8")
        ),
        "backup_timer": _indent(
            6, (SYSTEMD_DIR / "streamhouse-backup.timer").read_text(encoding="utf-8")
        ),
        "backup_failed_service": _indent(
            6, (SYSTEMD_DIR / "streamhouse-backup-failed.service").read_text(encoding="utf-8")
        ),
        "ssh_gate": _indent(6, SSH_GATE.read_text(encoding="utf-8")),
    }

    def _replace_if(match: re.Match[str]) -> str:
        var_name = match.group(1).strip()
        body = match.group(2)
        return body if values.get(var_name, "") != "" else ""

    rendered = re.sub(
        r"%\{\s*if\s+(\w+)\s*!=\s*\"\"\s*\}(.*?)%\{\s*endif\s*\}\n?",
        _replace_if,
        raw,
        flags=re.DOTALL,
    )
    for key, val in values.items():
        rendered = rendered.replace(f"${{{key}}}", val)
    return rendered


def test_rendered_cloud_init_is_valid_yaml_under_32kib_without_secrets() -> None:
    rendered = render_cloud_init()

    assert rendered.startswith("#cloud-config\n")
    assert len(rendered.encode("utf-8")) <= 32_768

    parsed: dict[str, Any] = yaml.safe_load(rendered)
    assert parsed["disable_root"] is True
    assert parsed["ssh_pwauth"] is False
    assert parsed["timezone"] == "Etc/UTC"
    assert parsed["swap"] == {"filename": "/swapfile", "size": "2G"}
    assert parsed["groups"] == ["docker"]

    [deploy_user] = parsed["users"]
    assert deploy_user["name"] == "deploy"
    # `deploy` has no sudo and root never logs in over SSH: it is the one who reads the backup's
    # journal. `systemd-journal` only grants that read; `docker` already amounts to root.
    assert deploy_user["groups"] == ["docker", "systemd-journal"]
    assert deploy_user["shell"] == "/bin/bash"
    assert deploy_user["lock_passwd"] is True

    docker_apt = parsed["apt"]["sources"]["docker"]
    assert docker_apt["keyid"] == "9DC858229FC7DD38854AE2D88D81803C0EBFCD88"
    assert "https://download.docker.com/linux/ubuntu" in docker_apt["source"]

    files_by_path = {entry["path"]: entry for entry in parsed["write_files"]}
    sshd_conf = files_by_path["/etc/ssh/sshd_config.d/50-streamhouse.conf"]["content"]
    assert "AllowUsers deploy" in sshd_conf
    assert "PermitRootLogin no" in sshd_conf
    assert "PasswordAuthentication no" in sshd_conf
    reboot_conf = files_by_path["/etc/apt/apt.conf.d/52streamhouse-reboot"]["content"]
    assert 'Automatic-Reboot "true";' in reboot_conf
    assert 'Automatic-Reboot-Time "05:45";' in reboot_conf
    assert "vm.swappiness=10" in files_by_path["/etc/sysctl.d/60-streamhouse.conf"]["content"]
    assert "/etc/systemd/system/streamhouse-backup.service" in files_by_path
    assert "/etc/systemd/system/streamhouse-backup.timer" in files_by_path
    assert "/etc/systemd/system/streamhouse-backup-failed.service" in files_by_path
    gate_file = files_by_path["/usr/local/lib/streamhouse/ssh-gate"]
    assert gate_file["permissions"] == "0755"
    assert gate_file["content"].rstrip() == SSH_GATE.read_text(encoding="utf-8").rstrip()

    runcmd_joined = "\n".join(str(cmd) for cmd in parsed["runcmd"])
    assert "docker-ce=5:29.9.3-1~ubuntu.24.04~noble" in runcmd_joined
    assert "docker-ce-cli=5:29.9.3-1~ubuntu.24.04~noble" in runcmd_joined
    assert "apt-mark hold docker-ce docker-ce-cli" in runcmd_joined

    # Cloud-init user_data lives unencrypted in Terraform state and server metadata: zero secrets.
    lowered = rendered.lower()
    for forbidden in (
        "hcloud_token",
        "streamhouse_db_password",
        "streamhouse_s3_",
        "streamhouse_api_key_pepper",
        "ghcr",
        "airflow_fernet_key",
    ):
        assert forbidden not in lowered, forbidden


def test_cloud_init_includes_ci_key_only_when_given_and_restricts_admin_cidrs() -> None:
    without_ci = yaml.safe_load(render_cloud_init())
    assert without_ci["users"][0]["ssh_authorized_keys"] == [SAMPLE_ADMIN_KEY]

    with_ci_and_cidrs = yaml.safe_load(
        render_cloud_init(
            ci_ssh_key=SAMPLE_CI_KEY,
            ssh_allowed_cidrs=["203.0.113.0/24", "198.51.100.10/32"],
        )
    )
    keys = with_ci_and_cidrs["users"][0]["ssh_authorized_keys"]
    assert keys == [
        f'from="203.0.113.0/24,198.51.100.10/32" {SAMPLE_ADMIN_KEY}',
        f'restrict,command="/usr/local/lib/streamhouse/ssh-gate" {SAMPLE_CI_KEY}',
    ]


def test_variables_and_resources_enforce_validations_and_protections() -> None:
    variables = (TF_DIR / "variables.tf").read_text(encoding="utf-8")
    main_tf = (TF_DIR / "main.tf").read_text(encoding="utf-8")
    outputs_tf = (TF_DIR / "outputs.tf").read_text(encoding="utf-8")
    versions_tf = (TF_DIR / "versions.tf").read_text(encoding="utf-8")

    assert 'required_version = ">= 1.9"' in versions_tf
    assert 'source  = "hetznercloud/hcloud"' in versions_tf
    assert 'version = "~> 1.70"' in versions_tf

    for stype in ("cx43", "cx53", "cax31"):
        assert f'"{stype}"' in variables
    for loc in ("nbg1", "hel1", "fsn1"):
        assert f'"{loc}"' in variables
    assert "ssh-ed25519 " in variables
    assert "backup_offsite" not in variables

    assert "datacenter" not in main_tf
    assert main_tf.count("delete_protection = true") >= 3  # ipv4, ipv6, server
    assert (
        main_tf.count("auto_delete       = false") == 2 or main_tf.count("auto_delete = false") == 2
    )
    assert "rebuild_protection = true" in main_tf
    assert "ignore_changes" in main_tf
    assert 'check "arm64_images"' in main_tf

    for out_name in ("ipv4", "ipv6", "ssh", "dns_records", "server_type"):
        assert f'output "{out_name}"' in outputs_tf
    for record_host in ("api.", "airflow.", "files."):
        assert record_host in outputs_tf


def test_dns_records_publish_only_ipv4() -> None:
    outputs_tf = (TF_DIR / "outputs.tf").read_text(encoding="utf-8")

    assert "AAAA" not in outputs_tf
    assert re.search(r"\bA\s*=\s*hcloud_primary_ip\.ipv4\.ip_address\b", outputs_tf)


def test_lockfile_pins_hcloud_1_70_2_and_gitignore_excludes_state_plans_and_tfvars() -> None:
    lockfile = (TF_DIR / ".terraform.lock.hcl").read_text(encoding="utf-8")
    gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8")

    assert 'provider "registry.terraform.io/hetznercloud/hcloud"' in lockfile
    assert 'version     = "1.70.2"' in lockfile
    assert lockfile.count('"h1:') >= 3

    for entry in ("*.tfstate", "*.tfplan", "terraform.tfvars", ".terraform/"):
        assert entry in gitignore


def test_backup_timer_runs_at_04_50_utc_with_40_minute_timeout_before_reboot() -> None:
    timer = (SYSTEMD_DIR / "streamhouse-backup.timer").read_text(encoding="utf-8")
    service = (SYSTEMD_DIR / "streamhouse-backup.service").read_text(encoding="utf-8")

    assert "OnCalendar=*-*-* 04:50:00 UTC" in timer
    assert "Persistent=true" in timer
    assert "RandomizedDelaySec=0" in timer

    assert "Type=oneshot" in service
    assert "User=deploy" in service
    assert "TimeoutStartSec=40min" in service
    assert "ExecStart=/opt/streamhouse/current/deploy/scripts/backup.sh" in service


def _unit_entries(path: Path) -> dict[str, dict[str, str]]:
    """``{section: {key: value}}`` of a systemd unit file (a repeated key keeps its last value)."""
    sections: dict[str, dict[str, str]] = {}
    current: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", ";")):
            continue
        if line.startswith("[") and line.endswith("]"):
            current = sections.setdefault(line[1:-1], {})
            continue
        key, _, value = line.partition("=")
        current[key.strip()] = value.strip()
    return sections


def test_a_failed_backup_leaves_an_error_in_the_journal() -> None:
    backup = _unit_entries(SYSTEMD_DIR / "streamhouse-backup.service")
    failed_path = SYSTEMD_DIR / "streamhouse-backup-failed.service"
    failed = _unit_entries(failed_path)

    assert backup["Unit"]["OnFailure"] == "streamhouse-backup-failed.service"
    assert failed["Service"]["Type"] == "oneshot"
    exec_start = failed["Service"]["ExecStart"]
    assert exec_start.startswith("/usr/bin/logger -p daemon.err -t streamhouse-backup ")
    assert "journalctl -u streamhouse-backup.service" in exec_start
    # A fixed line: no environment variable ($) or unit specifier (%) is expanded into it.
    assert not {"$", "%"} & set(exec_start)

    rendered = render_cloud_init()
    assert len(rendered.encode("utf-8")) < 32_768
    files_by_path = {entry["path"]: entry for entry in yaml.safe_load(rendered)["write_files"]}
    unit_file = files_by_path["/etc/systemd/system/streamhouse-backup-failed.service"]
    assert unit_file["permissions"] == "0644"
    assert unit_file["content"].rstrip() == failed_path.read_text(encoding="utf-8").rstrip()
