from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]
RELEASE_YML = ROOT / ".github" / "workflows" / "release.yml"
CHECKOUT_SHA = "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"


def _load_release() -> dict[str, Any]:
    assert RELEASE_YML.is_file(), ".github/workflows/release.yml does not exist yet"
    doc: dict[str, Any] = yaml.safe_load(RELEASE_YML.read_text(encoding="utf-8"))
    doc["on"] = doc.pop(True)
    return doc


def _raw_text() -> str:
    assert RELEASE_YML.is_file(), ".github/workflows/release.yml does not exist yet"
    return RELEASE_YML.read_text(encoding="utf-8")


def test_release_starts_only_on_version_tags_or_by_hand() -> None:
    wf = _load_release()
    assert wf["name"] == "Release"
    assert wf["on"] == {
        "push": {"tags": ["v*.*.*"]},
        "workflow_dispatch": {
            "inputs": {
                "rehearsal": {
                    "description": wf["on"]["workflow_dispatch"]["inputs"]["rehearsal"][
                        "description"
                    ],
                    "type": "boolean",
                    "default": False,
                }
            }
        },
    }


def test_release_runs_bash_with_pipefail() -> None:
    wf = _load_release()
    assert wf["defaults"] == {"run": {"shell": "bash"}}


def test_release_jobs_and_their_permissions() -> None:
    jobs = _load_release()["jobs"]
    perms = {name: job["permissions"] for name, job in jobs.items()}
    assert perms == {
        "verify": {"contents": "read"},
        "quality": {"contents": "read"},
        "integration": {"contents": "read"},
        "images": {"contents": "read", "packages": "write"},
        "resolve": {"contents": "read", "packages": "read"},
        "release": {"contents": "write"},
        "deploy": {"contents": "read"},
    }


def test_each_job_runs_where_it_fits() -> None:
    jobs = _load_release()["jobs"]
    assert jobs["verify"]["runs-on"] == "ubuntu-slim"
    assert jobs["verify"]["timeout-minutes"] == 5
    assert jobs["release"]["runs-on"] == "ubuntu-slim"
    assert jobs["release"]["timeout-minutes"] == 10
    assert jobs["images"]["runs-on"] == "ubuntu-24.04"
    assert jobs["images"]["timeout-minutes"] == 45
    assert jobs["resolve"]["runs-on"] == "ubuntu-24.04"
    assert jobs["resolve"]["timeout-minutes"] == 5
    assert jobs["deploy"]["runs-on"] == "ubuntu-24.04"
    assert jobs["deploy"]["timeout-minutes"] == 60


def test_verify_skips_a_deleted_tag() -> None:
    verify = _load_release()["jobs"]["verify"]
    assert verify["if"] == "github.event.deleted != true"


def test_verify_checks_tag_commit_and_main() -> None:
    verify = _load_release()["jobs"]["verify"]
    checkout = verify["steps"][0]
    assert checkout["uses"] == CHECKOUT_SHA
    assert checkout["with"]["fetch-depth"] == 0

    runs = "\n".join(s.get("run", "") for s in verify["steps"])
    assert "scripts/release.py mode" in runs
    assert "scripts/release.py check" in runs
    assert "git rev-parse" in runs
    assert "refs/tags/" in runs
    assert 'git merge-base --is-ancestor "$GITHUB_SHA" origin/main' in runs
    assert set(verify["outputs"]) == {"mode", "tag", "version"}


def test_quality_and_integration_are_the_existing_workflows() -> None:
    jobs = _load_release()["jobs"]
    quality = jobs["quality"]
    integration = jobs["integration"]

    assert quality["needs"] == "verify"
    assert quality["if"] == "needs.verify.outputs.mode == 'publish'"
    assert quality["uses"] == "./.github/workflows/ci.yml"
    assert "with" not in quality

    assert integration["needs"] == "verify"
    assert integration["if"] == "needs.verify.outputs.mode == 'publish'"
    assert integration["uses"] == "./.github/workflows/integration.yml"
    assert integration["with"] == {"build-images": False}


def test_images_wait_for_quality_and_integration_unless_rehearsing() -> None:
    images = _load_release()["jobs"]["images"]
    assert images["needs"] == ["verify", "quality", "integration"]
    assert images["if"] == (
        "${{ !cancelled() && needs.verify.result == 'success' && "
        "(needs.verify.outputs.mode == 'rehearsal' || "
        "(needs.quality.result == 'success' && needs.integration.result == 'success')) }}"
    )
    assert images["strategy"] == {
        "fail-fast": False,
        "matrix": {"image": ["app", "spark", "airflow"]},
    }
    assert set(images["outputs"]) == {"app", "spark", "airflow"}


def test_images_scan_before_they_publish() -> None:
    steps = _load_release()["jobs"]["images"]["steps"]
    idx_build = next(i for i, s in enumerate(steps) if "scripts/image.sh build" in s.get("run", ""))
    idx_smoke = next(i for i, s in enumerate(steps) if "make image-smoke" in s.get("run", ""))
    idx_scan = next(i for i, s in enumerate(steps) if "make image-scan" in s.get("run", ""))
    idx_pub = next(i for i, s in enumerate(steps) if "scripts/image.sh publish" in s.get("run", ""))

    assert idx_build < idx_smoke < idx_scan < idx_pub
    assert steps[idx_pub].get("id") == "publish"
    assert steps[idx_pub].get("if") == "env.MODE == 'publish'"


def test_no_step_pushes_by_hand() -> None:
    raw = _raw_text()
    assert "docker push" not in raw
    assert "--push" not in raw


def test_images_log_in_through_stdin_and_always_log_out() -> None:
    for job_name in ("images", "resolve"):
        steps = _load_release()["jobs"][job_name]["steps"]
        login = next(s for s in steps if "docker login ghcr.io" in s.get("run", ""))
        assert "--password-stdin" in login["run"]
        logout = next(s for s in steps if "docker logout ghcr.io" in s.get("run", ""))
        assert logout.get("if") == "always()"


def test_the_registry_is_the_one_of_the_production_template() -> None:
    wf = _load_release()
    registry = wf["env"]["REGISTRY"]
    template = (ROOT / "deploy" / "env.production.example").read_text(encoding="utf-8")
    match = re.search(r"^STREAMHOUSE_IMAGE=(.+)$", template, re.M)
    assert match is not None
    assert f"{registry}/streamhouse-app" == match.group(1)


def test_resolve_only_runs_to_redeploy() -> None:
    resolve = _load_release()["jobs"]["resolve"]
    assert resolve["needs"] == "verify"
    assert resolve["if"] == "needs.verify.outputs.mode == 'redeploy'"
    assert set(resolve["outputs"]) == {"app", "spark", "airflow"}
    runs = "\n".join(s.get("run", "") for s in resolve["steps"])
    assert "scripts/image.sh resolve" in runs


def test_the_github_release_is_created_only_when_publishing() -> None:
    rel = _load_release()["jobs"]["release"]
    assert rel["needs"] == ["verify", "images"]
    assert rel["if"] == "needs.verify.outputs.mode == 'publish'"
    runs = "\n".join(s.get("run", "") for s in rel["steps"])
    assert "--verify-tag" in runs
    assert "images.env" in runs
    assert "--clobber" in runs


def test_deploy_runs_in_production_with_only_the_deploy_key() -> None:
    raw = _raw_text()
    secrets_refs = set(re.findall(r"\bsecrets\.([A-Za-z0-9_]+)", raw))
    assert secrets_refs == {"DEPLOY_SSH_KEY"}

    vars_refs = set(re.findall(r"\bvars\.([A-Za-z0-9_]+)", raw))
    assert vars_refs == {"DEPLOY_HOST", "DEPLOY_KNOWN_HOSTS", "STREAMHOUSE_DOMAIN"}

    wf = _load_release()
    for job_name, job in wf["jobs"].items():
        if job_name == "deploy":
            continue
        assert "DEPLOY_SSH_KEY" not in yaml.dump(job)

    deploy = wf["jobs"]["deploy"]
    assert deploy["environment"] == {
        "name": "production",
        "url": "https://${{ vars.STREAMHOUSE_DOMAIN }}",
    }
    key_steps = [s for s in deploy["steps"] if "DEPLOY_SSH_KEY" in yaml.dump(s.get("env", {}))]
    assert len(key_steps) == 1


def test_only_the_deploy_job_is_serialised() -> None:
    wf = _load_release()
    assert "concurrency" not in wf
    for name, job in wf["jobs"].items():
        if name == "deploy":
            assert job["concurrency"] == {"group": "production", "cancel-in-progress": False}
        else:
            assert "concurrency" not in job


def test_deploy_runs_after_a_publication_or_a_resolution() -> None:
    deploy = _load_release()["jobs"]["deploy"]
    assert deploy["needs"] == ["verify", "images", "resolve"]
    assert deploy["if"] == (
        "${{ !cancelled() && needs.verify.outputs.mode != 'rehearsal' && "
        "(needs.images.result == 'success' || needs.resolve.result == 'success') }}"
    )


def test_deploy_writes_the_key_with_umask_077_and_always_deletes_it() -> None:
    steps = _load_release()["jobs"]["deploy"]["steps"]
    write_step = next(s for s in steps if "DEPLOY_SSH_KEY" in s.get("env", {}))
    assert "umask 077" in write_step["run"]
    assert "chmod 600" in write_step["run"]

    cleanup_step = steps[-1]
    assert cleanup_step.get("if") == "always()"
    assert "rm -f" in cleanup_step["run"]
    assert "deploy_ssh_key" in cleanup_step["run"]


def test_deploy_goes_through_remote_and_never_scans_host_keys() -> None:
    raw = _raw_text()
    assert "ssh-keyscan" not in raw
    assert "StrictHostKeyChecking=no" not in raw
    assert "ssh " not in raw

    steps = _load_release()["jobs"]["deploy"]["steps"]
    idx_sync = next(i for i, s in enumerate(steps) if "remote.sh sync" in s.get("run", ""))
    idx_dep = next(i for i, s in enumerate(steps) if "remote.sh deploy" in s.get("run", ""))
    idx_stat = next(i for i, s in enumerate(steps) if "remote.sh status" in s.get("run", ""))

    assert idx_sync < idx_dep < idx_stat
    assert steps[idx_stat].get("if") == "always()"


def test_deploy_checks_health_from_the_internet() -> None:
    steps = _load_release()["jobs"]["deploy"]["steps"]
    health_step = next(s for s in steps if "scripts/deploy_check.py" in s.get("run", ""))
    run_cmd = health_step["run"]
    assert "--only api-health,dashboard-health" in run_cmd
    assert "--expect-version" in run_cmd
    assert "--retry-for 180" in run_cmd


def test_the_release_uses_no_third_party_action() -> None:
    wf = _load_release()
    for job in wf["jobs"].values():
        if "uses" in job:
            assert job["uses"].startswith("./.github/workflows/")
        for step in job.get("steps", []):
            if "uses" in step:
                assert step["uses"] == CHECKOUT_SHA


def test_every_checkout_is_the_triggering_commit() -> None:
    wf = _load_release()
    for job in wf["jobs"].values():
        for step in job.get("steps", []):
            if step.get("uses", "").startswith("actions/checkout@"):
                assert "ref" not in step.get("with", {})
