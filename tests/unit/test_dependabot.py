"""House rules of ``.github/dependabot.yml``: one monthly multi-ecosystem group for CI budget."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[2]


def _load() -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load((ROOT / ".github" / "dependabot.yml").read_text())
    return data


def test_dependabot_batches_uv_and_actions_into_one_monthly_multi_ecosystem_group() -> None:
    config = _load()

    assert config["version"] == 2
    assert config["multi-ecosystem-groups"] == {
        "monthly": {
            "schedule": {"interval": "monthly"},
            "commit-message": {"prefix": "build", "include": "scope"},
        }
    }
    updates = config["updates"]
    assert [entry["package-ecosystem"] for entry in updates] == ["uv", "github-actions"]
    for entry in updates:
        assert entry["directory"] == "/"
        assert entry["multi-ecosystem-group"] == "monthly"
        assert entry["patterns"] == ["*"]
        assert entry["cooldown"] == {"default-days": 7}
        # Dependabot rejects commit-message or groups inside an ecosystem that joins a
        # multi-ecosystem group.
        assert "commit-message" not in entry
        assert "groups" not in entry
        assert "schedule" not in entry


def test_dependabot_never_opens_prs_for_digest_pinned_docker_or_terraform() -> None:
    ecosystems = {entry["package-ecosystem"] for entry in _load()["updates"]}

    assert not ecosystems & {"docker", "docker-compose", "terraform"}
