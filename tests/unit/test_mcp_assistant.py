"""MCP assistant upgrades: repo/git tools, secret filtering, auto-approval policy."""

from __future__ import annotations

import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from vuzol.leadership.access import ProjectAccess, WorkRequest
from vuzol.leadership.batches import owner_approval_required
from vuzol.mcp import repo as repo_tools
from vuzol.mcp.auth import MCPConfig


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    root = tmp_path / "proj"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "t@example.com")
    _git(root, "config", "user.name", "T")
    (root / "src").mkdir()
    (root / "src" / "app.py").write_text("def hello():\n    return 'needle'\n")
    (root / ".env").write_text("TOKEN=supersecret\n")
    (root / "deploy.key").write_text("PRIVATE\n")
    (root / "README.md").write_text("# Demo\n")
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "init")
    _git(root, "checkout", "-q", "-b", "feature")
    (root / "src" / "app.py").write_text("def hello():\n    return 'needle2'\n")
    (root / ".env").write_text("TOKEN=rotated\n")
    _git(root, "commit", "-qam", "change")
    _git(root, "checkout", "-q", "main")
    return root


@pytest.mark.anyio
async def test_list_files_hides_secrets(repo: Path) -> None:
    listing = await repo_tools.list_repo_files(repo)
    assert "src/app.py" in listing["files"]
    assert ".env" not in listing["files"]
    assert "deploy.key" not in listing["files"]


@pytest.mark.anyio
async def test_read_file_and_ref(repo: Path) -> None:
    head = await repo_tools.read_repo_file(repo, path="src/app.py")
    assert "1: def hello():" in head["content"]
    feature = await repo_tools.read_repo_file(repo, path="src/app.py", ref="feature")
    assert "needle2" in feature["content"]


@pytest.mark.anyio
@pytest.mark.parametrize("path", [".env", "deploy.key", "../etc/passwd", ".git/config", "-rf"])
async def test_read_file_rejects_unsafe(repo: Path, path: str) -> None:
    with pytest.raises((PermissionError, ValueError)):
        await repo_tools.read_repo_file(repo, path=path)


@pytest.mark.anyio
async def test_search_skips_secrets(repo: Path) -> None:
    found = await repo_tools.search_repo_code(repo, query="needle")
    assert [m["path"] for m in found["matches"]] == ["src/app.py"]
    secret = await repo_tools.search_repo_code(repo, query="supersecret")
    assert secret["matches"] == []


@pytest.mark.anyio
async def test_git_diff_redacts_secret_files(repo: Path) -> None:
    diff = await repo_tools.git_inspect(repo, mode="diff", base_ref="main", ref="feature")
    assert "needle2" in diff["output"]
    assert "rotated" not in diff["output"]
    assert "[redacted sensitive file]" in diff["output"]
    log = await repo_tools.git_inspect(repo, mode="log", ref="feature")
    assert [c["subject"] for c in log["commits"]] == ["change", "init"]
    branches = await repo_tools.git_inspect(repo, mode="branches")
    assert {b["branch"] for b in branches["branches"]} == {"main", "feature"}


@pytest.mark.anyio
@pytest.mark.parametrize("ref", ["--output=/tmp/x", "main..feature", "a b", "$(id)"])
async def test_git_rejects_flag_like_refs(repo: Path, ref: str) -> None:
    with pytest.raises(ValueError):
        await repo_tools.git_inspect(repo, mode="show", ref=ref)


def _revision(items: list[dict[str, Any]], env: dict[str, Any] | None = None) -> Any:
    return SimpleNamespace(immutable_body={"items": items, "environment_delta": env})


def test_auto_approve_allows_multi_item_medium_plans() -> None:
    items = [
        {"suggested_risk": "low", "estimated_complexity": "large"},
        {"suggested_risk": "medium"},
    ]
    assert owner_approval_required(_revision(items)) is True
    assert owner_approval_required(_revision(items), auto_approve_plan=True) is False


@pytest.mark.parametrize(
    ("items", "env"),
    [
        ([{"suggested_risk": "high"}], None),
        ([{"suggested_risk": "privileged"}], None),
        ([{"suggested_risk": "low", "needs_approval": True}], None),
        ([{"suggested_risk": "low"}], {"packages": ["x"]}),
        ([], None),
    ],
)
def test_auto_approve_still_asks_for_risky_plans(
    items: list[dict[str, Any]], env: dict[str, Any] | None
) -> None:
    assert owner_approval_required(_revision(items, env), auto_approve_plan=True) is True


def test_access_defaults_are_closed() -> None:
    access = ProjectAccess(user_id=1)
    assert not access.all_projects
    assert not access.allow_submit
    assert not access.allow_auto_approve
    assert not access.allow_scout
    work = WorkRequest(
        project_id="p", request_id="00000000-0000-0000-0000-000000000001", request="x"
    )
    assert not work.auto_execute and not work.queue_if_busy


def test_config_accepts_owner_level_grant() -> None:
    config = MCPConfig.model_validate(
        {
            "resource_url": "https://mcp.example.com/mcp",
            "issuer_url": "https://idp.example.com/",
            "jwks_url": "https://idp.example.com/.well-known/jwks.json",
            "scout_profiles": {"hydrogen": "agy-a-hydrogen"},
            "subjects": {
                "sub": {
                    "user_id": 1,
                    "all_projects": True,
                    "allow_submit": True,
                    "allow_auto_approve": True,
                    "allow_scout": True,
                }
            },
        }
    )
    assert config.subjects["sub"].all_projects


@pytest.mark.anyio
async def test_queue_create_project_validation() -> None:
    from unittest.mock import MagicMock

    from pydantic import ValidationError

    from vuzol.config import RegistryError
    from vuzol.leadership.access import ProjectApplication
    from vuzol.mcp.context import queue_create_project

    runtime = MagicMock()
    runtime.settings.allowed_user_ids = {1}
    runtime.registries.projects.get.side_effect = RegistryError("missing")

    cm = MagicMock()
    cm.__aenter__ = MagicMock()
    session = MagicMock()
    cm.__aenter__.return_value = session
    factory = MagicMock()
    factory.begin.return_value = cm

    app = ProjectApplication(runtime, factory)

    # Missing allow_submit raises PermissionError.
    with pytest.raises(PermissionError, match="submission_not_allowed"):
        await queue_create_project(
            app,
            ProjectAccess(user_id=1, allow_submit=False),
            project_id="my-proj",
            name="Мой проект",
            description="Описание",
        )

    # Bad slug raises ValidationError.
    with pytest.raises(ValidationError):
        await queue_create_project(
            app,
            ProjectAccess(user_id=1, allow_submit=True),
            project_id="Bad_Slug!",
            name="Мой проект",
            description="Описание",
        )

    # Existing project raises ValueError.
    runtime.registries.projects.get.side_effect = None
    runtime.registries.projects.get.return_value = SimpleNamespace(id="vuzol", enabled=True)
    with pytest.raises(ValueError, match="project_already_exists"):
        await queue_create_project(
            app,
            ProjectAccess(user_id=1, allow_submit=True),
            project_id="vuzol",
            name="Вузол",
            description="Описание",
        )
