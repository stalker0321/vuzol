"""Tests for isolated GitHub private repo publishing, secret scanning, and Actions CI sync."""
# ruff: noqa: S106

from __future__ import annotations

import asyncio
import io
import os
import subprocess
import uuid
import zipfile
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest

from vuzol.config.settings import GitHubPublisherSettings
from vuzol.discussion.domain import DomainError
from vuzol.leadership.actor import Actor
from vuzol.leadership.commands import LeadCommandName
from vuzol.leadership.github import check_github_ci
from vuzol.leadership.persistence import POLICY_REVISION
from vuzol.leadership.policy import authorize
from vuzol.leadership.provider_model import parse_lead_response
from vuzol.ops.github_publisher import (
    GitHubApiClient,
    GitHubPublishError,
    GitHubRepoUnknownError,
    extract_ci_failure_excerpt,
    scan_git_commits_for_secrets,
    validate_repo_name,
)
from vuzol.storage.models import GitHubRepoRequest, ProjectRemote
from vuzol.telegram import github_repos
from vuzol.telegram.domain import ControlUpdate, IngressStatus


def _git_env() -> dict[str, str]:
    return {
        **os.environ,
        "GIT_AUTHOR_NAME": "Test",
        "GIT_AUTHOR_EMAIL": "test@example.com",
        "GIT_COMMITTER_NAME": "Test",
        "GIT_COMMITTER_EMAIL": "test@example.com",
    }


def test_validate_repo_name_and_lead_commands() -> None:
    assert validate_repo_name("codec-switch") == "codec-switch"
    for bad in ("Codec-Switch", "../evil", "a", "1bad", "good_name"):
        with pytest.raises(GitHubPublishError) as exc_info:
            validate_repo_name(bad)
        assert exc_info.value.code == "github_repo_name_invalid"

    decision = parse_lead_response(
        {
            "reply": "Предлагаю создать приватный репозиторий.",
            "commands": [
                {
                    "name": "propose_github_repo",
                    "payload": {
                        "name": "codec-switch",
                        "description": "OnePlus codec app",
                        "reason": "Нужна сборка APK через GitHub Actions",
                    },
                    "reason": "create private repo",
                }
            ],
        }
    )
    assert decision.commands[0].name == "propose_github_repo"

    for cmd in (
        LeadCommandName.PROPOSE_GITHUB_REPO,
        LeadCommandName.PUSH_GITHUB_REPO,
        LeadCommandName.CHECK_GITHUB_CI,
    ):
        auth = authorize(
            Actor.agent("agent:project-lead:codec-switch", "worker"),
            cmd,
            feature_enabled=True,
            project_id="codec-switch",
            goal_project_id="codec-switch",
            goal_owner_user_id=720205109,
            delegation_project_id="codec-switch",
            delegation_agent_principal_id="agent:project-lead:codec-switch",
            delegation_actions=frozenset(),
            delegation_revoked=False,
            delegation_expired=False,
            delegation_policy_revision=POLICY_REVISION,
        )
        assert auth.allowed is True


def test_secret_scan_catches_old_commit_without_leaking_secret(tmp_path) -> None:
    repo = tmp_path / "repo"
    env = _git_env()
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, env=env)
    secret_val = "ghp_" + "A1b2C3d4E5f6G7h8I9j0K1L2M3"
    (repo / "config.py").write_text(f'TOKEN = "{secret_val}"\n', encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=env)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "old secret"], check=True, env=env)
    (repo / "config.py").write_text('TOKEN = ""\n', encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=env)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "clean later"], check=True, env=env)
    head = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()

    finding = asyncio.run(scan_git_commits_for_secrets(repo, head))
    assert finding is not None
    assert secret_val not in finding


def test_create_private_repo_rejects_public_and_adopts_on_timeout(tmp_path) -> None:
    req_id = uuid.UUID("11111111-1111-1111-1111-111111111111")

    def public_handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(
            201,
            json={
                "id": 99,
                "private": False,
                "clone_url": "https://github.com/stalker0321/demo.git",
            },
        )

    client = GitHubApiClient(token="tok-1", transport=httpx.MockTransport(public_handler))
    with pytest.raises(GitHubPublishError) as exc_info:
        asyncio.run(client.create_private_repo("stalker0321", "demo", "desc", request_id=req_id))
    assert exc_info.value.code == "github_repo_not_private"

    marker = f"[vuzol:{req_id.hex[:12]}]"

    def adopt_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            raise httpx.ReadTimeout("timeout")
        return httpx.Response(
            200,
            json={
                "id": 42,
                "private": True,
                "size": 0,
                "description": f"App {marker}",
                "clone_url": "https://github.com/stalker0321/demo.git",
                "html_url": "https://github.com/stalker0321/demo",
            },
        )

    client2 = GitHubApiClient(token="tok-1", transport=httpx.MockTransport(adopt_handler))
    adopted = asyncio.run(
        client2.create_private_repo("stalker0321", "demo", "App", request_id=req_id)
    )
    assert adopted["id"] == 42

    def foreign_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(422, json={"message": "already exists"})
        return httpx.Response(
            200,
            json={"id": 43, "private": True, "size": 120, "description": "unrelated"},
        )

    client3 = GitHubApiClient(token="tok-1", transport=httpx.MockTransport(foreign_handler))
    with pytest.raises(GitHubRepoUnknownError):
        asyncio.run(client3.create_private_repo("stalker0321", "demo", "App", request_id=req_id))


def test_push_commit_pushes_explicit_sha_and_refuses_divergence(tmp_path) -> None:
    env = _git_env()
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "init", "--bare", "-b", "main", str(remote)], check=True, env=env)
    repo = tmp_path / "work"
    subprocess.run(["git", "init", "-b", "main", str(repo)], check=True, env=env)
    (repo / "README.md").write_text("one\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=env)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "one"], check=True, env=env)
    sha1 = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()

    client = GitHubApiClient(token="unused-for-local-bare")
    asyncio.run(client.push_commit(repo, str(remote), sha1, branch="main"))

    # Confirm no origin remote was added to local repo.
    remotes = subprocess.check_output(["git", "-C", str(repo), "remote"], text=True).strip()
    assert remotes == ""

    # Create an unrelated diverged branch directly on remote main.
    other = tmp_path / "other"
    subprocess.run(["git", "clone", str(remote), str(other)], check=True, env=env)
    (other / "README.md").write_text("remote ahead\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(other), "add", "."], check=True, env=env)
    subprocess.run(["git", "-C", str(other), "commit", "-m", "other"], check=True, env=env)
    subprocess.run(["git", "-C", str(other), "push", "origin", "HEAD:main"], check=True, env=env)

    (repo / "README.md").write_text("local diverged\n", encoding="utf-8")
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True, env=env)
    subprocess.run(["git", "-C", str(repo), "commit", "-m", "local"], check=True, env=env)
    sha2 = subprocess.check_output(["git", "-C", str(repo), "rev-parse", "HEAD"], text=True).strip()

    with pytest.raises(GitHubPublishError) as exc_info:
        asyncio.run(client.push_commit(repo, str(remote), sha2, branch="main"))
    assert exc_info.value.code == "remote_diverged"


def test_sync_actions_run_downloads_artifacts_and_logs(tmp_path) -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("app-debug.apk", b"APKDATA")
    zip_bytes = buf.getvalue()

    def ok_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "/actions/runs?" in url:
            return httpx.Response(
                200,
                json={
                    "workflow_runs": [{"id": 555, "status": "completed", "conclusion": "success"}]
                },
            )
        if url.endswith("/artifacts"):
            return httpx.Response(
                200,
                json={
                    "artifacts": [
                        {
                            "name": "apk-build",
                            "expired": False,
                            "size_in_bytes": len(zip_bytes),
                            "archive_download_url": "https://api.github.com/dl/555",
                        }
                    ]
                },
            )
        if url == "https://api.github.com/dl/555":
            return httpx.Response(302, headers={"location": "https://blob.example/art.zip"})
        if url == "https://blob.example/art.zip":
            assert "authorization" not in {k.lower() for k in request.headers}
            return httpx.Response(200, content=zip_bytes)
        raise AssertionError(f"Unexpected URL {url}")

    client = GitHubApiClient(token="tok-secret", transport=httpx.MockTransport(ok_handler))
    res = asyncio.run(
        client.sync_actions_run(
            "stalker0321",
            "codec-switch",
            commit_sha="a" * 40,
            data_root=tmp_path,
            project_id="codec-switch",
            artifact_max_bytes=1_000_000,
        )
    )
    assert res.run_id == 555
    assert res.conclusion == "success"
    assert res.artifacts == ("ci/555/apk-build/app-debug.apk",)
    assert (tmp_path / "codec-switch/outputs/ci/555/apk-build/app-debug.apk").read_bytes() == (
        b"APKDATA"
    )

    # Reject zip-slip traversal inside Actions artifact zip.
    bad_buf = io.BytesIO()
    with zipfile.ZipFile(bad_buf, "w") as zf:
        zf.writestr("../../pwn.txt", b"bad")
    bad_zip = bad_buf.getvalue()

    def slip_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "/actions/runs?" in url:
            return httpx.Response(
                200,
                json={
                    "workflow_runs": [{"id": 556, "status": "completed", "conclusion": "success"}]
                },
            )
        if url.endswith("/artifacts"):
            return httpx.Response(
                200,
                json={
                    "artifacts": [
                        {
                            "name": "bad",
                            "expired": False,
                            "size_in_bytes": len(bad_zip),
                            "archive_download_url": "https://blob.example/bad.zip",
                        }
                    ]
                },
            )
        if url == "https://blob.example/bad.zip":
            return httpx.Response(200, content=bad_zip)
        raise AssertionError(f"Unexpected URL {url}")

    slip_client = GitHubApiClient(token="tok-secret", transport=httpx.MockTransport(slip_handler))
    with pytest.raises(GitHubPublishError) as exc_info:
        asyncio.run(
            slip_client.sync_actions_run(
                "stalker0321",
                "codec-switch",
                commit_sha="a" * 40,
                data_root=tmp_path,
                project_id="codec-switch",
                artifact_max_bytes=1_000_000,
            )
        )
    assert exc_info.value.code == "github_artifact_unsafe"


def test_github_repo_telegram_callback_approval(monkeypatch) -> None:
    req_id = uuid.uuid4()
    row = GitHubRepoRequest(
        id=req_id,
        project_id="codec-switch",
        goal_id=uuid.uuid4(),
        owner_user_id=42,
        chat_id=-100,
        thread_id=7,
        repo_name="codec-switch",
        description="Android app",
        reason="Сборка APK",
        approved_commit="b" * 40,
        state="proposed",
        created_at=datetime.now(UTC),
    )
    uow = MagicMock()
    uow.session = AsyncMock()
    uow.session.get.return_value = row
    uow.inbox = AsyncMock()
    uow.inbox.receive_once.return_value = (uuid.uuid4(), True)
    uow.outbox = AsyncMock()
    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=uow)
    ctx.__aexit__ = AsyncMock(return_value=False)
    monkeypatch.setattr(github_repos, "UnitOfWork", MagicMock(return_value=ctx))

    update = ControlUpdate(
        bot_id="main",
        update_id=101,
        callback_query_id="cb-101",
        chat_id=-100,
        user_id=42,
        message_thread_id=7,
        message_id=50,
        action_kind="github_repo_go",
        github_repo_id=req_id,
    )
    result = asyncio.run(
        github_repos.apply_github_repo_control(
            MagicMock(),
            update,
            project_id="codec-switch",
        )
    )
    assert result.status is IngressStatus.HANDLED
    assert result.reason == "github_repo_queued"
    assert row.state == "approved"
    assert row.decided_by_user_id == 42
    enqueued_dests = [call.kwargs["destination"] for call in uow.outbox.enqueue.await_args_list]
    assert "github_publish" in enqueued_dests
    assert "telegram" in enqueued_dests
    assert isinstance(SimpleNamespace(state=row.state).state, str)


def test_extract_ci_failure_excerpt_strips_post_cleanup_and_keeps_error() -> None:
    log = "\n".join(
        [
            "2027-01-02T05:14:10.000Z Setting up Java",
            "2027-01-02T05:14:11.000Z > Task :app:compileDebugKotlin FAILED",
            "2027-01-02T05:14:11.100Z e: MainActivity.kt:12:5 Unresolved reference: foo",
            "2027-01-02T05:14:11.200Z ##[error]Process completed with exit code 1.",
            "2027-01-02T05:14:54.000Z ##[group]Post Run actions/checkout@v4",
            "2027-01-02T05:14:54.875Z Cleaning up orphan processes",
            "2027-01-02T05:14:54.908Z ##[warning]Node.js 20 is deprecated.",
        ]
    )
    excerpt = extract_ci_failure_excerpt(log, failed_steps=("Build APK",))
    assert excerpt.startswith("Failed step(s): Build APK\n")
    assert "Unresolved reference: foo" in excerpt
    assert "Cleaning up orphan processes" not in excerpt
    assert "Node.js 20 is deprecated" not in excerpt


def test_check_github_ci_refuses_duplicate_completed_commit() -> None:
    sha = "a" * 40
    remote = ProjectRemote(
        id=uuid.uuid4(),
        project_id="codec-switch",
        repo_owner="stalker0321",
        repo_name="bluetooth-codec-switch",
        url="https://github.com/stalker0321/bluetooth-codec-switch",
        enabled=True,
        last_pushed_commit=sha,
        last_ci_status="completed",
        last_ci_conclusion="failure",
        last_ci_summary="Failed step(s): Build\nFAILURE: Build failed",
    )
    uow = MagicMock()
    uow.session = AsyncMock()
    uow.session.scalar.return_value = remote
    uow.outbox = AsyncMock()
    goal = SimpleNamespace(
        id=uuid.uuid4(),
        project_id="codec-switch",
        source_chat_id=-100,
        source_thread_id=2495,
    )
    with pytest.raises(DomainError) as exc_info:
        asyncio.run(
            check_github_ci(
                uow,
                goal,  # type: ignore[arg-type]
                {"commit_sha": sha},
                settings=GitHubPublisherSettings(enabled=True, owner="stalker0321"),
            )
        )
    assert exc_info.value.code == "github_ci_already_synced"
    uow.outbox.enqueue.assert_not_called()
