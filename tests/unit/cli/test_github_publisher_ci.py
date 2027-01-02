"""One poll chain per pushed commit and one lead wakeup per CI run result."""

from __future__ import annotations

import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.cli import github_publisher
from vuzol.config.settings import GitHubPublisherSettings
from vuzol.discussion.domain import DomainError
from vuzol.leadership import github
from vuzol.leadership.github import check_github_ci
from vuzol.ops.github_publisher import ActionsSyncResult, GitHubPublishError
from vuzol.storage.models import ProjectRemote, TransactionalOutbox


def _remote() -> ProjectRemote:
    return ProjectRemote(
        id=uuid.uuid4(),
        project_id="demo",
        repo_owner="owner",
        repo_name="demo",
        url="https://github.com/owner/demo",
        enabled=True,
        last_pushed_commit="a" * 40,
    )


class _Session:
    """Keeps added outbox rows and finds wakeups by their idempotency key."""

    def __init__(self, remote: ProjectRemote) -> None:
        self.remote = remote
        self.added: list[TransactionalOutbox] = []

    async def get(self, _model: object, _key: object, **_: object) -> ProjectRemote:
        return self.remote

    async def scalar(self, statement: Any) -> object:
        params = statement.compile().params.values()
        return next((row for row in self.added if row.idempotency_key in params), None)

    def add(self, row: TransactionalOutbox) -> None:
        self.added.append(row)

    async def flush(self) -> None:
        return None


@pytest.mark.anyio
async def test_duplicate_chains_wake_the_lead_once_per_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(github_publisher, "complete_outbox_item", AsyncMock())
    remote = _remote()
    session = _Session(remote)
    factory = MagicMock()
    factory.begin.return_value.__aenter__ = AsyncMock(return_value=session)
    factory.begin.return_value.__aexit__ = AsyncMock(return_value=False)
    consumer = github_publisher.GitHubPublisherConsumer(
        factory, MagicMock(), owner="test", client=MagicMock()
    )
    goal_id = uuid.uuid4()

    async def record(run_id: int) -> None:
        # A push resets the stored status, so `changed` alone cannot tell a repeat.
        remote.last_ci_status = "queued"
        await consumer._record_ci_result(
            SimpleNamespace(item_id=uuid.uuid4()),  # type: ignore[arg-type]
            remote_id=remote.id,
            goal_id=goal_id,
            payload={"commit_sha": "a" * 40},
            sync=ActionsSyncResult(
                run_id=run_id,
                status="completed",
                conclusion="failure",
                summary="Build failed",
                artifacts=(),
            ),
        )

    await record(7)
    await record(7)
    assert len(session.added) == 1

    await record(8)
    assert [row.payload["wakeup_kind"] for row in session.added] == ["github_ci_finished"] * 2


@pytest.mark.anyio
async def test_push_does_not_start_a_second_poll_chain(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(github_publisher, "open_sync_ci", AsyncMock(return_value=MagicMock()))
    session = MagicMock()

    await github_publisher._enqueue_sync_ci(
        session,
        project_id="demo",
        goal_id=uuid.uuid4(),
        remote_id=uuid.uuid4(),
        commit_sha="a" * 40,
        chat_id=None,
        thread_id=None,
        delay_seconds=0,
    )

    session.add.assert_not_called()


@pytest.mark.anyio
async def test_ci_check_reuses_the_open_poll_chain() -> None:
    open_item = SimpleNamespace(payload={"poll_count": 3})
    uow = MagicMock()
    uow.session = AsyncMock()
    uow.session.scalar.side_effect = [_remote(), open_item]
    uow.outbox = AsyncMock()
    goal = SimpleNamespace(id=uuid.uuid4(), project_id="demo")

    result = await check_github_ci(
        uow,
        goal,  # type: ignore[arg-type]
        {},
        settings=GitHubPublisherSettings(enabled=True, owner="owner"),
    )

    assert result["queued"] is True
    assert open_item.payload == {"poll_count": 3, "notify_owner": True}
    uow.outbox.enqueue.assert_not_called()
    lookup = uow.session.scalar.await_args_list[1].args[0].compile().params.values()
    assert {"sync_ci", "a" * 40, str(goal.id)} <= {v for v in lookup if isinstance(v, str)}


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("run_id", "poll_count", "final_status"),
    (
        (None, github_publisher._MAX_NO_RUN_POLLS - 1, None),
        (None, github_publisher._MAX_NO_RUN_POLLS, "no_run"),
        (7, github_publisher._MAX_NO_RUN_POLLS, None),
        (7, github_publisher._MAX_CI_POLLS - 1, None),
        (7, github_publisher._MAX_CI_POLLS, "timeout"),
    ),
)
async def test_poll_limit_depends_on_whether_a_run_exists(
    monkeypatch: pytest.MonkeyPatch,
    run_id: int | None,
    poll_count: int,
    final_status: str | None,
) -> None:
    defer, complete, notice, wakeup = AsyncMock(), AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr(github_publisher, "defer_outbox_item", defer)
    monkeypatch.setattr(github_publisher, "complete_outbox_item", complete)
    monkeypatch.setattr(github_publisher, "enqueue_chat_notice", notice)
    monkeypatch.setattr(github_publisher, "enqueue_goal_wakeup", wakeup)
    remote = _remote()
    row = MagicMock(payload={})
    session = AsyncMock()
    session.get.side_effect = lambda model, _key, **_: remote if model is ProjectRemote else row
    client = AsyncMock()
    client.sync_actions_run.return_value = ActionsSyncResult(
        run_id=run_id,
        status="queued" if run_id is None else "in_progress",
        conclusion=None,
        summary="waiting",
    )
    factory = MagicMock()
    factory.begin.return_value.__aenter__ = AsyncMock(return_value=session)
    factory.begin.return_value.__aexit__ = AsyncMock(return_value=False)
    consumer = github_publisher.GitHubPublisherConsumer(
        factory, MagicMock(), owner="test", client=client
    )

    await consumer._handle_sync_ci(
        SimpleNamespace(item_id=uuid.uuid4()),  # type: ignore[arg-type]
        {
            "remote_id": str(remote.id),
            "project_id": "demo",
            "goal_id": str(uuid.uuid4()),
            "commit_sha": "a" * 40,
            "poll_count": poll_count,
            "chat_id": -100,
            "thread_id": 7,
            "notify_owner": True,
        },
    )

    if final_status is None:
        defer.assert_awaited_once()
        complete.assert_not_awaited()
        return
    defer.assert_not_awaited()
    complete.assert_awaited_once()
    assert remote.last_ci_status == final_status
    assert wakeup.await_args is not None and notice.await_args is not None
    assert wakeup.await_args.kwargs["extra"]["status"] == final_status
    text = notice.await_args.kwargs["text"]
    if final_status == "no_run":
        assert "branches: [main, ci]" in (remote.last_ci_summary or "")
        assert "не запустил ни одного workflow" in text
        assert "слишком долго" not in text
    else:
        assert "слишком долго" in text


@pytest.mark.anyio
async def test_ci_check_refuses_a_commit_that_started_no_run() -> None:
    remote = _remote()
    remote.last_ci_status = "no_run"
    remote.last_ci_summary = "no workflow run"
    uow = MagicMock()
    uow.session = AsyncMock()
    uow.session.scalar.return_value = remote
    uow.outbox = AsyncMock()

    with pytest.raises(DomainError) as refused:
        await check_github_ci(
            uow,
            SimpleNamespace(id=uuid.uuid4(), project_id="demo"),  # type: ignore[arg-type]
            {},
            settings=GitHubPublisherSettings(enabled=True, owner="owner"),
        )

    assert refused.value.code == "github_ci_already_synced"
    uow.outbox.enqueue.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("integration_exists", (True, False))
async def test_push_to_main_takes_the_integration_branch(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, integration_exists: bool
) -> None:
    heads = {"main": "a" * 40}
    if integration_exists:
        heads["vuzol/goal"] = "b" * 40

    async def resolve(_repository: Path, ref: str) -> str:
        if ref not in heads:
            raise GitHubPublishError("github_commit_missing", ref)
        return heads[ref]

    monkeypatch.setattr(github, "resolve_branch_commit", resolve)
    monkeypatch.setattr(github, "scan_git_commits_for_secrets", AsyncMock(return_value=None))
    uow = MagicMock()
    uow.session = AsyncMock()
    uow.session.scalar.return_value = _remote()
    uow.outbox = AsyncMock()
    goal = SimpleNamespace(
        id=uuid.uuid4(),
        project_id="demo",
        integration_branch="vuzol/goal",
        source_chat_id=None,
        source_thread_id=None,
    )

    result = await github.push_github_repo(
        uow,
        goal,  # type: ignore[arg-type]
        {"branch": "main"},
        repository=tmp_path,
        settings=GitHubPublisherSettings(enabled=True, owner="owner"),
    )

    assert result["branch"] == "main"
    assert result["commit"] == ("b" if integration_exists else "a") * 40
