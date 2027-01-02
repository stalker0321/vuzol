"""One poll chain per pushed commit and one lead wakeup per CI run result."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.cli import github_publisher
from vuzol.config.settings import GitHubPublisherSettings
from vuzol.leadership.github import check_github_ci
from vuzol.ops.github_publisher import ActionsSyncResult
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
