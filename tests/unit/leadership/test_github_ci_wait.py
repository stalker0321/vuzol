"""GitHub CI in flight holds the lead; a finished run lifts a no-progress stop."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest

from vuzol.leadership import continuation, planning, service, tasks
from vuzol.leadership.actor import Actor, server_agent_principal
from vuzol.leadership.commands import LeadCommand, LeadCommandName
from vuzol.telegram import attention


class _OutboxSession:
    """Answers the outbox lookups of `continue_if_idle` by destination."""

    def __init__(self, publishing: uuid.UUID | None) -> None:
        self.publishing = publishing
        self.publish_params: list[Any] = []

    async def scalar(self, statement: Any) -> uuid.UUID | None:
        params = list(statement.compile().params.values())
        if "github_publish" in params:
            self.publish_params = params
            return self.publishing
        return None


def _idle_goal() -> Any:
    return SimpleNamespace(
        id=uuid.uuid4(),
        lifecycle="active",
        wakeup_condition=None,
        current_package_id=None,
        scope_revision=1,
        version=1,
        constraints={},
    )


@pytest.mark.anyio
@pytest.mark.parametrize("publishing", (uuid.uuid4(), None))
async def test_continuation_waits_for_open_github_publish_work(
    monkeypatch: pytest.MonkeyPatch, publishing: uuid.UUID | None
) -> None:
    enqueue = AsyncMock()
    monkeypatch.setattr(continuation, "goal_has_active_run", AsyncMock(return_value=False))
    monkeypatch.setattr(tasks, "proof_underway", AsyncMock(return_value=False))
    monkeypatch.setattr(continuation, "enqueue_goal_wakeup", enqueue)
    session = _OutboxSession(publishing)
    goal = _idle_goal()

    await continuation.continue_if_idle(session, goal, repeat_limit=3)  # type: ignore[arg-type]

    assert enqueue.await_count == (0 if publishing else 1)
    # Waiting on CI is not a turn without progress.
    assert ("continuation" in goal.constraints) is (publishing is None)
    assert str(goal.id) in session.publish_params
    assert goal.id in session.publish_params


def _context(*, waiting_reason: str, wakeup_kind: str, name: str = "request_plan") -> Any:
    wakeup_id = uuid.uuid4()
    source = SimpleNamespace(payload={"wakeup_kind": wakeup_kind})
    goal = SimpleNamespace(
        id=uuid.uuid4(),
        lifecycle="waiting",
        waiting_reason=waiting_reason,
        wakeup_condition={"kind": "owner"},
        constraints={"continuation": {"count": 4}},
        version=1,
        fence_epoch=1,
    )
    command = LeadCommand(
        name=name,
        project_id="demo",
        idempotency_key="k",
        payload={},
        goal_id=goal.id,
        expected_version=1,
        reason="CI finished",
    )
    return cast(
        service._CommandContext,
        SimpleNamespace(
            uow=SimpleNamespace(),
            session=SimpleNamespace(get=AsyncMock(return_value=source)),
            actor=Actor.agent(server_agent_principal("demo"), "worker"),
            name=LeadCommandName(name),
            command=command,
            goal=goal,
            delegation=SimpleNamespace(),
            claim=SimpleNamespace(wakeup_id=wakeup_id),
        ),
    )


@pytest.mark.anyio
@pytest.mark.parametrize("name", ("request_plan", "revise_plan"))
async def test_ci_result_admits_planning_after_no_progress_stop(name: str) -> None:
    ctx = _context(
        waiting_reason="continuation_without_progress",
        wakeup_kind="github_ci_finished",
        name=name,
    )

    assert await service._work_admission_gate(ctx) is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("waiting_reason", "wakeup_kind", "name"),
    (
        ("repeated_block", "github_ci_finished", "request_plan"),
        ("continuation_without_progress", "github_publish_finished", "request_plan"),
        ("continuation_without_progress", "github_ci_finished", "start_task"),
    ),
)
async def test_ci_result_lifts_no_other_wait(
    waiting_reason: str, wakeup_kind: str, name: str
) -> None:
    ctx = _context(waiting_reason=waiting_reason, wakeup_kind=wakeup_kind, name=name)

    denied = await service._work_admission_gate(ctx)

    assert denied is not None and denied.reason == "goal_waiting"


@pytest.mark.anyio
async def test_planning_on_ci_result_clears_the_no_progress_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(planning, "queue_request", AsyncMock(return_value={}))
    monkeypatch.setattr(attention, "sync_goal_attention", AsyncMock())
    monkeypatch.setattr(service, "enqueue_goal_status", AsyncMock())
    monkeypatch.setattr("vuzol.leadership.persistence.has_owner_mandate", lambda _goal: True)
    ctx = _context(waiting_reason="continuation_without_progress", wakeup_kind="github_ci_finished")

    await service.LeadershipCommandService._plan(cast(Any, SimpleNamespace()), ctx)

    assert ctx.goal.lifecycle == "active"
    assert ctx.goal.waiting_reason is None
    assert ctx.goal.wakeup_condition is None
    assert "continuation" not in ctx.goal.constraints
    assert ctx.goal.version == 2
