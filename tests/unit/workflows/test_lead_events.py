"""A blocked sandbox step is not an open unknown effect the owner must look at."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.storage.models import Run, Step, Task
from vuzol.storage.types import IdempotencyClass, StepStatus, TaskStatus
from vuzol.telegram import attention
from vuzol.workflows import lead_events


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.anyio
@pytest.mark.parametrize(
    "step_type,capabilities,reason",
    [
        ("execute_code", ["code_edit", "project_shell"], "blocked"),
        ("publish_preview", [], "unknown_effects_open"),
        ("execute_code", ["network"], "unknown_effects_open"),
    ],
)
async def test_only_effects_outside_the_sandbox_raise_unknown_effects(
    monkeypatch, step_type, capabilities, reason
):
    task = Task(id=uuid.uuid4(), status=TaskStatus.BLOCKED, version=2)
    run = Run(workflow_type="fixed_executor")
    step = Step(
        step_type=step_type,
        status=StepStatus.BLOCKED,
        unknown_effects=True,
        idempotency_class=IdempotencyClass.UNKNOWN_EFFECTS_POSSIBLE,
        required_capabilities=capabilities,
    )
    link = SimpleNamespace(work_package_id=uuid.uuid4(), ordinal=1)
    package = SimpleNamespace(id=link.work_package_id, managed_goal_id=uuid.uuid4())
    goal = SimpleNamespace(id=package.managed_goal_id, lifecycle="active")
    session = AsyncMock()
    session.scalar.return_value = link
    session.get.side_effect = [package, goal]
    session.execute.return_value = MagicMock(__iter__=lambda _: iter([(run, step)]))
    sync = AsyncMock()
    monkeypatch.setattr(attention, "sync_attention", sync)
    monkeypatch.setattr(lead_events, "_superseded", AsyncMock(return_value=False))
    monkeypatch.setattr(lead_events, "_lead_takes_over", AsyncMock(return_value=True))
    monkeypatch.setattr(lead_events, "_enqueue", AsyncMock())
    monkeypatch.setattr("vuzol.leadership.service.task_stop_text", AsyncMock(return_value=None))

    await lead_events.publish_task_event(session, task)

    assert sync.await_args.args[2] == reason
    # A plain block is left to the lead; an unknown effect goes to the owner at once.
    assert sync.await_args.kwargs["announce"] is (reason == "unknown_effects_open")
