"""Unknown external effects remain blocking; stopped sandbox work does not."""

import uuid
from unittest.mock import AsyncMock

import pytest

from vuzol.leadership.evidence import package_has_unknown_effects, unknown_effects_block_work
from vuzol.storage.models import Run, Step, Task
from vuzol.storage.types import IdempotencyClass, StepStatus, TaskStatus


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.mark.parametrize(
    "step_type",
    [
        "prepare_context",
        "plan",
        "prepare_worktree",
        "execute_code",
        "execute_agent",
        "validate",
        "review",
        "build_static",
    ],
)
@pytest.mark.parametrize("status", [TaskStatus.CANCELLED, TaskStatus.PAUSED, TaskStatus.COMPLETED])
@pytest.mark.parametrize("workflow", ["coding", "architecture", "fixed_executor"])
def test_only_stopped_confined_work_is_nonblocking(step_type, status, workflow):
    task = Task(status=status)
    run = Run(workflow_type=workflow)
    step = Step(
        step_type=step_type,
        unknown_effects=True,
        idempotency_class=IdempotencyClass.UNKNOWN_EFFECTS_POSSIBLE,
        required_capabilities=[],
    )
    assert unknown_effects_block_work(task, run, step) is (status is not TaskStatus.CANCELLED)
    assert step.unknown_effects


@pytest.mark.parametrize(
    "step_type",
    [
        "approval",
        "apply_result",
        "publish_preview",
        "publish_static",
        "ensure_capabilities",
        "ensure_dependencies",
        "deploy",
        "external_write",
        "future_step",
    ],
)
@pytest.mark.parametrize("idempotency", list(IdempotencyClass))
def test_external_and_unknown_step_types_fail_closed(step_type, idempotency):
    assert unknown_effects_block_work(
        Task(status=TaskStatus.CANCELLED),
        Run(workflow_type="coding"),
        Step(
            step_type=step_type,
            unknown_effects=True,
            idempotency_class=idempotency,
            required_capabilities=[],
        ),
    )


def test_external_capabilities_and_other_workflows_are_not_confined():
    step = Step(
        step_type="execute_code",
        unknown_effects=True,
        idempotency_class=IdempotencyClass.ISOLATED_RETRYABLE,
        required_capabilities=["network"],
    )
    task = Task(status=TaskStatus.CANCELLED)
    assert unknown_effects_block_work(task, Run(workflow_type="coding"), step)
    step.required_capabilities = []
    assert unknown_effects_block_work(task, Run(workflow_type="infrastructure"), step)


def _sandbox_step(status, **changes):
    values = {
        "step_type": "execute_code",
        "status": status,
        "unknown_effects": True,
        "idempotency_class": IdempotencyClass.UNKNOWN_EFFECTS_POSSIBLE,
        "required_capabilities": ["code_edit", "project_shell"],
        **changes,
    }
    return Step(**values)


@pytest.mark.anyio
@pytest.mark.parametrize("task_status", [TaskStatus.BLOCKED, TaskStatus.FAILED])
@pytest.mark.parametrize(
    "step,blocks",
    [
        (_sandbox_step(StepStatus.BLOCKED), False),
        (_sandbox_step(StepStatus.FAILED), False),
        (_sandbox_step(StepStatus.RUNNING), True),
        (_sandbox_step(StepStatus.LEASED), True),
        (_sandbox_step(StepStatus.BLOCKED, step_type="publish_static"), True),
        (_sandbox_step(StepStatus.BLOCKED, required_capabilities=["network"]), True),
    ],
)
async def test_lost_sandbox_lease_does_not_hold_the_package(task_status, step, blocks):
    session = AsyncMock()
    session.execute.return_value = [
        (Task(status=task_status), Run(workflow_type="fixed_executor"), step)
    ]
    assert await package_has_unknown_effects(session, uuid.uuid4()) is blocks
