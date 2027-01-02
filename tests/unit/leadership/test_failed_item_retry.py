"""A failed plan item can be started again instead of trapping the goal on package_still_live."""

import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, create_autospec

import pytest

from vuzol.discussion import sequencer
from vuzol.discussion.domain import DomainError
from vuzol.discussion.sequencer import (
    MAX_LEAD_ITEM_RETRIES,
    SequenceResult,
    WorkPackageSequencer,
    lead_retryable_task,
)
from vuzol.leadership import batches
from vuzol.leadership.commands import LeadCommand
from vuzol.leadership.tasks import start_blocker, start_spec
from vuzol.storage.models import PlanRevision, ProjectDiscussionSession, Task, WorkPackage
from vuzol.storage.repositories.core import EventRepository
from vuzol.storage.repositories.delivery import OutboxRepository
from vuzol.storage.types import TaskStatus, WorkPackagePauseReason, WorkPackageStatus


@pytest.fixture
def anyio_backend():
    return "asyncio"


def _world(ordinal=1, *, retries=0, task_status=TaskStatus.FAILED, **package_changes):
    revision = PlanRevision(
        id=uuid.uuid4(), content_hash="a" * 64, immutable_body={"scope_revision": 1, "items": []}
    )
    task = Task(id=uuid.uuid4(), status=task_status, version=3)
    goal = SimpleNamespace(
        id=uuid.uuid4(),
        project_id="idiolect",
        constraints={},
        scope_revision=1,
        version=5,
        fence_epoch=2,
        lifecycle="active",
        waiting_reason=None,
    )
    values = {
        "id": uuid.uuid4(),
        "managed_goal_id": goal.id,
        "status": WorkPackageStatus.PAUSED,
        "pause_reason": WorkPackagePauseReason.ITEM_FAILED,
        "last_failure_task_id": task.id,
        "cursor_ordinal": ordinal,
        "head_revision_id": revision.id,
        "approved_revision_id": revision.id,
        "running_revision_id": revision.id,
        "version": 4,
        **package_changes,
    }
    package = WorkPackage(**values)
    goal.current_package_id = package.id
    rows = {WorkPackage: package, PlanRevision: revision, Task: task}

    async def scalar(statement):
        query = str(statement)
        if "count(" in query:
            return retries
        if query.startswith("SELECT materialization_links.id"):
            return uuid.uuid4()
        return None

    session = AsyncMock()
    session.get.side_effect = lambda model, key, **_: rows.get(model, goal)
    session.scalar.side_effect = scalar
    session.execute.return_value = MagicMock(first=MagicMock(return_value=None))
    uow = SimpleNamespace(session=session, work_packages=AsyncMock())
    uow.work_packages.get_package.return_value = package
    uow.work_packages.get_revision.return_value = revision
    return SimpleNamespace(
        goal=goal, package=package, revision=revision, task=task, session=session, uow=uow
    )


@pytest.fixture
def outside(monkeypatch):
    """Everything execute_batch asks that is not about the package's own state."""
    fakes = SimpleNamespace(
        busy=AsyncMock(return_value=None),
        attention=AsyncMock(),
        rematerialize=AsyncMock(),
    )
    monkeypatch.setattr(batches, "has_owner_mandate", lambda goal: True)
    monkeypatch.setattr(batches, "busy_project_task", fakes.busy)
    monkeypatch.setattr(batches, "package_has_unknown_effects", AsyncMock(return_value=False))
    monkeypatch.setattr(batches, "check_batch_limits", AsyncMock())
    monkeypatch.setattr(batches, "sync_attention", fakes.attention)
    monkeypatch.setattr(WorkPackageSequencer, "_rematerialize_failed", fakes.rematerialize)
    return fakes


async def _start_task(world):
    command = LeadCommand(
        name="start_task",
        project_id=world.goal.project_id,
        goal_id=world.goal.id,
        expected_version=world.goal.version,
        idempotency_key="retry",
        payload={"spec": await start_spec(world.session, world.goal, world.package)},
    )
    return await batches.execute_batch(
        world.uow,
        actor=SimpleNamespace(subject="agent:project-lead:idiolect"),
        goal=world.goal,
        delegation=SimpleNamespace(id=uuid.uuid4(), owner_user_id=7),
        command=command,
        repeat_limit=2,
    )


@pytest.mark.anyio
@pytest.mark.parametrize("ordinal", [1, 2])
async def test_start_task_after_a_failed_task_starts_a_fresh_attempt(outside, ordinal):
    world = _world(ordinal)
    new_task = uuid.uuid4()
    outside.rematerialize.return_value = SequenceResult(world.package.id, 5, new_task, ordinal)

    # The lead is offered the failed item itself, with no blocker.
    assert (await start_spec(world.session, world.goal, world.package))["ordinal"] == ordinal
    assert await start_blocker(world.session, world.goal, world.package) is None

    result = await _start_task(world)

    assert result["status"] == "applied"
    assert result["task_id"] == str(new_task)
    assert (world.goal.lifecycle, world.goal.waiting_reason) == ("active", None)
    assert outside.rematerialize.await_args.kwargs["actor_type"] == "agent"
    assert outside.attention.await_args.kwargs["scope"] == f"task:{world.task.id}"


@pytest.mark.anyio
async def test_the_retry_replaces_the_failed_task_on_the_same_plan_item(monkeypatch):
    world = _world()
    link = SimpleNamespace(
        task_id=world.task.id, ordinal=1, plan_revision_item_id=uuid.uuid4(), materialized_at=None
    )
    item = SimpleNamespace()
    discussion = SimpleNamespace(chat_id=1, message_thread_id=2)
    fresh = Task(id=uuid.uuid4(), task_draft={"task_summary": "again"}, version=1)
    world.session.scalar.side_effect = [
        world.goal.id,  # the goal lock
        uuid.uuid4(),  # the failed link
        0,  # no retries yet
        link,
        item,
    ]
    rows = {
        WorkPackage: world.package,
        Task: world.task,
        ProjectDiscussionSession: discussion,
    }
    world.session.get.side_effect = lambda model, key, **_: (
        fresh if key == fresh.id else rows.get(model, world.goal)
    )
    world.session.add = MagicMock()
    # Real signatures: a wrong keyword must fail here, not in the executor.
    world.uow.events = create_autospec(EventRepository, instance=True)
    world.uow.outbox = create_autospec(OutboxRepository, instance=True)
    world.uow.tasks = AsyncMock()
    world.uow.tasks.create.return_value = SimpleNamespace(id=fresh.id)
    draft = MagicMock()
    draft.model_dump.return_value = {"task_summary": "again"}
    monkeypatch.setattr(sequencer, "_task_draft", lambda *_: draft)
    monkeypatch.setattr(sequencer, "_original_text", lambda _: "again")
    monkeypatch.setattr(
        sequencer, "_resolve_materialization_source_turn", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(WorkPackageSequencer, "_projection", AsyncMock())

    result = await WorkPackageSequencer(world.uow).restart_failed_item(
        package_id=world.package.id, user_id=7, actor_id="agent:lead"
    )

    assert (result.task_id, link.task_id) == (fresh.id, fresh.id)
    assert (world.package.status, world.package.pause_reason) == (WorkPackageStatus.RUNNING, None)
    world.uow.outbox.enqueue.assert_awaited_once()
    event = world.uow.events.append.await_args.kwargs
    assert event["actor_type"] == "agent"
    assert event["payload"]["revision_id"] == str(world.revision.id)
    assert event["payload"]["previous_task_id"] == str(world.task.id)


@pytest.mark.anyio
async def test_another_unfinished_task_still_blocks_the_retry(outside):
    world = _world()
    outside.busy.return_value = Task(id=uuid.uuid4(), status=TaskStatus.EXECUTING)
    with pytest.raises(DomainError, match="project_task_running"):
        await _start_task(world)
    outside.rematerialize.assert_not_awaited()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "changes",
    [
        {"pause_reason": WorkPackagePauseReason.USER},
        {"pause_reason": WorkPackagePauseReason.ITEM_BLOCKED},
        {"task_status": TaskStatus.CANCELLED},
        {"retries": MAX_LEAD_ITEM_RETRIES},
        {"approved_revision_id": None},
        {"status": WorkPackageStatus.STOPPED},
    ],
)
async def test_other_pauses_and_spent_retries_stay_refused(changes):
    world = _world(**changes)
    assert await lead_retryable_task(world.session, world.package) is None


@pytest.mark.anyio
async def test_spent_retries_keep_the_refusal(outside):
    world = _world(retries=MAX_LEAD_ITEM_RETRIES, cursor_ordinal=1)
    # With no retry left the spec falls back to the first unfinished item.
    world.session.scalars.return_value = MagicMock(all=MagicMock(return_value=[]))
    assert (await start_blocker(world.session, world.goal, world.package))["reason"] == (
        "package_still_live"
    )
    with pytest.raises(DomainError, match="package_still_live"):
        await _start_task(world)
    outside.rematerialize.assert_not_awaited()
