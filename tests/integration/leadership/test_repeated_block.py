"""A plan item blocked twice for one reason stops the lead and asks the owner once."""

import uuid

import pytest
from sqlalchemy import func, select
from tests.integration.leadership.planning_helpers import seed_plan
from tests.integration.leadership.test_managed_goal_flow import (
    OWNER,
    _enable,
    _factory,
    _session,
    _worker,
)
from tests.integration.leadership.test_owner_ux import runtime  # noqa: F401
from tests.integration.leadership.test_plan_revisions import approve_plan, plan_items, start

from vuzol.discussion.service import WorkPackageService
from vuzol.leadership.model import LeadDecision
from vuzol.leadership.persistence import ManagedGoal
from vuzol.storage.models import (
    Event,
    PlanRevision,
    Run,
    Step,
    Task,
    TransactionalOutbox,
    WorkPackage,
)
from vuzol.storage.types import DeliveryStatus, RunStatus, StepStatus, TaskStatus
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.workflows.dispatch import WorkflowDispatcher
from vuzol.workflows.lead_events import publish_task_event

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]
TOO_LARGE = "independent review partition diff has {} characters; maximum is 120000"


@pytest.fixture
def anyio_backend():
    return "asyncio"


class Idle:
    calls = 0

    async def decide(self, snapshot):
        self.calls += 1
        return LeadDecision()


class Bench:
    def __init__(self, factory, runtime, goal_id):  # noqa: F811
        self.factory, self.runtime, self.goal_id = factory, runtime, goal_id
        self.model = Idle()
        self.worker = _worker(factory, self.model)

    async def attempt(self, number):
        """A new revision only grows the plan, so its first, unfinished item runs again."""
        proposed = await seed_plan(self.factory, self.goal_id, {"plan": plan_items(number)})
        assert proposed.status == "applied", proposed
        await approve_plan(self.factory, self.goal_id)
        started = await start(self.factory, self.goal_id)
        assert started.status == "applied", started
        dispatcher = WorkflowDispatcher(self.runtime, self.factory, owner="block-dispatch")
        while await dispatcher.process_one():
            pass
        # The turn on the approval is the one that started the task; it is over.
        async with self.factory.begin() as session:
            for item in await session.scalars(
                select(TransactionalOutbox).where(
                    TransactionalOutbox.destination == "project_lead",
                    TransactionalOutbox.status == DeliveryStatus.PENDING,
                )
            ):
                item.status = DeliveryStatus.DELIVERED
        return uuid.UUID(started.result["task_id"])

    async def block(self, task_id, summary, category="independent_review_required"):
        async with self.factory.begin() as session:
            run = await session.scalar(select(Run).where(Run.task_id == task_id))
            step = await session.scalar(
                select(Step).where(Step.run_id == run.id).order_by(Step.ordinal.desc()).limit(1)
            )
            step.status, run.status = StepStatus.BLOCKED, RunStatus.BLOCKED
            step.failure_category, step.failure_summary = category, summary
            task = await session.get(Task, task_id)
            task.status = TaskStatus.BLOCKED
            task.version += 1
            await publish_task_event(session, task)
        before = self.model.calls
        for _ in range(6):
            await self.worker.process_one()
        return self.model.calls - before

    async def goal(self):
        async with self.factory() as session:
            return await session.get(ManagedGoal, self.goal_id)

    async def count(self, column, *where):
        async with self.factory() as session:
            return await session.scalar(select(func.count(column)).where(*where))

    async def questions(self):
        return await self.count(
            TransactionalOutbox.id,
            TransactionalOutbox.idempotency_key.like(f"lead:question:{self.goal_id}:%"),
        )

    async def stops(self):
        return await self.count(
            Event.id,
            Event.event_type == "managed_goal.continuation_blocked",
            Event.payload["reason"].astext == "repeated_block",
        )


async def _bench(factory, runtime):  # noqa: F811
    return Bench(factory, runtime, await _enable(factory, await _session(factory)))


async def test_second_identical_block_asks_the_owner_once(postgres_dsn, runtime):  # noqa: F811
    async with _factory(postgres_dsn) as factory:
        bench = await _bench(factory, runtime)
        # The first block is the lead's to solve; the size differs, the reason does not.
        assert await bench.block(await bench.attempt(1), TOO_LARGE.format(210_000)) >= 1
        assert await bench.stops() == 0
        second = await bench.attempt(2)
        asked = await bench.questions()
        assert await bench.block(second, TOO_LARGE.format(319_000)) == 0

        goal = await bench.goal()
        assert (goal.lifecycle, goal.waiting_reason) == ("waiting", "repeated_block")
        assert goal.wakeup_condition["kind"] == "owner"
        question = goal.wakeup_condition["question"]
        assert question.startswith("Один и тот же пункт снова остановился")
        assert "Пункт 1 из 2" in question
        assert (await bench.stops(), await bench.questions()) == (1, asked + 1)

        # The reconciler and later passes neither wake the lead nor repeat the message.
        for _ in range(4):
            await bench.worker.process_one()
        assert (await bench.stops(), await bench.questions()) == (1, asked + 1)
        alerts = [
            TransactionalOutbox.payload["role"].astext == "attention",
            TransactionalOutbox.payload["revision"].as_integer() == 1,
        ]
        repeated = TransactionalOutbox.payload["reason"].astext == "repeated_block"
        assert await bench.count(TransactionalOutbox.id, *alerts, repeated) == 1
        task_alert = TransactionalOutbox.payload["scope"].astext == f"task:{second}"
        assert await bench.count(TransactionalOutbox.id, *alerts, task_alert) == 0


async def test_a_different_reason_still_reaches_the_lead(postgres_dsn, runtime):  # noqa: F811
    async with _factory(postgres_dsn) as factory:
        bench = await _bench(factory, runtime)
        await bench.block(await bench.attempt(1), TOO_LARGE.format(210_000))
        calls = await bench.block(await bench.attempt(2), "tests failed", "validation_gate_failed")
        assert calls >= 1 and await bench.stops() == 0
        # Alternating between two known reasons is a loop too.
        assert await bench.block(await bench.attempt(3), TOO_LARGE.format(1)) == 0
        assert await bench.stops() == 1


async def test_an_owner_retry_that_blocks_again_goes_back_to_the_owner(
    postgres_dsn,
    runtime,  # noqa: F811
):
    async with _factory(postgres_dsn) as factory:
        bench = await _bench(factory, runtime)
        task_id = await bench.attempt(1)
        await bench.block(task_id, "Model is down", "provider_unavailable")
        async with factory() as session:
            goal = await session.get(ManagedGoal, bench.goal_id)
            package = await session.get(WorkPackage, goal.current_package_id)
            revision = await session.get(PlanRevision, package.head_revision_id)
        async with UnitOfWork(factory) as uow:
            await WorkPackageService(uow).retry_item(
                package_id=package.id,
                revision_number=revision.revision_number,
                h8=revision.content_hash[:8],
                expected_status_generation=package.version,
                user_id=OWNER,
            )
        assert await bench.block(task_id, "Model is down", "provider_unavailable") == 0
        assert (await bench.goal()).waiting_reason == "repeated_block"
        assert await bench.stops() == 1


async def test_a_redelivered_block_is_not_a_second_one(postgres_dsn, runtime):  # noqa: F811
    from vuzol.leadership.continuation import stop_repeated_block

    async with _factory(postgres_dsn) as factory:
        bench = await _bench(factory, runtime)
        task_id = await bench.attempt(1)
        await bench.block(task_id, "Model is down", "provider_unavailable")
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, bench.goal_id, with_for_update=True)
            task = await session.get(Task, task_id)
            assert not await stop_repeated_block(session, goal, task)
            # What the owner said since is new information: the count starts over.
            goal.constraints = {**goal.constraints, "owner_answer": {"version": 99}}
            task.version += 1
            assert not await stop_repeated_block(session, goal, task)
            task.version += 1
            assert await stop_repeated_block(session, goal, task)
