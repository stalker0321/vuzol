"""Regressions for the week of 2026-12-17: lost turns and refused lead commands."""

import asyncio
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncConnection
from tests.integration.leadership.test_lead_review_regressions import StartModel
from tests.integration.leadership.test_managed_goal_flow import (
    OWNER,
    PROJECT,
    _enable,
    _factory,
    _lead_service,
    _session,
    _worker,
)
from tests.integration.leadership.test_task_control import command
from tests.integration.leadership.test_turn_sandbox_transport import FakeRuntime, configuration
from tests.integration.storage.helpers import seed_task_run_step

from vuzol.execution.turn_transport import TurnSandboxTransport
from vuzol.leadership.commands import LeadCommand
from vuzol.leadership.composition import build_project_lead_worker
from vuzol.leadership.model import LeadDecision
from vuzol.leadership.persistence import LeadershipInference, LeadershipTurn, ManagedGoal
from vuzol.leadership.tasks import task_context
from vuzol.leadership.wakeups import enqueue_goal_wakeup
from vuzol.leadership.worker import ProjectLeadWorker
from vuzol.providers.pi import PiCliAdapter
from vuzol.storage.leasing import claim_outbox_item
from vuzol.storage.models import (
    Approval,
    MaterializationLink,
    Run,
    Step,
    Task,
    TransactionalOutbox,
    WorkPackage,
)
from vuzol.storage.types import (
    ApprovalStatus,
    DeliveryStatus,
    IdempotencyClass,
    StepStatus,
    TaskStatus,
    WorkPackageStatus,
)
from vuzol.workflows.application import Principal

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


@pytest.fixture
def anyio_backend():
    return "asyncio"


class Counting:
    def __init__(self):
        self.calls = 0

    async def decide(self, snapshot):
        self.calls += 1
        return LeadDecision()


async def wake(factory, goal_id, key, kind="continuation"):
    async with factory.begin() as session:
        await enqueue_goal_wakeup(
            session, goal_id=goal_id, idempotency_key=key, package_id=None, kind=kind
        )


async def wakeup(factory, key):
    async with factory() as session:
        return await session.scalar(
            select(TransactionalOutbox).where(TransactionalOutbox.idempotency_key == key)
        )


async def running_task(factory):
    goal_id = await _enable(factory, await _session(factory))
    await _worker(factory, StartModel()).process_one()
    await _worker(factory, StartModel()).process_one()
    async with factory() as session:
        assert (await session.scalar(select(WorkPackage))).status is WorkPackageStatus.RUNNING
    return goal_id


async def test_answer_survives_the_guard_being_cancelled_inside_its_query(
    postgres_dsn, tmp_path, monkeypatch
):
    # 7 of the 9 lost "unknown" calls: the model process had exited 0, but cancelling the
    # ownership guard mid-query killed the connection holding the advisory lock.
    configured, settings, registries = configuration(tmp_path)
    probing = asyncio.Event()
    execute = AsyncConnection.execute

    async def slow_probe(self, statement, *args, **kwargs):
        if str(statement) == "SELECT 1":
            probing.set()
            statement = text("SELECT pg_sleep(0.3)")
        return await execute(self, statement, *args, **kwargs)

    monkeypatch.setattr(AsyncConnection, "execute", slow_probe)

    class FinishesMidProbe(FakeRuntime):
        async def run(self, envelope, cancellation):
            result = await super().run(envelope, cancellation)
            probing.clear()
            await probing.wait()
            await asyncio.sleep(0.05)
            return result

    async with _factory(postgres_dsn) as factory:
        await _enable(factory, await _session(factory))
        runtime = FinishesMidProbe(factory)
        worker = build_project_lead_worker(
            factory,
            settings=settings,
            profiles=registries.profiles,
            owner="guard-race",
            adapter=PiCliAdapter(TurnSandboxTransport(runtime, factory, settings, registries)),
        )
        assert await worker.process_one()
        async with factory() as session:
            phase = await session.scalar(select(LeadershipInference))
            turn = await session.scalar(select(LeadershipTurn))
            assert phase.state == "received" and phase.result["status"] == "succeeded"
            assert turn.status == "applied"
        assert configured.id == phase.profile_id


async def test_a_second_lane_leaves_the_wakeup_of_a_goal_with_a_live_turn(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        started, release = asyncio.Event(), asyncio.Event()

        class Slow:
            async def decide(self, snapshot):
                started.set()
                await release.wait()
                return LeadDecision()

        other = Counting()
        first = ProjectLeadWorker(factory, owner="lane-1", model=Slow(), enabled=lambda: True)
        second = ProjectLeadWorker(factory, owner="lane-2", model=other, enabled=lambda: True)
        live = asyncio.create_task(first.process_one())
        await asyncio.wait_for(started.wait(), 10)
        await wake(factory, goal_id, "late", kind="resume")
        for _ in range(5):
            assert not await second.process_one()
        late = await wakeup(factory, "late")
        # Live: this counter reached 17779 for one wakeup.
        assert late.lease_generation == 0 and late.status is DeliveryStatus.PENDING
        assert other.calls == 0
        release.set()
        assert await live
        async with factory() as session:
            turns = list(await session.scalars(select(LeadershipTurn)))
            assert [turn.status for turn in turns] == ["applied"]
        assert await second.process_one()  # nothing holds the goal: claimed at once
        assert (await wakeup(factory, "late")).status is DeliveryStatus.DELIVERED


async def test_an_expired_foreign_lease_does_not_hide_the_goal(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            goal.lease_owner = "crashed"
            goal.lease_until = datetime.now(UTC) - timedelta(seconds=1)
        model = Counting()
        worker = ProjectLeadWorker(factory, owner="lane-2", model=model, enabled=lambda: True)
        assert await worker.process_one()
        assert model.calls == 1


@pytest.mark.parametrize(
    ("reason", "waits"),
    [("lead_lease_held", True), ("lead_event_order", True), ("lead_lease_lost", False)],
)
async def test_waiting_for_another_turn_backs_off(postgres_dsn, reason, waits):
    async with _factory(postgres_dsn) as factory:
        await _enable(factory, await _session(factory))
        worker = ProjectLeadWorker(factory, owner="lane", model=Counting(), enabled=lambda: True)

        async def claim():
            async with factory.begin() as session:
                return await claim_outbox_item(
                    session,
                    owner="lane",
                    lease_seconds=30,
                    allowed_destinations=frozenset({"project_lead"}),
                )

        token = await claim()
        await worker._defer(token, reason)
        assert (await claim() is None) is waits


@pytest.mark.parametrize(("kind", "decides"), [("continuation", False), ("resume", True)])
async def test_a_progress_wakeup_during_the_next_task_asks_no_model(postgres_dsn, kind, decides):
    async with _factory(postgres_dsn) as factory:
        goal_id = await running_task(factory)
        await wake(factory, goal_id, "stale", kind=kind)
        model = Counting()
        worker = ProjectLeadWorker(factory, owner="lead-test", model=model, enabled=lambda: True)
        for _ in range(5):
            await worker.process_one()
        assert (await wakeup(factory, "stale")).status is DeliveryStatus.DELIVERED
        assert model.calls == (1 if decides else 0)
        if not decides:
            async with factory() as session:
                assert (await session.get(ManagedGoal, goal_id)).lifecycle == "active"


async def test_the_lead_sees_a_spec_only_when_the_command_would_work(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await running_task(factory)
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            task = await session.scalar(select(Task))
            running = await task_context(session, goal)
            assert running["start_spec"] is None
            assert running["start_blocked"]["reason"] == "project_task_running"
            assert running["start_blocked"]["task_id"] == str(task.id)
            assert "accept_spec" not in running["tasks"][0]
            task.status = TaskStatus.WAITING_APPROVAL
            await session.flush()
            assert "accept_spec" in (await task_context(session, goal))["tasks"][0]
            # Live 2026-12-18: the item failed, the plan paused, its spec was still offered.
            task.status = TaskStatus.FAILED
            (
                await session.get(WorkPackage, goal.current_package_id)
            ).status = WorkPackageStatus.PAUSED
            await session.flush()
            paused = await task_context(session, goal)
            assert paused["start_spec"] is None and "accept_spec" not in paused["tasks"][0]
            assert paused["start_blocked"] == {
                "reason": "package_still_live",
                "package_status": "paused",
            }


async def test_a_task_outside_the_plan_keeps_the_refusal_that_tells_the_owner(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await running_task(factory)
        foreign, _, _ = await seed_task_run_step(factory)
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            own = await session.scalar(select(MaterializationLink))
            (await session.get(Task, own.task_id)).status = TaskStatus.FAILED
            (await session.get(Task, foreign.id)).project_id = PROJECT
            await session.flush()
            context = await task_context(session, goal)
            assert context["start_spec"] is not None and "start_blocked" not in context


@pytest.mark.parametrize("approved", [True, False])
async def test_accepting_what_the_owner_just_approved_is_done_not_refused(postgres_dsn, approved):
    async with _factory(postgres_dsn) as factory:
        goal_id = await running_task(factory)
        _, run_id, record = await seed_task_run_step(
            factory,
            step_status=StepStatus.COMPLETED,
            step_type="approval",
            idempotency_class=IdempotencyClass.UNKNOWN_EFFECTS_POSSIBLE,
        )
        async with factory.begin() as session:
            link = await session.scalar(select(MaterializationLink))
            (await session.get(Run, run_id)).task_id = link.task_id
            step = await session.get(Step, record.id)
            step.payload = {**step.payload, "requested_action": "apply_result"}
            (await session.get(Task, link.task_id)).status = TaskStatus.COMPLETED
            approval = Approval(
                step_id=step.id,
                requested_action="apply_result",
                action_envelope_hash="0" * 64,
                normalized_target="branch",
                human_summary="apply",
                token_hash="1" * 64,
                status=ApprovalStatus.APPROVED if approved else ApprovalStatus.PENDING,
                expires_at=datetime.now(UTC) + timedelta(hours=1),
            )
            session.add(approval)
            await session.flush()
            task_id, approval_id = str(link.task_id), str(approval.id)
        result = await command(factory, goal_id, "accept_result", {"task_id": task_id})
        if approved:
            assert result.status == "applied"
            assert result.result["already_accepted"] and result.result["approval_id"] == approval_id
        else:
            assert result.reason == "result_not_ready"


async def test_a_second_tap_on_an_answered_question_is_a_duplicate(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        asked = await command(
            factory, goal_id, "request_permission", {"question": "Продолжить?", "options": ["Да"]}
        )
        assert asked.status == "waiting"

        async def tap(key, answer="Да"):
            async with factory() as session:
                version = (await session.get(ManagedGoal, goal_id)).version
            return await _lead_service(factory).apply_human(
                Principal(OWNER, "telegram"),
                LeadCommand(
                    name="answer_permission",
                    project_id=PROJECT,
                    goal_id=goal_id,
                    expected_version=version,
                    idempotency_key=key,
                    payload={"answer": answer, "question_version": asked.version},
                ),
            )

        first = await tap("tap-1")
        assert first.status == "applied"
        second = await tap("tap-2")
        assert second.status == "duplicate" and second.version == first.version
        # A different late answer changes nothing and must not look accepted.
        other = await tap("tap-3", "Нет")
        assert (other.status, other.reason) == ("denied", "question_closed")
        async with factory() as session:
            goal = await session.get(ManagedGoal, goal_id)
            assert goal.constraints["owner_answer"]["answer"] == "Да"
