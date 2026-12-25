"""The owner's one decision on a finished goal (live pilot 2026-10-25)."""

import subprocess

import pytest
from sqlalchemy import select
from tests.integration.leadership import test_managed_goal_flow as flow

from vuzol.leadership.acceptance import (
    REWORK_QUESTION,
    accept_goal,
    acceptance_ready,
    request_rework,
)
from vuzol.leadership.evidence import _current_head
from vuzol.leadership.persistence import ManagedGoal
from vuzol.leadership.telegram_commands import final_card_buttons
from vuzol.storage.models import TransactionalOutbox

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


@pytest.fixture
def anyio_backend():
    return "asyncio"


def _main(tmp_path):
    repository = tmp_path / "repositories" / flow.PROJECT
    return subprocess.run(
        ("git", "-C", str(repository), "rev-parse", "refs/heads/main"),
        capture_output=True,
        text=True,
        check=True,
    ).stdout.strip()


def _owner_commit(tmp_path):
    repository = tmp_path / "repositories" / flow.PROJECT
    (repository / "OTHER.txt").write_text("owner change\n")
    for argv in (("add", "OTHER.txt"), ("commit", "-m", "owner change")):
        subprocess.run(("git", "-C", str(repository), *argv), capture_output=True, check=True)


async def test_accepting_a_finished_goal_fast_forwards_main(postgres_dsn, tmp_path, monkeypatch):
    await flow.run_managed_goal_flow(postgres_dsn, tmp_path, monkeypatch)
    before = _main(tmp_path)
    async with flow._factory(postgres_dsn) as factory:
        async with factory.begin() as session:
            goal = await session.scalar(select(ManagedGoal).with_for_update())
            assert goal.lifecycle == "completed"
            assert await acceptance_ready(session, goal)
            labels = [label for row in final_card_buttons(goal, ready=True) for label, _ in row]
            assert labels == ["✅ Принять — влить в main", "✏️ Доработать"]
            head = await _current_head(session, goal, check_live_head=True)
            assert head is not None and head != before
            assert await accept_goal(session, goal, user_id=goal.owner_user_id + 1) == (
                "goal_not_available"
            )
            assert await accept_goal(session, goal, user_id=goal.owner_user_id) == "accepted"
        assert _main(tmp_path) == head
        async with factory.begin() as session:
            goal = await session.scalar(select(ManagedGoal).with_for_update())
            assert goal.constraints["owner_acceptance"]["commit"] == head
            assert not await acceptance_ready(session, goal)
            # A second press changes nothing.
            assert await accept_goal(session, goal, user_id=goal.owner_user_id) == "accepted"
            assert await request_rework(session, goal, user_id=goal.owner_user_id) == (
                "goal_not_finished"
            )
            from vuzol.leadership.retrospective import DESTINATION, enqueue_retrospective

            await enqueue_retrospective(session, goal, outcome="accepted")
            jobs = list(
                await session.scalars(
                    select(TransactionalOutbox).where(
                        TransactionalOutbox.destination == DESTINATION
                    )
                )
            )
            assert len(jobs) == 1 and jobs[0].linked_entity_id == goal.id


async def test_a_moved_main_is_never_overwritten(postgres_dsn, tmp_path, monkeypatch):
    await flow.run_managed_goal_flow(postgres_dsn, tmp_path, monkeypatch)
    _owner_commit(tmp_path)
    moved = _main(tmp_path)
    async with flow._factory(postgres_dsn) as factory, factory.begin() as session:
        goal = await session.scalar(select(ManagedGoal).with_for_update())
        assert await accept_goal(session, goal, user_id=goal.owner_user_id) == "target_moved"
        assert "owner_acceptance" not in goal.constraints
    assert _main(tmp_path) == moved


async def test_rework_reopens_the_goal_with_one_question(postgres_dsn, tmp_path, monkeypatch):
    from tests.integration.leadership.test_task_control import command

    await flow.run_managed_goal_flow(postgres_dsn, tmp_path, monkeypatch)
    async with flow._factory(postgres_dsn) as factory:
        async with factory.begin() as session:
            goal = await session.scalar(select(ManagedGoal).with_for_update())
            assert await request_rework(session, goal, user_id=goal.owner_user_id) == (
                "rework_requested"
            )
            assert goal.lifecycle == "waiting" and goal.waiting_reason == "owner"
            assert goal.wakeup_condition["question"] == REWORK_QUESTION
            question = await session.scalar(
                select(TransactionalOutbox.id).where(
                    TransactionalOutbox.idempotency_key.like(f"%lead:question:{goal.id}:%")
                )
            )
            assert question is not None
            goal.lifecycle, goal.waiting_reason, goal.wakeup_condition = "active", None, None
            goal_id, version = goal.id, goal.version
        # The same reviewed head cannot close the reopened goal.
        del version
        refused = await command(factory, goal_id, "propose_completion", {})
        assert refused.reason == "rework_pending"


async def test_the_final_card_carries_the_decision_buttons(postgres_dsn, tmp_path, monkeypatch):
    from vuzol.leadership.service import enqueue_goal_status
    from vuzol.leadership.telegram_commands import apply_goal_button
    from vuzol.storage.models import TelegramMessageLink
    from vuzol.telegram.domain import ControlUpdate, IngressStatus

    await flow.run_managed_goal_flow(postgres_dsn, tmp_path, monkeypatch)
    async with flow._factory(postgres_dsn) as factory:
        async with factory.begin() as session:
            goal = await session.scalar(select(ManagedGoal).with_for_update())
            await enqueue_goal_status(session, goal)
            card = await session.scalar(
                select(TransactionalOutbox).where(
                    TransactionalOutbox.payload["projection_role"].astext == f"lf:{goal.id.hex}"
                )
            )
            assert card is not None
            assert "Независимая проверка подтвердила результат." in card.payload["html"]
            data = [data for row in card.payload["callback_buttons"] for _, data in row]
            assert data == [f"v1:lg:{goal.version}:accept", f"v1:lg:{goal.version}:rework"]
            session.add(
                TelegramMessageLink(
                    chat_id=flow.CHAT,
                    message_thread_id=flow.THREAD,
                    message_id=900,
                    message_role=f"lf:{goal.id.hex}",
                    projection_revision=goal.version,
                )
            )
            version = goal.version
        update = ControlUpdate(
            bot_id="main",
            update_id=1,
            callback_query_id="accept-1",
            chat_id=flow.CHAT,
            user_id=flow.OWNER,
            message_thread_id=flow.THREAD,
            message_id=900,
            action_kind="lead_accept",
            goal_version=version,
        )
        runtime = flow._runtime(tmp_path, tmp_path / "repositories" / flow.PROJECT, lead=True)
        result = await apply_goal_button(
            session_factory=factory,
            settings=runtime.settings,
            project_id=flow.PROJECT,
            update=update,
        )
        assert result.status is IngressStatus.HANDLED and result.reason == "goal_accept_queued"
        # Ingress has no git: the host applier performs the merge.
        from vuzol.cli.applier import ApplierChain
        from vuzol.leadership.acceptance import GoalAcceptanceConsumer

        consumer = GoalAcceptanceConsumer(factory, owner="test-applier")
        assert await consumer.process_one()
        assert not await consumer.process_one()
        assert ApplierChain is not None
        async with factory() as session:
            goal = await session.scalar(select(ManagedGoal))
            assert _main(tmp_path) == goal.constraints["owner_acceptance"]["commit"]
            accepted_card = await session.scalar(
                select(TransactionalOutbox)
                .where(TransactionalOutbox.payload["projection_role"].astext == f"lf:{goal.id.hex}")
                .order_by(TransactionalOutbox.created_at.desc())
                .limit(1)
            )
            assert "ПРИНЯТО" in accepted_card.payload["html"]
            assert not accepted_card.payload.get("callback_buttons")
        again = await apply_goal_button(
            session_factory=factory,
            settings=runtime.settings,
            project_id=flow.PROJECT,
            update=update.model_copy(update={"callback_query_id": "accept-2"}),
        )
        assert again.status is IngressStatus.DUPLICATE


async def test_closing_a_goal_keeps_its_accepted_work_in_main(postgres_dsn, tmp_path, monkeypatch):
    """Live 2026-11-03: «закрой цель» cancelled a goal and its reviewed README never
    reached main; closing now merges, only «отмени» discards."""
    import uuid

    from tests.integration.leadership.test_task_control import command

    from vuzol.leadership.acceptance import GoalAcceptanceConsumer
    from vuzol.leadership.actor import Actor
    from vuzol.leadership.commands import LeadCommand
    from vuzol.workflows.application import Principal

    await flow.run_managed_goal_flow(postgres_dsn, tmp_path, monkeypatch)
    before = _main(tmp_path)
    async with flow._factory(postgres_dsn) as factory:
        async with factory.begin() as session:
            goal = await session.scalar(select(ManagedGoal).with_for_update())
            head = await _current_head(session, goal, check_live_head=True)
            # As live: the work is on the goal branch, the goal itself never finished.
            goal.lifecycle, goal.waiting_reason = "waiting", "evidence_not_recorded"
            goal_id, owner = goal.id, goal.owner_user_id
        refused = await command(factory, goal_id, "close_goal", {}, reason="сам решил")
        assert refused.reason == "owner_request_required"
        async with factory() as session:
            version = (await session.get(ManagedGoal, goal_id)).version
        closed = await flow._lead_service(factory).apply(
            Actor.from_principal(Principal(owner, "telegram")),
            LeadCommand(
                name="close_goal",
                project_id=flow.PROJECT,
                goal_id=goal_id,
                expected_version=version,
                idempotency_key=str(uuid.uuid4()),
                payload={},
                reason="закрой цель",
            ),
        )
        assert closed.status == "applied", closed.reason
        assert _main(tmp_path) == before
        consumer = GoalAcceptanceConsumer(
            factory,
            owner="test",
            repositories={flow.PROJECT: tmp_path / "repositories" / flow.PROJECT},
        )
        assert await consumer.process_one()
        assert _main(tmp_path) == head
        async with factory() as session:
            goal = await session.get(ManagedGoal, goal_id)
            assert goal.lifecycle == "cancelled" and goal.waiting_reason == "closed_by_owner"
            assert goal.constraints["owner_acceptance"]["commit"] == head
            notice = await session.scalar(
                select(TransactionalOutbox).where(
                    TransactionalOutbox.idempotency_key.like("%lead:close-notice:%")
                )
            )
            assert "влита в main" in notice.payload["html"]


@pytest.mark.parametrize("apply_fails", [False, True])
async def test_close_waits_for_the_result_accepted_in_the_same_turn(
    postgres_dsn, tmp_path, apply_fails
):
    """Live 2026-11-23: accept_result + close_goal cancelled the queued apply."""
    import uuid

    from tests.integration.leadership.planning_helpers import seed_plan
    from tests.integration.leadership.test_lead_surface import owner_message
    from tests.integration.leadership.test_plan_revisions import approve_plan, start
    from tests.integration.leadership.test_task_control import command

    from vuzol.discussion.sequencer import WorkPackageSequenceConsumer
    from vuzol.execution.git import LocalGit
    from vuzol.execution.worktrees import WorktreeService
    from vuzol.leadership.acceptance import GoalAcceptanceConsumer
    from vuzol.leadership.actor import server_agent_principal
    from vuzol.leadership.commands import LeadCommand
    from vuzol.leadership.model import LeadCommandDraft, LeadDecision
    from vuzol.leadership.persistence import LeadershipCommandReceipt
    from vuzol.leadership.tasks import task_context
    from vuzol.storage.models import Run, Step, Task
    from vuzol.storage.types import DeliveryStatus, StepStatus, TaskStatus
    from vuzol.workflows.dispatch import WorkflowDispatcher
    from vuzol.workflows.transitions import transition_step, transition_task

    repository = tmp_path / "repositories" / flow.PROJECT
    base = flow._git_init(repository)
    runtime = flow._runtime(tmp_path, repository, lead=True)
    git = LocalGit()
    async with flow._factory(postgres_dsn) as factory:
        goal_id = await flow._enable(factory, await flow._session(factory))
        plan = flow._plan("Two items", "First marker", ["marker-a"], "MARKER.txt")
        second = flow._plan("Second", "Second marker", ["requested-outcome"], "SECOND.txt")
        plan["items"].append({**second["items"][0], "local_id": "second", "dependencies": ["work"]})
        assert (await seed_plan(factory, goal_id, {"plan": plan})).status == "applied"
        assert (await approve_plan(factory, goal_id)).code == "applied"
        assert (await start(factory, goal_id)).status == "applied"
        background = (
            WorkflowDispatcher(runtime, factory, owner="dispatch"),
            *flow._workflow_workers(
                runtime,
                factory,
                git,
                WorktreeService(runtime.settings.worktree_root, git, retention_days=1),
            ),
            WorkPackageSequenceConsumer(runtime.settings, factory, owner="sequence", enabled=True),
        )
        await flow._drain(background)
        await flow.accept_current_result(factory)
        await flow._drain(background)
        assert (await start(factory, goal_id)).status == "applied"
        await flow._drain(background)
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            tasks = (await task_context(session, goal))["tasks"]
            spec = next(t["accept_spec"] for t in tasks if t["status"] == "waiting_approval")
            branch = goal.integration_branch
            first_head = await git.resolve_commit(repository, branch)
            for item in await session.scalars(select(TransactionalOutbox)):
                item.status = DeliveryStatus.DELIVERED
        event = await owner_message(factory, tmp_path, text="прими и закрой")

        class AcceptAndClose:
            calls = 0

            async def decide(self, snapshot):
                self.calls += 1
                assert self.calls == 1, "pending close must not invoke the lead again"
                return LeadDecision(
                    reply="Вторую часть приняла, закрываю.",
                    commands=(
                        LeadCommandDraft(name="accept_result", payload=spec),
                        LeadCommandDraft(name="close_goal", payload={}, reason="прими и закрой"),
                    ),
                )

        model = AcceptAndClose()
        worker = flow._worker(factory, model)
        assert await worker.process_one()
        task_id = uuid.UUID(spec["task_id"])
        async with factory() as session:
            goal = await session.get(ManagedGoal, goal_id)
            task = await session.get(Task, task_id)
            step = await session.scalar(
                select(Step)
                .join(Run, Run.id == Step.run_id)
                .where(
                    Run.task_id == task_id,
                    Step.step_type == "approval",
                    Step.payload["requested_action"].astext == "apply_result",
                )
            )
            assert step.status is StepStatus.QUEUED
            assert task.status is TaskStatus.EXECUTING
            assert goal.lifecycle == "waiting"
            assert goal.constraints.get("pending_close")
            assert not await session.scalar(
                select(TransactionalOutbox.id).where(
                    TransactionalOutbox.operation_type == "close_goal"
                )
            )
            card = await session.scalar(
                select(TransactionalOutbox)
                .where(TransactionalOutbox.payload["projection_role"].astext == f"ls:{goal.id.hex}")
                .order_by(TransactionalOutbox.created_at.desc())
                .limit(1)
            )
            assert "Закрываю после вливания принятой работы" in card.payload["html"]
            assert "НУЖНО РЕШЕНИЕ" not in card.payload["html"]
            assert not await session.scalar(
                select(TransactionalOutbox.id).where(
                    TransactionalOutbox.payload["role"].astext == "attention",
                    TransactionalOutbox.payload["reason"].astext == "pending_close",
                )
            )
            step_id = step.id
            receipt = await session.scalar(
                select(LeadershipCommandReceipt).where(
                    LeadershipCommandReceipt.command_name == "close_goal"
                )
            )
            close_command = LeadCommand(
                name="close_goal",
                project_id=flow.PROJECT,
                goal_id=goal_id,
                expected_version=receipt.expected_version,
                idempotency_key=receipt.idempotency_key,
                payload=receipt.payload,
                reason="прими и закрой",
            )
        replay = await flow._lead_service(factory).apply_agent(
            server_agent_principal(flow.PROJECT), "worker", close_command
        )
        assert replay.status == "duplicate"
        async with factory.begin() as session:
            redelivery = await session.get(TransactionalOutbox, event.id)
            redelivery.status = DeliveryStatus.PENDING
        assert await worker.process_one()
        assert (
            await command(factory, goal_id, "request_permission", {"question": "Что дальше?"})
        ).status != "applied"
        assert (await start(factory, goal_id)).status != "applied"
        assert _main(tmp_path) == base
        if apply_fails:
            async with factory.begin() as session:
                step = await session.get(Step, step_id)
                await transition_step(session, step, StepStatus.LEASED, actor_type="test")
                await transition_step(session, step, StepStatus.RUNNING, actor_type="test")
                await transition_step(session, step, StepStatus.FAILED, actor_type="test")
                task = await session.get(Task, task_id)
                await transition_task(session, task, TaskStatus.FAILED, actor_type="test")
        else:
            await flow._drain(background)

        worker = flow._worker(factory, model, owner="restarted")
        if apply_fails:
            # Recover even if terminal wakeups were lost and finalization rolled back.
            async with factory.begin() as session:
                for item in await session.scalars(
                    select(TransactionalOutbox).where(
                        TransactionalOutbox.destination == "project_lead"
                    )
                ):
                    item.status = DeliveryStatus.DELIVERED
            with pytest.raises(RuntimeError, match="crash"):
                async with factory.begin() as session:
                    await worker._reconcile(session)
                    raise RuntimeError("crash before commit")
            async with factory() as session:
                assert (await session.get(ManagedGoal, goal_id)).constraints.get("pending_close")
        for _ in range(10):
            if not await worker.process_one():
                break
        async with factory() as session:
            goal = await session.get(ManagedGoal, goal_id)
            assert (goal.lifecycle, goal.waiting_reason) == ("cancelled", "closed_by_owner")
            assert not goal.constraints.get("pending_close")
            jobs = list(
                await session.scalars(
                    select(TransactionalOutbox).where(
                        TransactionalOutbox.operation_type == "close_goal"
                    )
                )
            )
            assert len(jobs) == 1
            assert not await session.scalar(
                select(TransactionalOutbox.id).where(
                    TransactionalOutbox.idempotency_key.like("%lead:question:%")
                )
            )
        consumer = GoalAcceptanceConsumer(
            factory, owner="test", repositories={flow.PROJECT: repository}
        )
        assert await consumer.process_one()
        assert not await consumer.process_one()
        assert _main(tmp_path) == (first_head if apply_fails else spec["result_commit"])
        async with factory() as session:
            notice = await session.scalar(
                select(TransactionalOutbox).where(
                    TransactionalOutbox.idempotency_key.like("%lead:close-notice:%")
                )
            )
            if apply_fails:
                assert "Последний принятый результат не попал" in notice.payload["html"]
        assert model.calls == 1
