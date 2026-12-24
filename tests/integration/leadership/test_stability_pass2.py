"""Regressions for 2026-12-21..23: needless owner pauses, alert floods and blind repeats."""

import uuid

import pytest
from sqlalchemy import select
from tests.integration.leadership.planning_helpers import seed_plan
from tests.integration.leadership.test_lead_surface import owner_message
from tests.integration.leadership.test_managed_goal_flow import (
    OWNER,
    PROJECT,
    _enable,
    _factory,
    _lead_service,
    _session,
    _worker,
)
from tests.integration.leadership.test_plan_revisions import approve_plan, plan_items, start
from tests.integration.leadership.test_skip_item import _first_item_failed
from tests.integration.leadership.test_task_control import command

from vuzol.leadership.commands import LeadCommand
from vuzol.leadership.model import LeadCommandDraft, LeadDecision
from vuzol.leadership.persistence import (
    LeadershipCommandReceipt,
    ManagedGoal,
    has_owner_mandate,
)
from vuzol.leadership.planning import _PlanItem, publish_outcome
from vuzol.leadership.wakeups import enqueue_legacy_plan_request
from vuzol.storage.models import (
    MaterializationLink,
    PlanRevisionItem,
    Run,
    Step,
    Task,
    TransactionalOutbox,
    WorkPackage,
)
from vuzol.storage.types import DeliveryStatus, StepStatus, TaskStatus
from vuzol.telegram.attention import sync_attention, sync_goal_attention
from vuzol.workflows.application import Principal
from vuzol.workflows.lead_events import publish_task_event

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


@pytest.fixture
def anyio_backend():
    return "asyncio"


class ReplanThenStart:
    """The lead as it behaves live: a replan request, then the ready plan's first item."""

    def __init__(self, plan):
        self.planner_plan = plan

    async def decide(self, snapshot):
        kind = (snapshot.result_context.get("event") or {}).get("wakeup_kind")
        if kind == "planning_requested":
            return LeadDecision(
                commands=(LeadCommandDraft("revise_plan", {"reason": "Владелец просит"}),)
            )
        if kind == "plan_ready":
            spec = snapshot.result_context["task_control"]["start_spec"]
            if spec is None:
                return LeadDecision()
            return LeadDecision(commands=(LeadCommandDraft("start_task", {"spec": spec}),))
        return LeadDecision()


async def _run(worker, turns=6):
    for _ in range(turns):
        if not await worker.process_one():
            return


async def _alerts(session, *, opened=True):
    rows = await session.scalars(
        select(TransactionalOutbox)
        .where(TransactionalOutbox.payload["role"].astext == "attention")
        .order_by(TransactionalOutbox.created_at)
    )
    return [row for row in rows if not opened or row.payload["revision"] == 1]


async def _waiting_on_question(factory, *, auto):
    goal_id = await _enable(factory, await _session(factory))
    async with factory.begin() as session:
        goal = await session.get(ManagedGoal, goal_id)
        if auto:
            goal.constraints = {**goal.constraints, "auto_approve_plan": True}
        for row in await session.scalars(
            select(TransactionalOutbox).where(TransactionalOutbox.destination == "project_lead")
        ):
            row.status = DeliveryStatus.DELIVERED
    await seed_plan(factory, goal_id, {"plan": plan_items(1)})
    asked = await command(factory, goal_id, "ask_owner", {"question": "Повторить проверку?"})
    assert asked.status == "waiting"
    return goal_id


async def _press_replan(factory):
    async with factory.begin() as session:
        await enqueue_legacy_plan_request(
            session,
            project_id=PROJECT,
            user_id=OWNER,
            source_id=str(uuid.uuid4()),
            text="Пересмотри план оставшейся работы.",
        )


@pytest.mark.parametrize("risk", ["medium", "high"])
async def test_replan_button_on_a_waiting_auto_goal_runs_to_the_first_task(postgres_dsn, risk):
    """Live 2026-12-22: the revised plan was ready, but its start was refused with
    goal_waiting and the owner was asked again. High risk still needs the owner."""
    async with _factory(postgres_dsn) as factory:
        goal_id = await _waiting_on_question(factory, auto=True)
        plan = plan_items(2)
        plan["items"] = [
            {key: value for key, value in raw.items() if key in _PlanItem.model_fields}
            for raw in plan["items"]
        ]
        plan["items"][0]["suggested_risk"] = risk
        await _press_replan(factory)
        await _run(_worker(factory, ReplanThenStart(plan)))
        async with factory() as session:
            goal = await session.get(ManagedGoal, goal_id)
            tasks = list(await session.scalars(select(Task)))
            refused = await session.scalar(
                select(LeadershipCommandReceipt).where(
                    LeadershipCommandReceipt.reason == "goal_waiting"
                )
            )
            if risk == "high":
                # The owner's approval is still the only way on.
                assert goal.waiting_reason == "plan_approval" and not tasks
            else:
                assert refused is None
                assert goal.lifecycle == "active" and len(tasks) == 1


async def test_replan_pressed_before_a_newer_question_does_not_answer_it(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _waiting_on_question(factory, auto=True)
        await _press_replan(factory)
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            goal.wakeup_condition = {
                **goal.wakeup_condition,
                "question": "Удалить старые данные?",
                "asked_version": goal.version + 1,
            }

        class Silent:
            async def decide(self, snapshot):
                return LeadDecision()

        assert await _worker(factory, Silent()).process_one()
        async with factory() as session:
            goal = await session.get(ManagedGoal, goal_id)
            assert goal.lifecycle == "waiting"


async def test_a_goal_waiting_refusal_keeps_the_real_question(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _waiting_on_question(factory, auto=False)
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            before = goal.wakeup_condition
            session.add(
                TransactionalOutbox(
                    destination="project_lead",
                    operation_type="lead_wakeup",
                    linked_entity_type="managed_goal",
                    linked_entity_id=goal_id,
                    idempotency_key="late-plan-ready",
                    payload={
                        "goal_id": str(goal_id),
                        "wakeup_kind": "plan_ready",
                        "goal_version": goal.version,
                    },
                    status=DeliveryStatus.PENDING,
                )
            )

        class Start:
            async def decide(self, snapshot):
                return LeadDecision(commands=(LeadCommandDraft("start_task", {"spec": {}}),))

        assert await _worker(factory, Start()).process_one()
        async with factory() as session:
            refused = await session.scalar(
                select(LeadershipCommandReceipt).where(
                    LeadershipCommandReceipt.command_name == "start_task"
                )
            )
            assert refused.reason == "goal_waiting"
            goal = await session.get(ManagedGoal, goal_id)
            assert goal.waiting_reason == "owner" and goal.wakeup_condition == before
            assert goal.lease_owner is None
            assert [row.payload["reason"] for row in await _alerts(session)] == ["owner"]


async def test_an_owner_answer_authorizes_the_skip_it_was_asked_about(postgres_dsn):
    """Live 2026-12-22: the answer was in, and skip_item was refused as unrequested."""

    class Skip:
        async def decide(self, snapshot):
            return LeadDecision(commands=(LeadCommandDraft("skip_item", {}),))

    async with _factory(postgres_dsn) as factory:
        goal_id = await _first_item_failed(factory)
        async with factory.begin() as session:
            for row in await session.scalars(
                select(TransactionalOutbox).where(TransactionalOutbox.destination == "project_lead")
            ):
                row.status = DeliveryStatus.DELIVERED
        asked = await command(factory, goal_id, "ask_owner", {"question": "Пропустить шаг?"})
        answered = await _lead_service(factory).apply_human(
            Principal(OWNER, "telegram"),
            LeadCommand(
                name="answer_permission",
                project_id=PROJECT,
                goal_id=goal_id,
                expected_version=asked.version,
                idempotency_key="answer-skip",
                payload={"answer": "Пропустить", "question_version": asked.version},
            ),
        )
        assert answered.status == "applied"
        assert await _worker(factory, Skip()).process_one()
        async with factory() as session:
            receipt = await session.scalar(
                select(LeadershipCommandReceipt).where(
                    LeadershipCommandReceipt.command_name == "skip_item"
                )
            )
            assert (receipt.status, receipt.reason) == ("applied", None)
            goal = await session.get(ManagedGoal, goal_id)
            assert (await session.get(WorkPackage, goal.current_package_id)).cursor_ordinal == 2
        # The grant covered that one turn: a later one has no owner word behind it.
        later = await command(factory, goal_id, "skip_item", {})
        assert later.reason == "owner_request_required"


async def test_preapproved_request_keeps_its_approval_when_its_goal_finishes_first(
    postgres_dsn, tmp_path
):
    class Silent:
        async def decide(self, snapshot):
            return LeadDecision(reply="Принял")

    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        message = await owner_message(factory, tmp_path, text="Сделай справку")
        async with factory.begin() as session:
            row = await session.get(TransactionalOutbox, message.id)
            row.payload = {
                **row.payload,
                "request_preapproved": True,
                "request_auto_approve_plan": True,
            }
            (await session.get(ManagedGoal, goal_id)).lifecycle = "completed"
        await _run(_worker(factory, Silent()), 2)
        async with factory() as session:
            new = await session.scalar(select(ManagedGoal).where(ManagedGoal.id != goal_id))
            assert has_owner_mandate(new)
            assert new.constraints["auto_approve_plan"] is True


async def _blocked_attempts(factory, count):
    """``count`` attempts at item 1, each blocked, as repeated replanning leaves them."""
    goal_id = await _enable(factory, await _session(factory))
    task_ids = []
    for number in range(count):
        plan = plan_items(1)
        plan["title"] = f"Попытка {number}"
        assert (await seed_plan(factory, goal_id, {"plan": plan})).status == "applied"
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            package = await session.get(WorkPackage, goal.current_package_id)
            item = await session.scalar(
                select(PlanRevisionItem).where(
                    PlanRevisionItem.plan_revision_id == package.head_revision_id
                )
            )
            task = Task(
                user_id=OWNER,
                source_chat_id=-1,
                original_text="Работа",
                task_type="coding",
                project_id=PROJECT,
                status=TaskStatus.BLOCKED,
            )
            session.add(task)
            await session.flush()
            session.add(
                MaterializationLink(
                    work_package_id=package.id,
                    plan_revision_id=package.head_revision_id,
                    plan_revision_item_id=item.id,
                    work_item_draft_id=item.item_id,
                    ordinal=1,
                    task_id=task.id,
                )
            )
            task_ids.append(task.id)
    return goal_id, task_ids


async def test_replanned_blocked_tasks_are_not_announced_again_and_again(postgres_dsn):
    """Live 2026-12-22: 38 "работа заблокирована" alerts for 8 attempts at one item."""
    async with _factory(postgres_dsn) as factory:
        goal_id, task_ids = await _blocked_attempts(factory, 4)
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            # Nobody but the owner can act now, so the alert is due.
            goal.lifecycle, goal.waiting_reason = "waiting", "owner"
        for _ in range(3):
            async with factory.begin() as session:
                goal = await session.get(ManagedGoal, goal_id)
                for task_id in task_ids:
                    await publish_task_event(session, await session.get(Task, task_id))
                # Every plan action settles all open items of the goal.
                await sync_attention(session, goal, None, resolve_all=True)
        async with factory() as session:
            alerts = await _alerts(session)
            assert [row.payload["scope"] for row in alerts] == [f"task:{task_ids[-1]}"]
        async with factory.begin() as session:
            # A genuinely new failure of the task is announced.
            task = await session.get(Task, task_ids[-1])
            task.version += 1
            await publish_task_event(session, task)
        async with factory() as session:
            assert len(await _alerts(session)) == 2


async def test_an_open_task_decision_comes_back_after_a_plan_action(postgres_dsn):
    """Only stop alerts are echoes: undecided outside effects must not go silent."""
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            for reason in ("unknown_effects_open", "unknown_effects_open", "blocked", "blocked"):
                await sync_attention(session, goal, reason, scope="task:one", decision="1")
                await sync_attention(session, goal, None, resolve_all=True)
            reasons = [row.payload["reason"] for row in await _alerts(session)]
            assert sorted(reasons) == ["blocked", "unknown_effects_open", "unknown_effects_open"]


async def test_a_failed_task_wakes_the_lead_and_alerts_the_owner_only_with_the_cause(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        await seed_plan(factory, goal_id, {"plan": plan_items(1)})
        await approve_plan(factory, goal_id)
        task_id = uuid.UUID((await start(factory, goal_id)).result["task_id"])
        async with factory.begin() as session:
            task = await session.get(Task, task_id)
            task.status = TaskStatus.BLOCKED
            task.version += 1
            run = Run(
                task_id=task_id,
                workflow_type="coding",
                workflow_version="1",
                budget_mode="balanced",
                configuration_revision="a" * 64,
                policy_revision="b" * 64,
            )
            session.add(run)
            await session.flush()
            step = Step(
                run_id=run.id,
                ordinal=1,
                step_type="review",
                queue_class="light",
                status=StepStatus.BLOCKED,
                retry_class="never",
                idempotency_class="read_only",
                max_attempts=1,
                timeout_seconds=60,
                failure_category="reviewer_output_invalid",
            )
            session.add(step)
            await session.flush()
            step_id = step.id
            await publish_task_event(session, task)
        async with factory() as session:
            assert await _alerts(session) == []
            assert await session.scalar(
                select(TransactionalOutbox).where(
                    TransactionalOutbox.payload["wakeup_kind"].astext == "task_finished"
                )
            )
        async with factory.begin() as session:
            # Unknown outside effects are the owner's at once, lead or not.
            (await session.get(Step, step_id)).unknown_effects = True
            await session.flush()
            await publish_task_event(session, await session.get(Task, task_id))
        async with factory() as session:
            assert [r.payload["reason"] for r in await _alerts(session)] == ["unknown_effects_open"]
        async with factory.begin() as session:
            (await session.get(Step, step_id)).unknown_effects = False
            (await session.get(ManagedGoal, goal_id)).lifecycle = "paused"
            await session.flush()
            await publish_task_event(session, await session.get(Task, task_id))
        async with factory() as session:
            blocked = (await _alerts(session))[-1].payload
            assert blocked["reason"] == "blocked"
            assert blocked["detail"] == "модель-ревьюер несколько раз ответила в неверном формате"


async def test_no_alert_while_a_lead_turn_is_due_on_the_waiting_goal(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            goal.lifecycle, goal.waiting_reason = "waiting", "model_idle"
            pending = TransactionalOutbox(
                destination="project_lead",
                operation_type="lead_wakeup",
                linked_entity_type="managed_goal",
                linked_entity_id=goal_id,
                idempotency_key="due-turn",
                payload={"goal_id": str(goal_id), "wakeup_kind": "plan_ready"},
                status=DeliveryStatus.PENDING,
            )
            session.add(pending)
            await session.flush()
            await sync_goal_attention(session, goal)
            assert await _alerts(session) == []
            # The turn is over and the goal still waits: now the owner hears about it.
            pending.status = DeliveryStatus.DELIVERED
            await session.flush()
            await sync_goal_attention(session, goal)
            assert [row.payload["reason"] for row in await _alerts(session)] == ["model_idle"]


async def test_planner_limit_that_resumes_itself_is_not_an_owner_alert(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        async with factory.begin() as session:
            goal = await session.get(ManagedGoal, goal_id)
            goal.lifecycle, goal.waiting_reason = "waiting", "planner_quota"
            await sync_goal_attention(session, goal)
            assert await _alerts(session) == []


async def test_rejected_plans_tell_the_lead_why_and_leave_one_quiet_line(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        goal_id = await _enable(factory, await _session(factory))
        for _ in range(3):
            async with factory.begin() as session:
                goal = await session.get(ManagedGoal, goal_id)
                goal.version += 1
                await publish_outcome(
                    session,
                    goal,
                    uuid.uuid4(),
                    reason="invalid_plan",
                    detail="unknown plan dependency: part-8",
                )
        async with factory() as session:
            assert await _alerts(session) == []
            wakeups = list(
                await session.scalars(
                    select(TransactionalOutbox).where(
                        TransactionalOutbox.payload["wakeup_kind"].astext == "plan_failed"
                    )
                )
            )
            assert {row.payload["detail"] for row in wakeups} == {"unknown plan dependency: part-8"}
            notices = list(
                await session.scalars(
                    select(TransactionalOutbox).where(
                        TransactionalOutbox.idempotency_key.like("lead:planner-outcome:%:notice")
                    )
                )
            )
            # One projection role: Telegram edits one message instead of adding three.
            assert len({row.payload["projection_role"] for row in notices}) == 1
            assert all("отвечать не нужно" in row.payload["html"] for row in notices)
            assert await session.scalar(select(WorkPackage.id)) is None
