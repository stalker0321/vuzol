"""The health summary's queries run against the real schema."""

import asyncio
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import update
from tests.integration.ops.test_outbox_replay import _outbox, _seed
from tests.integration.storage.helpers import storage

from vuzol.ops.health_report import DatabaseFacts, database_facts
from vuzol.storage.models import Event, ServerOpRequest, Step, SubscriptionLimitSnapshotRow, Task
from vuzol.storage.types import (
    DeliveryStatus,
    IdempotencyClass,
    RunStatus,
    StepStatus,
    TaskStatus,
)
from vuzol.storage.unit_of_work import UnitOfWork

pytestmark = pytest.mark.postgresql


def test_an_idle_database_reports_nothing_and_undelivered_messages_are_counted(
    postgres_dsn: str,
) -> None:
    async def scenario() -> None:
        engine, factory = storage(postgres_dsn)
        try:
            async with factory() as session:
                assert await database_facts(session, now=datetime.now(UTC)) == DatabaseFacts()
            await _seed(
                factory,
                _outbox(idempotency_key="health-dead", destination="telegram"),
                _outbox(
                    idempotency_key="health-ambiguous",
                    destination="telegram",
                    status=DeliveryStatus.AMBIGUOUS,
                ),
                _outbox(idempotency_key="health-ok", status=DeliveryStatus.DELIVERED),
            )
            async with factory() as session:
                facts = await database_facts(session, now=datetime.now(UTC))
            assert facts.undelivered == {"telegram": 2}
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_fresh_account_snapshots_name_unusable_accounts(postgres_dsn: str) -> None:
    now = datetime.now(UTC)

    def snapshot(profile_id: str, *, ok: bool, detail: str | None = None, **values: object):
        return SubscriptionLimitSnapshotRow(
            profile_id=profile_id,
            company="OpenCode",
            plan_label="Go",
            ok=ok,
            detail=detail,
            observed_at=values.pop("observed_at", now),
            **values,
        )

    async def scenario() -> None:
        engine, factory = storage(postgres_dsn)
        try:
            async with factory() as session, session.begin():
                session.add_all(
                    [
                        snapshot("lost", ok=False, detail="go_entitlement_missing"),
                        snapshot("no-collector", ok=False, detail="collector_not_supported"),
                        snapshot("healthy", ok=True, weekly_remaining_percent=40),
                        snapshot(
                            "drained",
                            ok=True,
                            weekly_remaining_percent=40,
                            five_hour_remaining_percent=0,
                        ),
                        # A long-retired account keeps its last row; it is not news.
                        snapshot(
                            "retired",
                            ok=False,
                            detail="limits_stale",
                            observed_at=now - timedelta(days=30),
                        ),
                    ]
                )
            async with factory() as session:
                facts = await database_facts(session, now=now)
            assert facts.accounts == (("drained", "exhausted"), ("lost", "go_entitlement_missing"))
        finally:
            await engine.dispose()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("task_status", "steps", "queued_for", "stuck"),
    [
        (
            TaskStatus.WAITING_APPROVAL,
            (StepStatus.COMPLETED, StepStatus.WAITING_APPROVAL, StepStatus.PENDING),
            timedelta(hours=5),
            0,
        ),
        # Even a step that could run is quiet while the owner has the next move.
        (
            TaskStatus.WAITING_APPROVAL,
            (StepStatus.COMPLETED, StepStatus.PENDING),
            timedelta(hours=5),
            0,
        ),
        (
            TaskStatus.AWAITING_USER,
            (StepStatus.COMPLETED, StepStatus.QUEUED),
            timedelta(hours=5),
            0,
        ),
        # A long step holds back the ones after it.
        (
            TaskStatus.EXECUTING,
            (StepStatus.RUNNING, StepStatus.PENDING, StepStatus.PENDING),
            timedelta(hours=5),
            0,
        ),
        # Queued a moment ago in a run created hours ago.
        (
            TaskStatus.EXECUTING,
            (StepStatus.COMPLETED, StepStatus.QUEUED),
            timedelta(minutes=5),
            0,
        ),
        (
            TaskStatus.EXECUTING,
            (StepStatus.COMPLETED, StepStatus.QUEUED, StepStatus.PENDING),
            timedelta(hours=5),
            1,
        ),
        (
            TaskStatus.EXECUTING,
            (StepStatus.COMPLETED, StepStatus.PENDING, StepStatus.PENDING),
            timedelta(hours=5),
            1,
        ),
    ],
    ids=[
        "approval_before_pending",
        "approval_with_ready_pending",
        "awaiting_user",
        "behind_running_step",
        "just_queued",
        "stuck_queued",
        "stuck_ready_pending",
    ],
)
def test_only_a_step_nobody_picks_up_is_stuck(
    postgres_dsn: str,
    task_status: TaskStatus,
    steps: tuple[StepStatus, ...],
    queued_for: timedelta,
    stuck: int,
) -> None:
    now = datetime.now(UTC)

    async def scenario() -> None:
        engine, factory = storage(postgres_dsn)
        try:
            async with UnitOfWork(factory) as uow:
                task = await uow.tasks.create(
                    user_id=1, chat_id=-100, original_text="health fixture", task_type="coding"
                )
                run_id = await uow.runs.create(
                    task_id=task.id,
                    workflow_type="coding",
                    workflow_version="1",
                    budget_mode="balanced",
                    configuration_revision="a" * 64,
                    policy_revision="b" * 64,
                    status=RunStatus.RUNNING,
                )
                for ordinal, status in enumerate(steps, start=1):
                    await uow.steps.create(
                        run_id=run_id,
                        ordinal=ordinal,
                        step_type="execute_code",
                        idempotency_class=IdempotencyClass.ISOLATED_RETRYABLE,
                        status=status,
                    )
            async with factory.begin() as session:
                await session.execute(
                    update(Task).where(Task.id == task.id).values(status=task_status)
                )
                await session.execute(
                    update(Step)
                    .where(Step.run_id == run_id)
                    .values(available_at=now - timedelta(hours=5), updated_at=now - queued_for)
                )
            async with factory() as session:
                assert (await database_facts(session, now=now)).stuck_steps == stuck
        finally:
            await engine.dispose()

    asyncio.run(scenario())


def test_messages_operations_and_sweeps_nobody_handles(postgres_dsn: str) -> None:
    now = datetime.now(UTC)

    def operation(title: str, state: str, decided: timedelta) -> ServerOpRequest:
        return ServerOpRequest(
            project_id="vuzol",
            goal_id=uuid.uuid4(),
            owner_user_id=1,
            chat_id=-100,
            thread_id=1,
            op_id="disk_status",
            params={},
            title=title,
            reason="fixture",
            state=state,
            decided_at=now - decided,
        )

    def sweep(cleaned: int, age: timedelta) -> Event:
        return Event(
            entity_type="runtime_resource",
            entity_id=uuid.uuid4(),
            event_type="ops.retention.sweep_completed",
            actor_type="retention",
            payload={"cleaned_count": cleaned},
            created_at=now - age,
        )

    async def scenario() -> None:
        engine, factory = storage(postgres_dsn)
        try:
            waiting = {
                "old-1": ("telegram", DeliveryStatus.PENDING, timedelta(minutes=11)),
                "old-2": ("telegram", DeliveryStatus.PENDING, timedelta(hours=3)),
                "fresh": ("project_lead", DeliveryStatus.PENDING, timedelta(minutes=9)),
                "later": ("project_lead", DeliveryStatus.PENDING, -timedelta(hours=1)),
                "sent": ("discussion", DeliveryStatus.DELIVERED, timedelta(hours=3)),
            }
            items = []
            for key, (destination, status, age) in waiting.items():
                item = _outbox(idempotency_key=key, destination=destination, status=status)
                item.available_at = now - age
                items.append(item)
            await _seed(factory, *items)
            async with factory.begin() as session:
                session.add_all(
                    [
                        operation("Ждёт", "approved", timedelta(minutes=6)),
                        operation("Только что", "approved", timedelta(minutes=4)),
                        operation("Идёт", "running", timedelta(hours=1)),
                        sweep(5, timedelta(hours=25)),
                        sweep(0, timedelta(hours=1)),
                    ]
                )
            async with factory() as session:
                facts = await database_facts(session, now=now)
                assert facts.overdue_outbox == ("telegram",)
                assert facts.waiting_server_ops == ("Ждёт",)
                assert facts.retention_cleaned == 0
                # A sweep of days ago says nothing about the disk of today.
                later = await database_facts(session, now=now + timedelta(days=2))
                assert later.retention_cleaned is None
        finally:
            await engine.dispose()

    asyncio.run(scenario())
