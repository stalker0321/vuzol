from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from tests.fakes.telegram import FakeTelegramClient
from tests.integration.storage.helpers import storage
from tests.integration.telegram.helpers import telegram_runtime
from vuzol.config import RuntimeConfiguration
from vuzol.discussion.domain import PlanDraft, PlanItemDraft
from vuzol.discussion.service import RevisionResult, WorkPackageService
from vuzol.interpretation.discussion import DISCUSSION_CLASSIFY_DESTINATION
from vuzol.storage.models import (
    EditSession,
    PlanRevision,
    Task,
    TelegramMessageLink,
    TransactionalOutbox,
    WorkPackage,
)
from vuzol.storage.types import (
    DeliveryStatus,
    EditSessionStatus,
    PlanRevisionCreatedBy,
    PlanRevisionState,
    WorkPackageStatus,
)
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.delivery import TelegramDeliveryService
from vuzol.telegram.domain import (
    IngressResult,
    IngressStatus,
    MessageUpdate,
    WorkPackageControlUpdate,
)
from vuzol.telegram.ingress import TelegramIngressService
from vuzol.telegram.work_package_projections import (
    WORK_PACKAGE_ACTION_ROLE,
    WORK_PACKAGE_DETAIL_ROLE,
    WORK_PACKAGE_PLAN_ROLE,
    WORK_PACKAGE_PROJECTION_DESTINATION,
    WORK_PACKAGE_STATUS_ROLE,
)
from vuzol.telegram.work_packages import (
    ContinueDiscussionOverrides,
    WorkPackageCallback,
    WorkPackageCallbackKind,
    encode_work_package_callback,
)

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]


def _runtime(tmp_path: Path) -> RuntimeConfiguration:
    runtime = telegram_runtime(tmp_path)
    return runtime.model_copy(
        update={
            "settings": runtime.settings.model_copy(update={"project_discussion_enabled": True})
        }
    )


async def _seed(
    factory: async_sessionmaker[AsyncSession],
    *,
    session_id: uuid.UUID | None = None,
) -> tuple[RevisionResult, uuid.UUID]:
    async with UnitOfWork(factory) as uow:
        if session_id is None:
            session_id = await uow.discussions.create_session(
                project_id="vuzol", chat_id=-100, message_thread_id=10
            )
        result = await WorkPackageService(uow).create_draft(
            session_id=session_id,
            project_id="vuzol",
            plan=PlanDraft(
                title="Package",
                items=(
                    PlanItemDraft(
                        summary="Implement",
                        goal="Ship",
                        expected_outcome="Done",
                        completion_criteria=("Green",),
                        allowed_scope="src/**",
                    ),
                ),
            ),
            created_by=PlanRevisionCreatedBy.PLANNER_MODEL,
            actor_type="planner_model",
        )
        outbox_id = await uow.outbox.enqueue(
            destination=WORK_PACKAGE_PROJECTION_DESTINATION,
            operation_type="render_plan",
            entity_type="work_package",
            entity_id=result.package_id,
            idempotency_key=f"wp:test:{result.package_id}",
            payload={"package_id": str(result.package_id)},
        )
    return result, outbox_id


async def test_rendered_button_uses_durable_epoch_and_stale_card_fails_closed(
    postgres_dsn: str, tmp_path: Path
) -> None:
    engine, factory = storage(postgres_dsn)
    result, outbox_id = await _seed(factory)
    client = FakeTelegramClient(next_message_id=701)
    delivery = TelegramDeliveryService(
        factory,
        client,
        owner="wp-delivery",
        lease_seconds=30,
        max_attempts=3,
        retry_min_seconds=1,
        retry_max_seconds=10,
    )
    assert await delivery.deliver_one()
    async with factory() as session:
        link = await session.scalar(
            select(TelegramMessageLink).where(
                TelegramMessageLink.work_package_id == result.package_id,
                TelegramMessageLink.message_role == WORK_PACKAGE_PLAN_ROLE,
            )
        )
        outbox = await session.get(TransactionalOutbox, outbox_id)
    assert link is not None and link.message_id == 701
    assert client.pinned == []
    assert link.control_status_generation == 1 and link.plan_revision_id == result.revision_id
    assert outbox is not None and outbox.status is DeliveryStatus.DELIVERED
    async with factory.begin() as session:
        session.add(
            TelegramMessageLink(
                chat_id=-100,
                message_thread_id=10,
                message_id=700,
                message_role=WORK_PACKAGE_STATUS_ROLE,
                projection_revision=99,
            )
        )

    data = encode_work_package_callback(
        WorkPackageCallback(
            WorkPackageCallbackKind.APPROVE,
            result.package_id,
            result.revision_number,
            result.content_hash[:8],
        )
    )
    runtime = _runtime(tmp_path)
    overrides = ContinueDiscussionOverrides()
    controls = TelegramControlService(runtime, factory, overrides)
    first = await controls.accept(
        WorkPackageControlUpdate(
            bot_id="main",
            update_id=50,
            callback_query_id="wp-approve-1",
            callback_data=data,
            chat_id=-100,
            message_id=701,
            message_thread_id=10,
            user_id=42,
        )
    )
    stale = await controls.accept(
        WorkPackageControlUpdate(
            bot_id="main",
            update_id=51,
            callback_query_id="wp-approve-stale",
            callback_data=data,
            chat_id=-100,
            message_id=701,
            message_thread_id=10,
            user_id=42,
        )
    )
    stale_open = await controls.accept(
        WorkPackageControlUpdate(
            bot_id="main",
            update_id=52,
            callback_query_id="wp-open-stale",
            callback_data=encode_work_package_callback(
                WorkPackageCallback(
                    WorkPackageCallbackKind.OPEN_ITEM,
                    result.package_id,
                    result.revision_number,
                    result.content_hash[:8],
                    1,
                )
            ),
            chat_id=-100,
            message_id=701,
            message_thread_id=10,
            user_id=42,
        )
    )
    assert first.status is IngressStatus.HANDLED and first.reason == "applied"
    # An outdated press brings the current card down instead of a bare refusal.
    assert stale.status is IngressStatus.REJECTED and stale.reason == "stale_card_reposted"
    async with factory() as session:
        assert await session.scalar(
            select(TransactionalOutbox.id).where(
                TransactionalOutbox.idempotency_key == "wp:repost:stale:wp-approve-stale"
            )
        )
    assert stale_open.status is IngressStatus.HANDLED and stale_open.reason == "render_detail"
    async with factory() as session:
        package = await session.get(WorkPackage, result.package_id)
        assert package is not None
        task_count = await session.scalar(select(func.count()).select_from(Task))
    assert package is not None and package.status is WorkPackageStatus.RUNNING
    assert package.version == 3 and task_count == 1
    # Callback acknowledgements and plan-card refreshes share this queue.
    # Observe the durable status projection without relying on their order.
    status_link = None
    for _ in range(10):
        assert await delivery.deliver_one()
        async with factory() as session:
            status_link = await session.scalar(
                select(TelegramMessageLink).where(
                    TelegramMessageLink.work_package_id == result.package_id,
                    TelegramMessageLink.message_role == WORK_PACKAGE_STATUS_ROLE,
                )
            )
        if status_link is not None:
            break
    assert status_link is not None and status_link.message_id == 700
    assert client.pinned == []
    await engine.dispose()


async def test_action_projection_edits_and_restores_durable_plan_card(
    postgres_dsn: str,
) -> None:
    engine, factory = storage(postgres_dsn)
    result, _ = await _seed(factory)
    client = FakeTelegramClient(next_message_id=751)
    delivery = TelegramDeliveryService(
        factory,
        client,
        owner="wp-action-delivery",
        lease_seconds=30,
        max_attempts=3,
        retry_min_seconds=1,
        retry_max_seconds=10,
    )
    assert await delivery.deliver_one()

    async with UnitOfWork(factory) as uow:
        await uow.outbox.enqueue(
            destination=WORK_PACKAGE_PROJECTION_DESTINATION,
            operation_type="render_action",
            entity_type="work_package",
            entity_id=result.package_id,
            idempotency_key=f"wp:test:action:{result.package_id}",
            payload={"package_id": str(result.package_id)},
        )
    assert await delivery.deliver_one()
    assert len(client.sent) == 1
    assert client.edited[-1][1] == 751

    async with factory() as session:
        plan_link = await session.scalar(
            select(TelegramMessageLink).where(
                TelegramMessageLink.work_package_id == result.package_id,
                TelegramMessageLink.message_role == WORK_PACKAGE_PLAN_ROLE,
            )
        )
        action_link = await session.scalar(
            select(TelegramMessageLink).where(
                TelegramMessageLink.work_package_id == result.package_id,
                TelegramMessageLink.message_role == WORK_PACKAGE_ACTION_ROLE,
            )
        )
    assert plan_link is not None and plan_link.message_id == 751
    assert action_link is None

    async with UnitOfWork(factory) as uow:
        await uow.outbox.enqueue(
            destination=WORK_PACKAGE_PROJECTION_DESTINATION,
            operation_type="clear_action",
            entity_type="work_package",
            entity_id=result.package_id,
            idempotency_key=f"wp:test:clear-action:{result.package_id}",
            payload={"package_id": str(result.package_id)},
        )
    assert await delivery.deliver_one()
    assert len(client.edited) == 2
    assert client.edited[-1][1] == 751
    assert client.deleted == []

    async with factory.begin() as session:
        session.add(
            TelegramMessageLink(
                chat_id=-100,
                message_thread_id=10,
                message_id=752,
                message_role=WORK_PACKAGE_ACTION_ROLE,
                projection_revision=1,
                work_package_id=result.package_id,
                plan_revision_id=result.revision_id,
                control_status_generation=1,
            )
        )
        session.add(
            TransactionalOutbox(
                destination=WORK_PACKAGE_PROJECTION_DESTINATION,
                operation_type="clear_action",
                linked_entity_type="work_package",
                linked_entity_id=result.package_id,
                idempotency_key=f"wp:test:clear-legacy-action:{result.package_id}",
                payload={"package_id": str(result.package_id)},
            )
        )
    assert await delivery.deliver_one()
    assert client.deleted == [(-100, 752)]
    await engine.dispose()


async def test_non_mutating_detail_edit_continue_and_clear_lifecycle(
    postgres_dsn: str, tmp_path: Path
) -> None:
    engine, factory = storage(postgres_dsn)
    result, _ = await _seed(factory)
    client = FakeTelegramClient(next_message_id=801)
    delivery = TelegramDeliveryService(
        factory,
        client,
        owner="wp-detail-delivery",
        lease_seconds=30,
        max_attempts=3,
        retry_min_seconds=1,
        retry_max_seconds=10,
    )
    assert await delivery.deliver_one()
    plan_keyboard = client.sent_keyboards[0]
    runtime = _runtime(tmp_path)
    overrides = ContinueDiscussionOverrides()
    controls = TelegramControlService(runtime, factory, overrides)

    async def press(update_id: int, query_id: str, message_id: int, data: str) -> IngressResult:
        return await controls.accept(
            WorkPackageControlUpdate(
                bot_id="main",
                update_id=update_id,
                callback_query_id=query_id,
                callback_data=data,
                chat_id=-100,
                message_id=message_id,
                message_thread_id=10,
                user_id=42,
            )
        )

    open_data = next(data for row in plan_keyboard for label, data in row if label == "1")
    opened = await press(60, "wp-open-1", 801, open_data)
    duplicate = await press(60, "wp-open-1", 801, open_data)
    assert opened.status is IngressStatus.HANDLED and opened.reason == "render_detail"
    assert duplicate.status is IngressStatus.DUPLICATE
    assert await delivery.deliver_one()
    assert client.sent[-1][2].startswith("<b>1. Implement</b>")

    detail_keyboard = client.sent_keyboards[-1]
    edit_data = next(data for row in detail_keyboard for label, data in row if label == "Изменить")
    edited = await press(61, "wp-edit-1", 802, edit_data)
    assert edited.status is IngressStatus.HANDLED and edited.reason == "open_edit"

    discuss_data = next(
        data for row in plan_keyboard for label, data in row if label == "✏️ Изменить"
    )
    continued = await press(62, "wp-discuss-1", 801, discuss_data)
    assert continued.status is IngressStatus.HANDLED and continued.reason == "continue_discussion"
    ingress = TelegramIngressService(runtime, factory, overrides)
    forced = await ingress.accept_message(
        MessageUpdate(
            bot_id="main",
            update_id=64,
            chat_id=-100,
            message_thread_id=10,
            message_id=900,
            user_id=42,
            text="Let us discuss the tradeoffs",
        )
    )
    normal = await ingress.accept_message(
        MessageUpdate(
            bot_id="main",
            update_id=65,
            chat_id=-100,
            message_thread_id=10,
            message_id=901,
            user_id=42,
            text="One more thought",
        )
    )
    assert forced.status is IngressStatus.HANDLED and normal.status is IngressStatus.HANDLED

    close_data = next(data for row in detail_keyboard for label, data in row if label == "Закрыть")
    closed = await press(63, "wp-close-1", 802, close_data)
    assert closed.status is IngressStatus.HANDLED and closed.reason == "clear_detail"
    assert await delivery.deliver_one()
    assert await delivery.deliver_one()
    assert client.deleted == [(-100, 802)]
    async with factory() as session:
        edit = await session.scalar(select(EditSession))
        detail_link = await session.scalar(
            select(TelegramMessageLink).where(
                TelegramMessageLink.work_package_id == result.package_id,
                TelegramMessageLink.message_role == WORK_PACKAGE_DETAIL_ROLE,
            )
        )
        task_count = await session.scalar(select(func.count()).select_from(Task))
        classify_payloads = (
            await session.scalars(
                select(TransactionalOutbox.payload)
                .where(TransactionalOutbox.destination == DISCUSSION_CLASSIFY_DESTINATION)
                .order_by(TransactionalOutbox.created_at)
            )
        ).all()
    assert edit is not None and edit.status is EditSessionStatus.CLOSED
    assert detail_link is None and task_count == 0
    assert [payload["control_override"] for payload in classify_payloads] == [
        "continue_discussion",
        None,
    ]
    await engine.dispose()


async def test_replan_button_emits_lead_event_without_arming_legacy_planner(
    postgres_dsn: str, tmp_path: Path
) -> None:
    engine, factory = storage(postgres_dsn)
    from tests.integration.leadership.test_managed_goal_flow import _enable, _session

    session_id = await _session(factory)
    goal_id = await _enable(factory, session_id)
    result, _ = await _seed(factory, session_id=session_id)
    # The plan the owner approved is on screen; a lead's running plan sends no card anew.
    client = FakeTelegramClient(next_message_id=901)
    delivery = TelegramDeliveryService(
        factory,
        client,
        owner="wp-replan-delivery",
        lease_seconds=30,
        max_attempts=3,
        retry_min_seconds=1,
        retry_max_seconds=10,
    )
    from vuzol.storage.models import TelegramMessageLink

    for _ in range(10):
        if not await delivery.deliver_one():
            break
    async with factory.begin() as session:
        package = await session.get(WorkPackage, result.package_id, with_for_update=True)
        revision = await session.get(PlanRevision, result.revision_id, with_for_update=True)
        assert package is not None and revision is not None
        revision.state = PlanRevisionState.APPROVED
        revision.approved_at = datetime.now(UTC)
        revision.approved_by_user_id = 42
        package.status = WorkPackageStatus.RUNNING
        package.approved_revision_id = revision.id
        package.running_revision_id = revision.id
        package.cursor_ordinal = 1
        package.version = 3

    async with factory.begin() as session:
        package = await session.get(WorkPackage, result.package_id)
        assert package is not None
        package.managed_goal_id = goal_id
    async with factory() as session:
        link = await session.scalar(
            select(TelegramMessageLink).where(
                TelegramMessageLink.work_package_id == result.package_id,
                TelegramMessageLink.message_role == "work_package_plan",
            )
        )
        assert link is not None
        plan_message_id = link.message_id
    runtime = _runtime(tmp_path)
    overrides = ContinueDiscussionOverrides()
    controls = TelegramControlService(runtime, factory, overrides)
    callback = encode_work_package_callback(
        WorkPackageCallback(
            WorkPackageCallbackKind.REQUEST_REPLAN,
            result.package_id,
            result.revision_number,
            result.content_hash[:8],
        )
    )

    replanning = await controls.accept(
        WorkPackageControlUpdate(
            bot_id="main",
            update_id=70,
            callback_query_id="wp-replan-real",
            callback_data=callback,
            chat_id=-100,
            message_id=plan_message_id,
            message_thread_id=10,
            user_id=42,
        )
    )
    assert replanning.status is IngressStatus.HANDLED
    assert replanning.reason == "request_replan"

    ingress = TelegramIngressService(runtime, factory, overrides)
    message = await ingress.accept_message(
        MessageUpdate(
            bot_id="main",
            update_id=71,
            chat_id=-100,
            message_thread_id=10,
            message_id=902,
            user_id=42,
            text="Оставь готовый первый пункт и раздели оставшуюся работу на два шага",
        )
    )
    assert message.status is IngressStatus.HANDLED

    async with factory() as session:
        package = await session.get(WorkPackage, result.package_id)
        assert package is not None
        revisions = tuple(
            (
                await session.scalars(
                    select(PlanRevision).where(PlanRevision.work_package_id == result.package_id)
                )
            ).all()
        )
        classify = await session.scalar(
            select(TransactionalOutbox)
            .where(TransactionalOutbox.destination == DISCUSSION_CLASSIFY_DESTINATION)
            .order_by(TransactionalOutbox.created_at.desc())
            .limit(1)
        )
    assert package is not None and package.status is WorkPackageStatus.RUNNING
    assert package.pause_reason is None
    assert len(revisions) == 1
    assert classify is not None and classify.payload.get("control_override") is None
    async with factory() as session:
        event = await session.scalar(
            select(TransactionalOutbox).where(
                TransactionalOutbox.destination == "project_lead",
                TransactionalOutbox.payload["wakeup_kind"].as_string() == "planning_requested",
            )
        )
        assert event is not None and event.payload["package_id"] == str(result.package_id)
    await engine.dispose()
