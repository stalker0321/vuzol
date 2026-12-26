"""Confirmation card and buttons of one server operation a project lead proposed."""

import asyncio
import hashlib
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config.models import TopicConfig, TopicKind
from vuzol.ops.server_ops import (
    ApprovedServerOp,
    OpRisk,
    ServerOp,
    ServerOpError,
    enqueue_approved_op,
    server_op_in_scope,
    validate_server_op,
)
from vuzol.storage.models import ServerOpRequest
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.domain import ControlUpdate, IngressResult, IngressStatus
from vuzol.telegram.model_command import PROJECT_MODEL_PICKER_ROLE
from vuzol.telegram.projections import telegram_html

RUNNING_TEXT = "⏳ Выполняю..."
CANCELLED_TEXT = "Операция отменена."
DECIDED_TEXT = "По этой операции решение уже принято."
UNAVAILABLE_TEXT = "Очередь операций недоступна: проверь каталог на сервере."
EXPIRED_TEXT = "Карточке больше суток, операция не запущена. Попроси лида прислать новую."

# What the lead saw a day ago may no longer hold.
PROPOSAL_TTL = timedelta(hours=24)

_Buttons = tuple[tuple[tuple[str, str], ...], ...]


_RISK_LABELS: dict[OpRisk, str] = {
    "read_only": "👁 только чтение",
    "mutating": "⚠️ меняет состояние сервера",
}


def is_server_ops_topic(topic: TopicConfig) -> bool:
    return topic.kind is TopicKind.PROJECT and topic.project_id is not None


def proposal_html(operation: ServerOp, reason: str) -> str:
    # Everything but the reason comes from the catalog; the reason is the model's own text.
    return (
        f"🛠 <b>{telegram_html(operation.title)}</b>\n\n"
        f"<b>Что будет сделано:</b> {telegram_html(operation.preview)}\n\n"
        f"<b>Риск:</b> {_RISK_LABELS[operation.risk]}\n"
        f"<b>Проверка:</b> {telegram_html(operation.verification_probe)}\n"
        f"<b>Откат:</b> {telegram_html(operation.rollback_hint)}\n\n"
        f"<b>Зачем, по словам лида:</b> {telegram_html(reason)}"
    )


def proposal_buttons(request_id: uuid.UUID) -> _Buttons:
    return (
        (
            ("✅ Выполнить", f"v3:so:go:{request_id.hex}"),
            ("❌ Отмена", f"v3:so:no:{request_id.hex}"),
        ),
    )


async def _enqueue_card(
    uow: UnitOfWork,
    request: ServerOpRequest,
    *,
    key: str,
    html: str,
    buttons: _Buttons = (),
    message_id: int | None = None,
) -> None:
    await uow.outbox.enqueue(
        destination="telegram",
        operation_type="send_message",
        entity_type="server_op_request",
        entity_id=request.id,
        idempotency_key=key,
        payload={
            # The model picker role is the existing send-or-edit card with buttons.
            "role": PROJECT_MODEL_PICKER_ROLE,
            "chat_id": request.chat_id,
            "message_thread_id": request.thread_id,
            "message_id": message_id,
            "html": html,
            "callback_buttons": buttons,
        },
    )


async def enqueue_proposal_card(
    uow: UnitOfWork, request: ServerOpRequest, operation: ServerOp
) -> None:
    await _enqueue_card(
        uow,
        request,
        key=f"telegram:server_op:{request.id}:proposal",
        html=proposal_html(operation, request.reason),
        buttons=proposal_buttons(request.id),
    )


async def apply_server_op_control(
    session_factory: async_sessionmaker[AsyncSession], update: ControlUpdate, *, project_id: str
) -> IngressResult:
    """Approve or cancel one proposal of the topic's project.

    The caller has authorized the user and the topic.
    """

    async with UnitOfWork(session_factory) as uow:
        assert uow.session is not None
        inbox_id, created = await uow.inbox.receive_once(
            source="telegram_callback",
            consumer=f"bot:{update.bot_id}",
            external_event_id=str(update.update_id),
            payload_hash=hashlib.sha256(update.model_dump_json().encode()).hexdigest(),
        )
        if not created:
            return IngressResult(status=IngressStatus.DUPLICATE)
        result = await _decide(uow, update, project_id)
        await uow.inbox.mark_processed(
            inbox_id, entity_type="server_op_request", entity_id=update.server_op_id
        )
    if result.reason == "server_op_cancelled" and update.server_op_id is not None:
        from vuzol.leadership.server_ops import after_owner_cancel

        await after_owner_cancel(session_factory, update.server_op_id)
    return result


async def _decide(uow: UnitOfWork, update: ControlUpdate, project_id: str) -> IngressResult:
    assert uow.session is not None
    # The row lock serializes two presses: the second one sees the first decision.
    request = await uow.session.get(ServerOpRequest, update.server_op_id, with_for_update=True)
    if (
        request is None
        or request.project_id != project_id
        or not server_op_in_scope(project_id, request.op_id)
        or (request.chat_id, request.thread_id) != (update.chat_id, update.message_thread_id)
        or request.owner_user_id != update.user_id
    ):
        return IngressResult(status=IngressStatus.REJECTED, reason="outside_scope")
    if request.state != "proposed":
        return IngressResult(status=IngressStatus.DUPLICATE, reason="server_op_decided")
    title = telegram_html(request.title)
    if update.action_kind == "server_op_go":
        if datetime.now(UTC) - request.created_at > PROPOSAL_TTL:
            # Left as proposed: the cancel button still works, and a new proposal of the same
            # operation replaces this one.
            return IngressResult(status=IngressStatus.REJECTED, reason="server_op_expired")
        try:
            operation = validate_server_op(request.op_id, request.params)
            approved = ApprovedServerOp.model_validate(
                {"id": request.id, "op_id": operation.op_id, "params": operation.params}
            )
            # Written before the commit: the runner waits until the row says approved, so a
            # rolled back approval never runs.
            await asyncio.to_thread(enqueue_approved_op, approved)
        except (ServerOpError, OSError):
            return IngressResult(status=IngressStatus.REJECTED, reason="server_op_unavailable")
        request.state = "approved"
        html, reason = f"🛠 <b>{title}</b>\n{RUNNING_TEXT}", "server_op_queued"
    else:
        request.state = "cancelled"
        html, reason = f"❌ <b>{title}</b>\n{CANCELLED_TEXT}", "server_op_cancelled"
    request.decided_by_user_id = update.user_id
    request.decided_at = datetime.now(UTC)
    request.card_message_id = update.message_id
    await _enqueue_card(
        uow,
        request,
        key=f"telegram:server_op:{request.id}:decision",
        html=html,
        message_id=update.message_id,
    )
    return IngressResult(status=IngressStatus.HANDLED, reason=reason)
