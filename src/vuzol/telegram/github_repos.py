"""Telegram confirmation cards and button callbacks for private GitHub repository creation."""

from __future__ import annotations

import hashlib
import uuid
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.ops.github_publisher import GITHUB_PUBLISH_DESTINATION
from vuzol.storage.models import GitHubRepoRequest
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.domain import ControlUpdate, IngressResult, IngressStatus
from vuzol.telegram.model_command import PROJECT_MODEL_PICKER_ROLE
from vuzol.telegram.projections import telegram_html

PROPOSAL_TTL = timedelta(hours=24)
RUNNING_TEXT = "⏳ Создаю приватный репозиторий и отправляю код…"
CANCELLED_TEXT = "Создание репозитория отменено."
DECIDED_TEXT = "По этому запросу решение уже принято."
EXPIRED_TEXT = "Карточке больше суток. Попроси лида прислать новый запрос."

_Buttons = tuple[tuple[tuple[str, str], ...], ...]


def proposal_html(
    request: GitHubRepoRequest,
    *,
    owner: str,
    commits_count: int,
    files_count: int,
    branch_label: str,
) -> str:
    slug = f"{owner}/{request.repo_name}"
    return (
        f"🐙 <b>Создать приватный репозиторий <code>{telegram_html(slug)}</code>?</b>\n\n"
        f"<b>Что уйдёт на GitHub:</b> {telegram_html(branch_label)}, "
        f"коммитов: {commits_count}, файлов: {files_count}, "
        f"коммит <code>{telegram_html(request.approved_commit[:7])}</code>\n"
        "<b>Проверка секретов:</b> чисто (вся история)\n"
        "<b>Дальше:</b> принятые результаты и CI-ветка смогут отправляться туда автоматически.\n\n"
        f"<b>Зачем, по словам лида:</b> {telegram_html(request.reason)}"
    )


def proposal_buttons(request_id: uuid.UUID) -> _Buttons:
    return (
        (
            ("✅ Создать приватный репозиторий", f"v3:gh:go:{request_id.hex}"),
            ("❌ Отмена", f"v3:gh:no:{request_id.hex}"),
        ),
    )


async def _enqueue_card(
    uow: UnitOfWork,
    request: GitHubRepoRequest,
    *,
    key: str,
    html: str,
    buttons: _Buttons = (),
    message_id: int | None = None,
) -> None:
    await uow.outbox.enqueue(
        destination="telegram",
        operation_type="send_message",
        entity_type="github_repo_request",
        entity_id=request.id,
        idempotency_key=key,
        payload={
            "role": PROJECT_MODEL_PICKER_ROLE,
            "chat_id": request.chat_id,
            "message_thread_id": request.thread_id,
            "message_id": message_id,
            "html": html,
            "callback_buttons": buttons,
        },
    )


async def enqueue_github_proposal_card(
    uow: UnitOfWork,
    request: GitHubRepoRequest,
    *,
    owner: str,
    commits_count: int,
    files_count: int,
    branch_label: str,
) -> None:
    await _enqueue_card(
        uow,
        request,
        key=f"telegram:github_repo:{request.id}:proposal",
        html=proposal_html(
            request,
            owner=owner,
            commits_count=commits_count,
            files_count=files_count,
            branch_label=branch_label,
        ),
        buttons=proposal_buttons(request.id),
    )


async def apply_github_repo_control(
    session_factory: async_sessionmaker[AsyncSession],
    update: ControlUpdate,
    *,
    project_id: str,
) -> IngressResult:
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
            inbox_id, entity_type="github_repo_request", entity_id=update.github_repo_id
        )
    if result.reason == "github_repo_cancelled" and update.github_repo_id is not None:
        from vuzol.leadership.github import after_owner_cancel

        await after_owner_cancel(session_factory, update.github_repo_id)
    return result


async def _decide(uow: UnitOfWork, update: ControlUpdate, project_id: str) -> IngressResult:
    assert uow.session is not None
    request = await uow.session.get(GitHubRepoRequest, update.github_repo_id, with_for_update=True)
    if (
        request is None
        or request.project_id != project_id
        or (request.chat_id, request.thread_id) != (update.chat_id, update.message_thread_id)
        or request.owner_user_id != update.user_id
    ):
        return IngressResult(status=IngressStatus.REJECTED, reason="outside_scope")
    if request.state != "proposed":
        return IngressResult(status=IngressStatus.DUPLICATE, reason="github_repo_decided")
    name = telegram_html(request.repo_name)
    if update.action_kind == "github_repo_go":
        if datetime.now(UTC) - request.created_at > PROPOSAL_TTL:
            return IngressResult(status=IngressStatus.REJECTED, reason="github_repo_expired")
        request.state = "approved"
        await uow.outbox.enqueue(
            destination=GITHUB_PUBLISH_DESTINATION,
            operation_type="create_and_push",
            entity_type="github_repo_request",
            entity_id=request.id,
            idempotency_key=f"gh:create:{request.id}",
            payload={
                "request_id": str(request.id),
                "project_id": request.project_id,
                "goal_id": str(request.goal_id),
                "approved_commit": request.approved_commit,
                "chat_id": request.chat_id,
                "thread_id": request.thread_id,
            },
        )
        html, reason = f"🐙 <b>{name}</b>\n{RUNNING_TEXT}", "github_repo_queued"
    else:
        request.state = "cancelled"
        html, reason = f"❌ <b>{name}</b>\n{CANCELLED_TEXT}", "github_repo_cancelled"
    request.decided_by_user_id = update.user_id
    request.decided_at = datetime.now(UTC)
    request.card_message_id = update.message_id
    await _enqueue_card(
        uow,
        request,
        key=f"telegram:github_repo:{request.id}:{request.state}",
        html=html,
        buttons=(),
        message_id=update.message_id,
    )
    return IngressResult(status=IngressStatus.HANDLED, reason=reason)
