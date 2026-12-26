"""Telegram ``/deploy``: show the target version and queue a safe self-deploy."""

import asyncio
import hashlib
import uuid
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy import update as sql_update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config import RegistryError, RuntimeConfiguration
from vuzol.config.models import TopicConfig, TopicKind
from vuzol.ops.deploy_queue import (
    DeployRequest,
    clear_pending_deploy,
    enqueue_deploy,
    is_deploy_draining,
    read_pending_deploy,
)
from vuzol.storage.models import DeployRequestRow
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.domain import ControlUpdate, IngressResult, IngressStatus, MessageUpdate
from vuzol.telegram.model_command import PROJECT_MODEL_PICKER_ROLE
from vuzol.telegram.projections import telegram_html

DEPLOY_PROJECT_ID = "vuzol"
FALLBACK_REPOSITORY = Path("/srv/vuzol/repo")
_GIT_TIMEOUT_SECONDS = 15
_SUBJECT_LIMIT = 120

QUEUED_TEXT = (
    "⏳ Выкатка поставлена в очередь. Как только текущие задачи в песочницах завершатся, "
    "обновление выкатится само (новые задачи пока придержаны)."
)
CANCELLED_TEXT = "Выкатка отменена."
UNKNOWN_TARGET_TEXT = "Не удалось найти эту версию в репозитории. Отправь /deploy ещё раз."
UNAVAILABLE_TEXT = "Очередь выкатки недоступна: проверь каталог на сервере."

_Buttons = tuple[tuple[tuple[str, str], ...], ...]
_CANCEL_QUEUED: _Buttons = ((("Отменить выкатку", "v3:dp:cancel"),),)


def is_deploy_topic(topic: TopicConfig) -> bool:
    return topic.kind is TopicKind.SYSTEM or (
        topic.kind is TopicKind.PROJECT and topic.project_id == DEPLOY_PROJECT_ID
    )


def deploy_repository_path(runtime: RuntimeConfiguration) -> Path:
    try:
        return runtime.registries.projects.get(DEPLOY_PROJECT_ID).repository_path
    except (RegistryError, LookupError):
        return FALLBACK_REPOSITORY


async def _git(repository: Path, *args: str) -> str | None:
    try:
        process = await asyncio.create_subprocess_exec(
            "git",
            "-c",
            "safe.directory=*",
            "-C",
            str(repository),
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
    except OSError:
        return None
    try:
        stdout, _stderr = await asyncio.wait_for(process.communicate(), _GIT_TIMEOUT_SECONDS)
    except TimeoutError:
        process.kill()
        await process.communicate()
        return None
    if process.returncode != 0:
        return None
    return stdout.decode("utf-8", errors="replace").strip()


async def resolve_commit(repository: Path, ref: str) -> tuple[str, str] | None:
    """Return ``(full SHA, shortened subject)`` for one commit of the repository."""

    sha = await _git(repository, "rev-parse", "--verify", f"{ref}^{{commit}}")
    if sha is None or len(sha) != 40:
        return None
    subject = await _git(repository, "log", "-1", "--format=%s", sha) or ""
    if len(subject) > _SUBJECT_LIMIT:
        subject = subject[: _SUBJECT_LIMIT - 1] + "…"
    return sha, subject


async def _enqueue_card(
    uow: UnitOfWork,
    *,
    inbox_id: uuid.UUID,
    key: str,
    chat_id: int,
    thread_id: int,
    html: str,
    buttons: _Buttons = (),
    message_id: int | None = None,
) -> None:
    await uow.outbox.enqueue(
        destination="telegram",
        operation_type="send_message",
        entity_type="telegram_inbox",
        entity_id=inbox_id,
        idempotency_key=key,
        payload={
            # The model picker role is the existing send-or-edit card with buttons.
            "role": PROJECT_MODEL_PICKER_ROLE,
            "chat_id": chat_id,
            "message_thread_id": thread_id,
            "message_id": message_id,
            "html": html,
            "callback_buttons": buttons,
        },
    )


async def _cancel_approved(uow: UnitOfWork) -> None:
    """Withdraw what the host runner has not claimed yet."""

    assert uow.session is not None
    await uow.session.execute(
        sql_update(DeployRequestRow)
        .where(DeployRequestRow.state == "approved")
        .values(state="cancelled", finished_at=datetime.now(UTC))
    )


async def _command_card(runtime: RuntimeConfiguration) -> tuple[str, _Buttons]:
    if await asyncio.to_thread(is_deploy_draining):
        pending = await asyncio.to_thread(read_pending_deploy)
        version = "" if pending is None else f"\nВерсия: <code>{pending.commit_sha[:12]}</code>"
        return f"<b>Выкатка уже в очереди</b>{version}\n\n{QUEUED_TEXT}", _CANCEL_QUEUED
    target = await resolve_commit(deploy_repository_path(runtime), "HEAD")
    if target is None:
        return "Не удалось определить версию для выкатки.", ()
    sha, subject = target
    html = f"<b>Выкатить обновление?</b>\nВерсия: <code>{sha[:12]}</code>\n{telegram_html(subject)}"
    buttons: _Buttons = (
        (("🚀 Выкатить обновление", f"v3:dp:go:{sha[:12]}"),),
        (("Отмена", "v3:dp:cancel"),),
    )
    return html, buttons


async def handle_deploy_command(
    runtime: RuntimeConfiguration,
    session_factory: async_sessionmaker[AsyncSession],
    update: MessageUpdate,
) -> IngressResult:
    html, buttons = await _command_card(runtime)
    async with UnitOfWork(session_factory) as uow:
        inbox_id, created = await uow.inbox.receive_once(
            source="telegram",
            consumer=f"bot:{update.bot_id}",
            external_event_id=str(update.update_id),
            payload_hash=hashlib.sha256(
                update.model_dump_json(exclude_none=False).encode()
            ).hexdigest(),
        )
        if not created:
            return IngressResult(status=IngressStatus.DUPLICATE)
        await _enqueue_card(
            uow,
            inbox_id=inbox_id,
            key=f"telegram:deploy_card:{inbox_id}",
            chat_id=update.chat_id,
            thread_id=update.message_thread_id,
            html=html,
            buttons=buttons,
        )
        await uow.outbox.enqueue(
            destination="telegram",
            operation_type="delete_message",
            entity_type="telegram_inbox",
            entity_id=inbox_id,
            idempotency_key=f"telegram:delete_command:{update.chat_id}:{update.message_id}",
            payload={
                "role": "user_command_delete",
                "chat_id": update.chat_id,
                "message_thread_id": update.message_thread_id,
                "message_id": update.message_id,
            },
        )
        await uow.inbox.mark_processed(inbox_id, entity_type="telegram_command", entity_id=inbox_id)
    return IngressResult(status=IngressStatus.HANDLED)


async def apply_deploy_control(
    runtime: RuntimeConfiguration,
    session_factory: async_sessionmaker[AsyncSession],
    update: ControlUpdate,
) -> IngressResult:
    """Queue or cancel a deploy. The caller has authorized the user and the topic."""

    assert update.message_thread_id is not None and update.message_id is not None
    async with UnitOfWork(session_factory) as uow:
        inbox_id, created = await uow.inbox.receive_once(
            source="telegram_callback",
            consumer=f"bot:{update.bot_id}",
            external_event_id=str(update.update_id),
            payload_hash=hashlib.sha256(update.model_dump_json().encode()).hexdigest(),
        )
        if not created:
            return IngressResult(status=IngressStatus.DUPLICATE)
        buttons: _Buttons = ()
        try:
            if update.action_kind == "deploy_go":
                target = (
                    None
                    if update.deploy_sha is None
                    else await resolve_commit(deploy_repository_path(runtime), update.deploy_sha)
                )
                # A ref named like the short SHA must not redirect the button.
                if target is None or not target[0].startswith(str(update.deploy_sha)):
                    await uow.inbox.mark_processed(
                        inbox_id, entity_type="telegram_command", entity_id=inbox_id
                    )
                    return IngressResult(
                        status=IngressStatus.REJECTED, reason="deploy_target_unknown"
                    )
                request = DeployRequest(
                    id=uuid.uuid4(),
                    commit_sha=target[0],
                    requested_by_user_id=update.user_id,
                    requested_at=datetime.now(UTC).isoformat(),
                    chat_id=update.chat_id,
                    thread_id=update.message_thread_id,
                )
                # Written before the commit: the runner waits for the approved row, so a
                # rolled back approval never deploys.
                await asyncio.to_thread(enqueue_deploy, request)
                await _cancel_approved(uow)
                assert uow.session is not None
                uow.session.add(
                    DeployRequestRow(
                        id=request.id,
                        commit_sha=request.commit_sha,
                        requested_by_user_id=update.user_id,
                        chat_id=update.chat_id,
                        thread_id=update.message_thread_id,
                    )
                )
                html, buttons, reason = QUEUED_TEXT, _CANCEL_QUEUED, "deploy_queued"
            else:
                await asyncio.to_thread(clear_pending_deploy)
                await _cancel_approved(uow)
                html, reason = CANCELLED_TEXT, "deploy_cancelled"
        except OSError:
            await uow.inbox.mark_processed(
                inbox_id, entity_type="telegram_command", entity_id=inbox_id
            )
            return IngressResult(status=IngressStatus.REJECTED, reason="deploy_queue_unavailable")
        await _enqueue_card(
            uow,
            inbox_id=inbox_id,
            key=f"telegram:deploy:{update.callback_query_id}",
            chat_id=update.chat_id,
            thread_id=update.message_thread_id,
            message_id=update.message_id,
            html=html,
            buttons=buttons,
        )
        await uow.inbox.mark_processed(inbox_id, entity_type="telegram_command", entity_id=inbox_id)
    return IngressResult(status=IngressStatus.HANDLED, reason=reason)
