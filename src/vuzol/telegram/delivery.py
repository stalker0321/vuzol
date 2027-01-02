"""Fenced Telegram outbox dispatch from canonical PostgreSQL state."""

import asyncio
import uuid
from collections.abc import Iterable, Sequence
from contextlib import suppress
from dataclasses import dataclass, field, replace
from enum import StrEnum
from typing import Protocol

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter, TelegramError, TimedOut

from vuzol.config import TopicKind, TopicRegistry
from vuzol.config.registries import ProfileRegistry, ProjectRegistry
from vuzol.execution.artifacts import ArtifactError, ArtifactStore
from vuzol.execution.detached_runs import CARD_ROLE
from vuzol.execution.paths import PathViolation
from vuzol.interpretation.discussion import (
    DISCUSSION_REPLY_DESTINATION,
    DISCUSSION_THINKING_ROLE,
)
from vuzol.leadership.auto_start import is_cleared
from vuzol.leadership.persistence import ManagedGoal
from vuzol.observability import get_logger
from vuzol.projects.executor_preference import format_preference_label, load_preference
from vuzol.storage.errors import LeaseLost
from vuzol.storage.leasing import (
    claim_outbox_item,
    complete_outbox_item,
    dead_letter_outbox_item,
    defer_outbox_item,
    mark_outbox_ambiguous,
    retry_outbox_item,
)
from vuzol.storage.models import (
    Artifact,
    ConversationTurn,
    DetachedRun,
    Interpretation,
    MaterializationLink,
    ProjectDiscussionSession,
    ProjectNamingRequest,
    ProjectProvisioning,
    Task,
    TelegramIntakeMessage,
    TelegramMessageLink,
    TopicMapping,
    TransactionalOutbox,
    WorkPackage,
    Worktree,
)
from vuzol.storage.records import OutboxLeaseToken
from vuzol.storage.repositories.delivery import OutboxRepository
from vuzol.storage.types import (
    ArtifactStorageState,
    ConversationTurnRole,
    ConversationTurnSource,
    DeliveryStatus,
    TaskStatus,
    WorkPackageStatus,
)
from vuzol.telegram.browser_photos import BROWSER_PHOTO_ROLE, load_browser_photo
from vuzol.telegram.formatting import (
    telegram_answer_rich_html,
    telegram_markdown_parts,
    telegram_rich_html,
)
from vuzol.telegram.layout import (
    HELP_CARD_ROLE,
    HISTORY_TOPIC_KIND,
    STATUS_DASHBOARD_TOPIC_KIND,
    build_help_card,
)
from vuzol.telegram.model_command import PROJECT_MODEL_CONFIRM_ROLE, PROJECT_MODEL_PICKER_ROLE
from vuzol.telegram.projections import (
    PROJECT_STATUS_DASHBOARD_ROLE,
    TASK_CONTROL_SNAPSHOT_NOTE,
    TASK_HISTORY_ROLE,
    LostTelegramResponse,
    RichMessageRejected,
    TelegramClient,
    build_approval_card,
    build_project_status_dashboard,
    build_status_card,
    build_task_history_report,
    retire_plan_cards,
    telegram_html,
)
from vuzol.telegram.tracing import (
    INTERPRETER_TRACE_KIND,
    ORCHESTRATION_TRACE_ROLE,
    build_interpreter_trace_html,
    interpreter_trace_is_anomalous,
    should_deliver_orchestration_trace,
)
from vuzol.telegram.work_package_projections import (
    WORK_PACKAGE_ACTION_ROLE,
    WORK_PACKAGE_DETAIL_ROLE,
    WORK_PACKAGE_PLAN_ROLE,
    WORK_PACKAGE_PROJECTION_DESTINATION,
    WORK_PACKAGE_STATUS_ROLE,
    WorkPackageCard,
    WorkPackageProjectionError,
    build_work_package_action_card,
    build_work_package_detail_card,
    build_work_package_plan_card,
    build_work_package_status_card,
    enqueue_project_topic_idle,
)

TELEGRAM_DESTINATIONS = frozenset({"telegram", WORK_PACKAGE_PROJECTION_DESTINATION})


class DeliveryAction(StrEnum):
    SEND_DOCUMENT = "send_document"
    SEND_PHOTO = "send_photo"
    SEND_STATUS = "send_status"
    EDIT_STATUS = "edit_status"
    EDIT_MESSAGE = "edit_message"
    EDIT_REPLY_MARKUP = "edit_reply_markup"
    SEND_CLARIFICATION = "send_clarification"
    SEND_PROJECT_WELCOME = "send_project_welcome"
    SEND_PROJECT_NAMES = "send_project_names"
    SEND_MODEL_PICKER = "send_model_picker"
    SEND_HELP = "send_help"
    SEND_DISCUSSION_REPLY = "send_discussion_reply"
    DELETE_MESSAGE = "delete_message"
    NOOP = "noop"


@dataclass(frozen=True, slots=True)
class PreparedDelivery:
    action: DeliveryAction
    chat_id: int
    thread_id: int | None
    html: str = ""
    fallback_html: str | None = None
    task_id: uuid.UUID | None = None
    run_id: uuid.UUID | None = None
    step_id: uuid.UUID | None = None
    revision: int | None = None
    link_id: uuid.UUID | None = None
    message_id: int | None = None
    buttons: tuple[str, ...] = ()
    approval_id: uuid.UUID | None = None
    message_role: str | None = None
    callback_buttons: tuple[tuple[tuple[str, str], ...], ...] = ()
    work_package_id: uuid.UUID | None = None
    plan_revision_id: uuid.UUID | None = None
    control_status_generation: int | None = None
    pin_after_send: bool = False
    # The revision is a content hash, not an ordered counter: store it as delivered.
    content_revision: bool = False
    project_id: str | None = None
    discussion_parts: tuple[tuple[str, str], ...] = ()
    discussion_part_index: int = 0
    rich_html: str | None = None
    document_content: bytes = field(default=b"", repr=False)
    document_filename: str = ""
    photo: bytes = field(default=b"", repr=False)
    disable_notification: bool = False
    detached_run_id: uuid.UUID | None = None


class PermanentDeliveryError(RuntimeError):
    """A safe, categorized delivery failure that must not be retried."""

    def __init__(self, category: str) -> None:
        super().__init__(category)
        self.category = category


async def _prepare_attention(
    session: AsyncSession,
    item: TransactionalOutbox,
    topics: TopicRegistry | None,
    projects: ProjectRegistry | None,
) -> PreparedDelivery:
    from vuzol.telegram.attention import ATTENTION_REASONS, attention_text, project_message_url

    data = item.payload
    chat_id, thread_id = int(data["chat_id"]), int(data["project_thread_id"])
    destination = topics.system_topic(chat_id, TopicKind.APPROVALS) if topics else None
    attention_thread = (
        destination.message_thread_id if destination and destination.enabled else None
    )
    if attention_thread is None:
        attention_thread = await session.scalar(
            select(TopicMapping.message_thread_id).where(
                TopicMapping.chat_id == chat_id,
                TopicMapping.topic_kind == TopicKind.APPROVALS.value,
                TopicMapping.enabled.is_(True),
            )
        )
    if attention_thread is None:
        raise PermanentDeliveryError("approval_topic_missing")
    topic = (
        next(
            (t for t in topics.items() if (t.chat_id, t.message_thread_id) == (chat_id, thread_id)),
            None,
        )
        if topics
        else None
    )
    name = topic.display_name if topic else None
    if not name and projects:
        name = projects.get(data["project_id"]).display_name
    target = data["target"]
    conditions = [
        TelegramMessageLink.chat_id == chat_id,
        TelegramMessageLink.message_thread_id == thread_id,
    ]
    for key, value in target.items():
        column = getattr(TelegramMessageLink, key)
        conditions.append(column == (value if key == "message_role" else uuid.UUID(value)))
    message_id = await session.scalar(
        select(TelegramMessageLink.message_id)
        .where(*conditions)
        .order_by(TelegramMessageLink.created_at.desc())
        .limit(1)
    )
    resolved = bool(data["resolved"]) or bool(
        await session.scalar(
            select(TransactionalOutbox.id).where(
                TransactionalOutbox.destination == "telegram",
                TransactionalOutbox.idempotency_key == data["projection_role"] + ":resolved",
            )
        )
    )
    # Reuse the fenced, ordered in-place projection path; no second delivery mechanism.
    projection = TransactionalOutbox(
        destination="telegram",
        operation_type="send_message",
        payload={
            "role": "chat_notice",
            "chat_id": chat_id,
            "message_thread_id": attention_thread,
            "html": attention_text(
                data["reason"],
                name or "Проект",
                resolved=resolved,
                detail=data.get("detail"),
            ),
            "projection_role": data["projection_role"],
            "revision": data["revision"],
            "callback_buttons": []
            if resolved
            else [[("Открыть", project_message_url(chat_id, thread_id, message_id))]],
        },
    )
    prepared = await _prepare_delivery(session, projection)
    icon, _ = ATTENTION_REASONS.get(data["reason"], ATTENTION_REASONS["waiting"])
    return replace(prepared, disable_notification=resolved or icon == "✅" or data["revision"] > 1)


class DeliveryRunner(Protocol):
    async def deliver_one(self) -> bool: ...


async def prepare_delivery(
    session: AsyncSession,
    item: TransactionalOutbox,
    topics: TopicRegistry | None = None,
    projects: ProjectRegistry | None = None,
    profiles: ProfileRegistry | None = None,
    trace_enabled: bool = True,
    trace_sample_percent: int = 100,
    trace_always_include_anomalies: bool = True,
    rich_messages: bool = False,
    artifacts: ArtifactStore | None = None,
    project_lead_enabled: bool = False,
) -> PreparedDelivery:
    prepared = await _prepare_delivery(
        session,
        item,
        topics,
        projects,
        profiles,
        trace_enabled,
        trace_sample_percent,
        trace_always_include_anomalies,
        rich_messages,
        artifacts,
        project_lead_enabled,
    )
    if (
        item.payload.get("role") == "attention"
        or prepared.thread_id is None
        or prepared.action in {DeliveryAction.NOOP, DeliveryAction.DELETE_MESSAGE}
    ):
        return prepared
    topic = (
        next(
            (
                t
                for t in topics.items()
                if (t.chat_id, t.message_thread_id) == (prepared.chat_id, prepared.thread_id)
            ),
            None,
        )
        if topics
        else None
    )
    project_topic = topic is not None and topic.kind is TopicKind.PROJECT
    if topic is None:
        project_topic = bool(
            await session.scalar(
                select(TopicMapping.id).where(
                    TopicMapping.chat_id == prepared.chat_id,
                    TopicMapping.message_thread_id == prepared.thread_id,
                    TopicMapping.topic_kind == TopicKind.PROJECT.value,
                )
            )
        )
    return replace(prepared, disable_notification=project_topic)


async def _prepare_delivery(
    session: AsyncSession,
    item: TransactionalOutbox,
    topics: TopicRegistry | None = None,
    projects: ProjectRegistry | None = None,
    profiles: ProfileRegistry | None = None,
    trace_enabled: bool = True,
    trace_sample_percent: int = 100,
    trace_always_include_anomalies: bool = True,
    rich_messages: bool = False,
    artifacts: ArtifactStore | None = None,
    project_lead_enabled: bool = False,
) -> PreparedDelivery:
    role = item.payload.get("role")
    if role == "attention":
        return await _prepare_attention(session, item, topics, projects)
    if getattr(item, "destination", "telegram") == WORK_PACKAGE_PROJECTION_DESTINATION:
        return await _prepare_work_package_projection(session, item)
    if item.operation_type == "edit_reply_markup" and role == "think_handoff_confirmation":
        return _prepare_think_handoff_markup(item)
    if item.operation_type not in {"send_message", "delete_message"}:
        raise PermanentDeliveryError("unsupported_telegram_operation")
    if role == "task_result_archive":
        return await _prepare_task_result_archive(session, item, artifacts)
    if role == "lead_file_delivery":
        return _prepare_lead_file_delivery(item, artifacts)
    if role == BROWSER_PHOTO_ROLE:
        return await _prepare_browser_photo(session, item)
    if item.operation_type == "delete_message" and role == "user_command_delete":
        return _prepare_command_delete(item)
    if role == HELP_CARD_ROLE:
        return _prepare_help_card(item)
    if role == "chat_failure":
        return await _prepare_chat_failure(session, item)
    if role == "task_control_snapshot":
        return await _prepare_task_control_snapshot(session, item)
    if role in _NOTICE_ROLES:
        return await _prepare_notice(session, item)
    if role in {PROJECT_MODEL_PICKER_ROLE, PROJECT_MODEL_CONFIRM_ROLE}:
        return _prepare_project_model_message(item)
    if role == CARD_ROLE:
        return await _prepare_detached_run_card(session, item)
    if role == "secret_ingress":
        return _prepare_secret_ingress(item)
    if role == PROJECT_STATUS_DASHBOARD_ROLE:
        return await _prepare_project_status_dashboard(
            session,
            item,
            topics=topics,
            projects=projects,
            profiles=profiles,
            rich_messages=rich_messages,
        )
    if role == TASK_HISTORY_ROLE:
        return await _prepare_task_history_report(session, item, topics=topics, projects=projects)
    if role == ORCHESTRATION_TRACE_ROLE:
        return await _prepare_orchestration_trace(
            session,
            item,
            topics=topics,
            trace_enabled=trace_enabled,
            trace_sample_percent=trace_sample_percent,
            trace_always_include_anomalies=trace_always_include_anomalies,
        )
    if role == DISCUSSION_REPLY_DESTINATION:
        return await _prepare_discussion_reply(
            session, item, rich_messages=rich_messages, project_lead_enabled=project_lead_enabled
        )
    if role == DISCUSSION_THINKING_ROLE:
        return await _prepare_discussion_thinking(session, item)
    if item.linked_entity_type == "project_naming":
        return await _prepare_project_naming(session, item)
    if item.linked_entity_type == "project_provisioning":
        return await _prepare_project_welcome(session, item)
    return await _prepare_task_projection(session, item, topics)


_NOTICE_ROLES = frozenset({"project_import_prompt", "project_source_confirmation", "chat_notice"})
_LEAD_PROJECTION_PREFIXES = ("ls:", "la:", "lf:", "lm:", "lq:", "td:")
_TASK_PROJECTION_ROLES = frozenset({"intake_ack", "approval_card"})

_CallbackRows = tuple[tuple[tuple[str, str], ...], ...]


def _callback_rows(rows: Iterable[Iterable[Sequence[object]]]) -> _CallbackRows:
    return tuple(tuple((str(label), str(data)) for label, data in row) for row in rows)


def _prepare_think_handoff_markup(item: TransactionalOutbox) -> PreparedDelivery:
    return PreparedDelivery(
        DeliveryAction.EDIT_REPLY_MARKUP,
        chat_id=int(item.payload["chat_id"]),
        thread_id=int(item.payload["message_thread_id"]),
        message_id=int(item.payload["message_id"]),
        callback_buttons=_callback_rows(item.payload["callback_buttons"]),
    )


async def _prepare_task_result_archive(
    session: AsyncSession, item: TransactionalOutbox, artifacts: ArtifactStore | None
) -> PreparedDelivery:
    artifact = await session.get(Artifact, item.linked_entity_id)
    task = None if artifact is None else await session.get(Task, artifact.task_id)
    worktree = (
        None
        if artifact is None
        else await session.scalar(
            select(Worktree).where(
                Worktree.task_id == artifact.task_id, Worktree.run_id == artifact.run_id
            )
        )
    )
    if (
        artifacts is None
        or item.linked_entity_type != "artifact"
        or artifact is None
        or artifact.artifact_type != "candidate_source_archive"
        or artifact.media_type != "application/zip"
        or artifact.storage_state is not ArtifactStorageState.AVAILABLE
        or task is None
        or task.ingress_source != "chat_work"
        or task.source_chat_id is None
        or task.source_thread_id is None
        or str(task.id) != item.payload.get("task_id")
        or worktree is None
        or worktree.result_commit != item.payload.get("source_commit")
    ):
        raise PermanentDeliveryError("candidate_archive_binding_invalid")
    try:
        content = artifacts.read_verified(artifact.content_uri, artifact.content_hash)
        if len(content) != artifact.size_bytes or len(content) > artifacts.max_bytes:
            raise ArtifactError("candidate archive size differs")
    except (ArtifactError, PathViolation, OSError):
        raise PermanentDeliveryError("candidate_archive_bytes_invalid") from None
    return PreparedDelivery(
        DeliveryAction.SEND_DOCUMENT,
        chat_id=task.source_chat_id,
        thread_id=task.source_thread_id,
        task_id=task.id,
        run_id=artifact.run_id,
        step_id=artifact.step_id,
        message_role="task_result_archive",
        html="Сделано: подготовлен кандидат сайта после независимых проверок и ревью.",
        document_content=content,
        document_filename=f"candidate-{task.public_task_number or task.id}.zip",
    )


_LEAD_FILE_MAX_BYTES = 48 * 1024 * 1024


def _prepare_lead_file_delivery(
    item: TransactionalOutbox, artifacts: ArtifactStore | None
) -> PreparedDelivery:
    from vuzol.execution.paths import contained

    if artifacts is None:
        raise PermanentDeliveryError("lead_file_delivery_artifacts_unconfigured")
    try:
        chat_id = int(item.payload["chat_id"])
        thread_id = int(item.payload["message_thread_id"])
        rel_path = str(item.payload["delivery_rel_path"])
        expected_sha = str(item.payload["sha256"])
        filename = str(item.payload["filename"])
        caption = str(item.payload.get("caption") or "")
    except (KeyError, TypeError, ValueError) as error:
        raise PermanentDeliveryError("lead_file_delivery_payload_invalid") from error
    if not rel_path.startswith("deliveries/") or not filename:
        raise PermanentDeliveryError("lead_file_delivery_payload_invalid")
    deliveries_root = artifacts.root / "deliveries"
    try:
        file_path = contained(deliveries_root, artifacts.root / rel_path, must_exist=True)
        if not file_path.is_file():
            raise PermanentDeliveryError("lead_file_delivery_missing")
        size_bytes = file_path.stat().st_size
        if size_bytes <= 0 or size_bytes > _LEAD_FILE_MAX_BYTES:
            raise PermanentDeliveryError("lead_file_delivery_size_invalid")
        content = file_path.read_bytes()
    except (PathViolation, OSError):
        raise PermanentDeliveryError("lead_file_delivery_bytes_invalid") from None
    import hashlib

    if hashlib.sha256(content).hexdigest() != expected_sha:
        raise PermanentDeliveryError("lead_file_delivery_hash_mismatch")
    return PreparedDelivery(
        DeliveryAction.SEND_DOCUMENT,
        chat_id=chat_id,
        thread_id=thread_id,
        message_role="lead_file_delivery",
        html=telegram_html(caption) if caption else "",
        document_content=content,
        document_filename=filename,
    )


async def _prepare_browser_photo(
    session: AsyncSession, item: TransactionalOutbox
) -> PreparedDelivery:
    try:
        photo, caption = await load_browser_photo(session, item)
        return PreparedDelivery(
            DeliveryAction.SEND_PHOTO,
            chat_id=int(item.payload["chat_id"]),
            thread_id=int(item.payload["message_thread_id"]),
            html=caption,
            message_role=BROWSER_PHOTO_ROLE,
            photo=photo,
        )
    except (KeyError, TypeError, ValueError):
        raise PermanentDeliveryError("browser_photo_invalid") from None


def _never_sent(error: NetworkError) -> bool:
    """No connection was made, so Telegram cannot have accepted anything."""
    return isinstance(
        error.__cause__, (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout)
    )


def _prepare_command_delete(item: TransactionalOutbox) -> PreparedDelivery:
    try:
        chat_id = int(item.payload["chat_id"])
        message_id = int(item.payload["message_id"])
    except (KeyError, TypeError, ValueError) as error:
        raise PermanentDeliveryError("invalid_command_delete_payload") from error
    thread_id = item.payload.get("message_thread_id")
    return PreparedDelivery(
        DeliveryAction.DELETE_MESSAGE,
        chat_id=chat_id,
        thread_id=int(thread_id) if thread_id is not None else None,
        message_id=message_id,
    )


def _prepare_help_card(item: TransactionalOutbox) -> PreparedDelivery:
    try:
        chat_id = int(item.payload["chat_id"])
        thread_id = int(item.payload["message_thread_id"])
        topic_kind = TopicKind(str(item.payload["topic_kind"]))
    except (KeyError, TypeError, ValueError) as error:
        raise PermanentDeliveryError("invalid_help_payload") from error
    return PreparedDelivery(
        DeliveryAction.SEND_HELP,
        chat_id=chat_id,
        thread_id=thread_id,
        html=build_help_card(topic_kind),
        message_role=HELP_CARD_ROLE,
    )


async def _prepare_chat_failure(
    session: AsyncSession, item: TransactionalOutbox
) -> PreparedDelivery:
    from vuzol.discussion.chat_recovery import failure_role

    task = await session.get(Task, item.linked_entity_id)
    if task is None or task.task_type != "discussion_agent_internal":
        raise PermanentDeliveryError("chat_failure_target_invalid")
    return PreparedDelivery(
        DeliveryAction.SEND_DISCUSSION_REPLY,
        chat_id=int(item.payload["chat_id"]),
        thread_id=int(item.payload["message_thread_id"]),
        html=str(item.payload["html"]),
        task_id=task.id,
        message_role=failure_role(task.id),
        callback_buttons=((("Ещё раз", f"v1:chat_retry:{task.id}"),),)
        if item.payload.get("retry_allowed")
        else (),
    )


async def _prepare_task_control_snapshot(
    session: AsyncSession, item: TransactionalOutbox
) -> PreparedDelivery:
    task = await session.get(Task, item.linked_entity_id)
    if (
        task is None
        or task.source_chat_id is None
        or task.source_thread_id is None
        or (task.user_id, task.source_chat_id, task.source_thread_id)
        != (
            item.payload.get("user_id"),
            item.payload.get("chat_id"),
            item.payload.get("message_thread_id"),
        )
    ):
        raise PermanentDeliveryError("task_control_snapshot_scope_mismatch")
    card = await build_status_card(session, task.id)
    return PreparedDelivery(
        DeliveryAction.SEND_STATUS,
        chat_id=task.source_chat_id,
        thread_id=task.source_thread_id,
        html=TASK_CONTROL_SNAPSHOT_NOTE + card.html,
        task_id=task.id,
        revision=card.revision,
        buttons=card.buttons,
        approval_id=card.approval_id,
        callback_buttons=card.callback_buttons,
        message_role="task_control_snapshot",
        work_package_id=card.work_package_id,
        plan_revision_id=card.plan_revision_id,
        control_status_generation=card.control_status_generation,
    )


async def _prepare_notice(session: AsyncSession, item: TransactionalOutbox) -> PreparedDelivery:
    try:
        chat_id = int(item.payload["chat_id"])
        thread_id = int(item.payload["message_thread_id"])
        html_body = str(item.payload["html"])
    except (KeyError, TypeError, ValueError) as error:
        raise PermanentDeliveryError("invalid_project_import_prompt") from error
    parts: tuple[tuple[str, str], ...] = ()
    part_index = 0
    fallback = None
    if item.payload.get("role") == "chat_notice" and "reply_parts" in item.payload:
        parts = _stored_message_parts(item.payload["reply_parts"], "chat_notice_part_invalid")
        part_index = item.payload.get("reply_part_index", 0)
        if type(part_index) is not int or not 0 <= part_index < len(parts):
            raise PermanentDeliveryError("chat_notice_part_invalid")
        html_body, fallback = parts[part_index]
    projection_role = item.payload.get("projection_role")
    link = None
    notice_revision = int(item.payload.get("revision", 0))
    if projection_role and projection_role.startswith(_LEAD_PROJECTION_PREFIXES):
        link = await _lead_projection_link(
            session, projection_role, chat_id, thread_id, notice_revision
        )
        if link is not None and link.projection_revision >= notice_revision:
            return PreparedDelivery(DeliveryAction.NOOP, chat_id=0, thread_id=None)
    return PreparedDelivery(
        (DeliveryAction.EDIT_STATUS if link else DeliveryAction.SEND_STATUS)
        if projection_role
        else DeliveryAction.SEND_HELP,
        chat_id=chat_id,
        thread_id=thread_id,
        html=html_body,
        message_id=link.message_id if link else None,
        link_id=link.id if link else None,
        revision=notice_revision,
        callback_buttons=_callback_rows(item.payload.get("callback_buttons", ())),
        message_role=projection_role or str(item.payload["role"]),
        fallback_html=fallback,
        discussion_parts=parts,
        discussion_part_index=part_index,
    )


async def _lead_projection_link(
    session: AsyncSession,
    projection_role: str,
    chat_id: int,
    thread_id: int,
    notice_revision: int,
) -> TelegramMessageLink | None:
    """Latest link of an ordered lead projection once earlier revisions settled."""
    # Earlier versions must finish before another worker edits/sends this projection.
    earlier = await session.scalar(
        select(TransactionalOutbox)
        .where(
            TransactionalOutbox.destination == "telegram",
            TransactionalOutbox.payload["projection_role"].astext == projection_role,
            TransactionalOutbox.payload["chat_id"].astext == str(chat_id),
            TransactionalOutbox.payload["message_thread_id"].astext == str(thread_id),
            TransactionalOutbox.payload["revision"].as_integer() < notice_revision,
            TransactionalOutbox.status.in_(
                (
                    DeliveryStatus.PENDING,
                    DeliveryStatus.LEASED,
                    DeliveryStatus.AMBIGUOUS,
                )
            ),
        )
        .limit(1)
    )
    if earlier is not None:
        if earlier.status == DeliveryStatus.AMBIGUOUS:
            raise PermanentDeliveryError("lead_projection_ambiguous")
        # Backpressure must not spend the retry budget while another sender is working.
        raise RetryAfter(1)
    link: TelegramMessageLink | None = await session.scalar(
        select(TelegramMessageLink)
        .where(
            TelegramMessageLink.chat_id == chat_id,
            TelegramMessageLink.message_thread_id == thread_id,
            TelegramMessageLink.message_role == projection_role,
        )
        .order_by(TelegramMessageLink.projection_revision.desc())
        .limit(1)
    )
    return link


def _prepare_secret_ingress(item: TransactionalOutbox) -> PreparedDelivery:
    try:
        chat_id = int(item.payload["chat_id"])
        thread_id = int(item.payload["message_thread_id"])
        html_body = str(item.payload["html"])
        buttons = _callback_rows(item.payload["callback_buttons"])
    except (KeyError, TypeError, ValueError) as error:
        raise PermanentDeliveryError("invalid_secret_ingress_payload") from error
    return PreparedDelivery(
        DeliveryAction.SEND_STATUS,
        chat_id=chat_id,
        thread_id=thread_id,
        html=html_body,
        message_role="secret_ingress",
        callback_buttons=buttons,
    )


async def _prepare_project_naming(
    session: AsyncSession, item: TransactionalOutbox
) -> PreparedDelivery:
    naming = await session.get(ProjectNamingRequest, item.linked_entity_id)
    if naming is None:
        raise PermanentDeliveryError("project_naming_missing")
    link = await session.scalar(
        select(TelegramMessageLink).where(
            TelegramMessageLink.task_id == naming.task_id,
            TelegramMessageLink.message_role == "project_naming",
        )
    )
    if item.operation_type == "delete_message":
        if link is None:
            return PreparedDelivery(
                DeliveryAction.NOOP,
                chat_id=naming.chat_id,
                thread_id=naming.source_thread_id,
            )
        return PreparedDelivery(
            DeliveryAction.DELETE_MESSAGE,
            chat_id=link.chat_id,
            thread_id=link.message_thread_id,
            link_id=link.id,
            message_id=link.message_id,
        )
    revision = item.payload.get("revision")
    if (
        item.payload.get("role") != "project_name_options"
        or revision != naming.revision
        or naming.status.value != "pending"
        or len(naming.options) != 9
    ):
        raise PermanentDeliveryError("invalid_project_naming_delivery")
    if link is not None and link.projection_revision >= naming.revision:
        return PreparedDelivery(
            DeliveryAction.NOOP,
            chat_id=naming.chat_id,
            thread_id=naming.source_thread_id,
        )
    rows = _project_name_rows(naming)
    html = (
        "<b>Выберите название проекта</b>\n"
        "Каждый вариант включает безопасное имя репозитория.\n\n"
        f"{telegram_html(naming.description)}"
    )
    return PreparedDelivery(
        DeliveryAction.SEND_PROJECT_NAMES,
        chat_id=naming.chat_id,
        thread_id=naming.source_thread_id,
        html=html,
        task_id=naming.task_id,
        revision=naming.revision,
        message_role="project_naming",
        callback_buttons=rows,
    )


def _project_name_rows(naming: ProjectNamingRequest) -> _CallbackRows:
    rows: list[tuple[tuple[str, str], ...]] = []
    for offset in range(0, 9, 3):
        rows.append(
            tuple(
                (
                    str(option["display_name"]),
                    f"v1:pn:{naming.id.hex}:{naming.revision}:{index}",
                )
                for index, option in enumerate(naming.options[offset : offset + 3], start=offset)
            )
        )
    rows.append((("Другие варианты", f"v1:pn:{naming.id.hex}:{naming.revision}:r"),))
    return tuple(rows)


async def _prepare_project_welcome(
    session: AsyncSession, item: TransactionalOutbox
) -> PreparedDelivery:
    if item.payload.get("role") != "project_created":
        raise PermanentDeliveryError("invalid_project_delivery_payload")
    provisioning = await session.get(ProjectProvisioning, item.linked_entity_id)
    if provisioning is None or provisioning.topic_thread_id is None:
        raise PermanentDeliveryError("project_provisioning_missing")
    html = (
        f"<b>{telegram_html(provisioning.display_name)}</b>\n"
        f"Проект создан: <code>{telegram_html(provisioning.project_id)}</code>\n\n"
        f"{telegram_html(provisioning.description)}"
    )
    return PreparedDelivery(
        DeliveryAction.SEND_PROJECT_WELCOME,
        chat_id=provisioning.chat_id,
        thread_id=provisioning.topic_thread_id,
        html=html,
        task_id=provisioning.task_id,
        message_role="project_welcome",
    )


@dataclass(frozen=True, slots=True)
class _TaskProjectionTarget:
    intake: TelegramIntakeMessage | None
    task_id: uuid.UUID | None
    chat_id: int
    thread_id: int


async def _prepare_task_projection(
    session: AsyncSession, item: TransactionalOutbox, topics: TopicRegistry | None
) -> PreparedDelivery:
    role = item.payload.get("role")
    target = await _task_projection_target(session, item, role)
    if await _task_projection_hidden(session, target.task_id, role):
        return PreparedDelivery(
            DeliveryAction.NOOP, chat_id=target.chat_id, thread_id=target.thread_id
        )
    if role == "semantic_clarification":
        assert target.intake is not None
        return await _prepare_semantic_clarification(session, item, target.intake)
    if role == "clarification":
        assert target.intake is not None
        return await _prepare_candidate_clarification(session, target.intake)
    if role not in _TASK_PROJECTION_ROLES or target.task_id is None:
        raise PermanentDeliveryError("invalid_telegram_payload")
    return await _prepare_task_card(session, role, target, target.task_id, topics)


async def _task_projection_target(
    session: AsyncSession, item: TransactionalOutbox, role: object
) -> _TaskProjectionTarget:
    if item.linked_entity_type == "telegram_intake":
        intake = await session.get(TelegramIntakeMessage, item.linked_entity_id)
        if intake is None:
            raise PermanentDeliveryError("telegram_intake_missing")
        return _TaskProjectionTarget(
            intake, intake.task_id, intake.chat_id, intake.message_thread_id
        )
    if item.linked_entity_type == "task" and role in _TASK_PROJECTION_ROLES:
        task = await session.get(Task, item.linked_entity_id)
        if task is None or task.source_chat_id is None or task.source_thread_id is None:
            raise PermanentDeliveryError("telegram_task_projection_missing")
        return _TaskProjectionTarget(None, task.id, task.source_chat_id, task.source_thread_id)
    raise PermanentDeliveryError("unsupported_telegram_operation")


async def _task_projection_hidden(
    session: AsyncSession, task_id: uuid.UUID | None, role: object
) -> bool:
    projection_task = await session.get(Task, task_id) if task_id is not None else None
    if projection_task is not None and projection_task.task_type == "discussion_agent_internal":
        return True
    if projection_task is None or role not in _TASK_PROJECTION_ROLES:
        return False
    managed_goal_id = await session.scalar(
        select(WorkPackage.managed_goal_id)
        .join(MaterializationLink, MaterializationLink.work_package_id == WorkPackage.id)
        .where(MaterializationLink.task_id == projection_task.id)
    )
    if managed_goal_id is None:
        return False
    from vuzol.leadership.persistence import ManagedGoal, lead_accepts_results

    shown = await session.scalar(
        select(TelegramMessageLink.id).where(
            TelegramMessageLink.task_id == projection_task.id,
            TelegramMessageLink.message_role == "task_status",
        )
    )
    goal = await session.get(ManagedGoal, managed_goal_id)
    delegated = goal is not None and await lead_accepts_results(session, goal)
    # A lead task shows its card only for an owner result decision; once shown,
    # the card follows the task so a decided result loses its buttons (pilot
    # 2026-10-24). With acceptance delegated the lead decides each item and the
    # owner the goal (pilot 2026-10-25), so there is no per-item card.
    decision = projection_task.status == TaskStatus.WAITING_APPROVAL and not delegated
    if role == "approval_card" and delegated:
        return True
    return role == "intake_ack" and shown is None and not decision


async def _prepare_semantic_clarification(
    session: AsyncSession, item: TransactionalOutbox, intake: TelegramIntakeMessage
) -> PreparedDelivery:
    raw_id = item.payload.get("interpretation_id")
    try:
        interpretation_id = uuid.UUID(str(raw_id))
    except ValueError as error:
        raise PermanentDeliveryError("invalid_interpretation_id") from error
    interpretation = await session.get(Interpretation, interpretation_id)
    if interpretation is None or interpretation.task_id != intake.task_id:
        raise PermanentDeliveryError("interpretation_missing")
    question = interpretation.task_draft.get("clarification_question")
    title = interpretation.task_draft.get("normalized_title")
    if not isinstance(question, str) or not question:
        raise PermanentDeliveryError("clarification_question_missing")
    html = f"<b>{telegram_html(title or 'Clarification required')}</b>\n"
    html += telegram_html(question)
    return PreparedDelivery(
        DeliveryAction.SEND_CLARIFICATION,
        chat_id=intake.chat_id,
        thread_id=intake.message_thread_id,
        html=html,
        task_id=intake.task_id,
    )


async def _prepare_candidate_clarification(
    session: AsyncSession, intake: TelegramIntakeMessage
) -> PreparedDelivery:
    try:
        candidate_ids = [uuid.UUID(value) for value in intake.ambiguous_task_ids]
    except ValueError as error:
        raise PermanentDeliveryError("invalid_candidate_task_id") from error
    candidates = (await session.scalars(select(Task).where(Task.id.in_(candidate_ids)))).all()
    summaries = [
        f"• <code>{task.id}</code> — {telegram_html(task.original_text.strip()[:80])}"
        for task in candidates
    ]
    html = "Multiple active tasks matched. Reply to the intended task status card:\n"
    html += "\n".join(summaries) if summaries else "No active candidates remain."
    return PreparedDelivery(
        DeliveryAction.SEND_CLARIFICATION,
        chat_id=intake.chat_id,
        thread_id=intake.message_thread_id,
        html=html,
    )


async def _prepare_task_card(
    session: AsyncSession,
    role: object,
    target: _TaskProjectionTarget,
    task_id: uuid.UUID,
    topics: TopicRegistry | None,
) -> PreparedDelivery:
    chat_id, thread_id = target.chat_id, target.thread_id
    approval_projection = role == "approval_card"
    if approval_projection:
        card = await build_approval_card(session, task_id)
    else:
        card = await build_status_card(session, task_id)
    message_role = "approval_card" if approval_projection else "task_status"
    if approval_projection:
        destination = topics.system_topic(chat_id, TopicKind.APPROVALS) if topics else None
        if destination is None or not destination.enabled:
            raise PermanentDeliveryError("approval_topic_missing")
        thread_id = destination.message_thread_id
    link = await session.scalar(
        select(TelegramMessageLink).where(
            TelegramMessageLink.task_id == card.task_id,
            TelegramMessageLink.message_role == message_role,
            *(
                (TelegramMessageLink.approval_id == card.approval_id,)
                if approval_projection
                else ()
            ),
        )
    )
    if link is not None and card.revision <= link.projection_revision:
        return PreparedDelivery(
            DeliveryAction.NOOP,
            chat_id=chat_id,
            thread_id=thread_id,
        )
    if link is None:
        return PreparedDelivery(
            DeliveryAction.SEND_STATUS,
            chat_id=chat_id,
            thread_id=thread_id,
            html=card.html,
            task_id=card.task_id,
            revision=card.revision,
            buttons=card.buttons,
            approval_id=card.approval_id,
            callback_buttons=card.callback_buttons,
            work_package_id=card.work_package_id,
            plan_revision_id=card.plan_revision_id,
            control_status_generation=card.control_status_generation,
            message_role=message_role,
        )
    return PreparedDelivery(
        DeliveryAction.EDIT_STATUS,
        chat_id=link.chat_id,
        thread_id=link.message_thread_id,
        html=card.html,
        task_id=card.task_id,
        revision=card.revision,
        link_id=link.id,
        message_id=link.message_id,
        buttons=card.buttons,
        approval_id=card.approval_id,
        callback_buttons=card.callback_buttons,
        work_package_id=card.work_package_id,
        plan_revision_id=card.plan_revision_id,
        control_status_generation=card.control_status_generation,
        message_role=message_role,
    )


async def _prepare_work_package_projection(
    session: AsyncSession, item: TransactionalOutbox
) -> PreparedDelivery:
    if item.operation_type == "render_topic_status":
        return await _prepare_project_topic_status(session, item)
    if item.operation_type == "render_topic_idle":
        return await _prepare_project_topic_status(session, item, idle=True)
    if item.operation_type == "render_topic_line":
        return await _prepare_topic_line(session, item)
    if item.linked_entity_type != "work_package":
        raise PermanentDeliveryError("invalid_work_package_projection_entity")
    package_id = item.linked_entity_id
    role = {
        "render_plan": WORK_PACKAGE_PLAN_ROLE,
        "repost_plan": WORK_PACKAGE_PLAN_ROLE,
        "clear_plan": WORK_PACKAGE_PLAN_ROLE,
        "render_status": WORK_PACKAGE_STATUS_ROLE,
        "render_action": WORK_PACKAGE_ACTION_ROLE,
        "clear_action": WORK_PACKAGE_ACTION_ROLE,
        "render_detail": WORK_PACKAGE_DETAIL_ROLE,
        "clear_detail": WORK_PACKAGE_DETAIL_ROLE,
    }.get(item.operation_type)
    if role is None:
        raise PermanentDeliveryError("invalid_work_package_projection_operation")
    if role == WORK_PACKAGE_STATUS_ROLE:
        package = await session.get(WorkPackage, package_id)
        if package is not None and package.managed_goal_id is not None:
            # The goal owns the live status. Its plan remains the decision card.
            return PreparedDelivery(DeliveryAction.NOOP, chat_id=0, thread_id=None)
    if item.operation_type == "repost_plan":
        # A finished package must be visible where the user is looking, not in
        # an edited card far up the topic history. Send a fresh plan card; its
        # confirmed send retires the older ones (see _complete).
        try:
            card = await build_work_package_plan_card(session, package_id)
        except WorkPackageProjectionError as error:
            raise PermanentDeliveryError(str(error)) from error
        if await _plan_card_unneeded(session, card):
            return PreparedDelivery(DeliveryAction.NOOP, chat_id=0, thread_id=None)
        return PreparedDelivery(
            DeliveryAction.SEND_STATUS,
            chat_id=card.chat_id,
            thread_id=card.thread_id,
            html=card.html,
            revision=card.status_generation,
            message_role=WORK_PACKAGE_PLAN_ROLE,
            callback_buttons=card.callback_buttons,
            work_package_id=card.package_id,
            plan_revision_id=card.revision_id,
            control_status_generation=card.status_generation,
        )
    link = None
    if role != WORK_PACKAGE_STATUS_ROLE:
        if role == WORK_PACKAGE_ACTION_ROLE:
            plan_link = await session.scalar(
                select(TelegramMessageLink).where(
                    TelegramMessageLink.work_package_id == package_id,
                    TelegramMessageLink.message_role == WORK_PACKAGE_PLAN_ROLE,
                )
            )
            action_link = await session.scalar(
                select(TelegramMessageLink).where(
                    TelegramMessageLink.work_package_id == package_id,
                    TelegramMessageLink.message_role == WORK_PACKAGE_ACTION_ROLE,
                )
            )
            # Action state (pause, final approval, completed) belongs to the
            # durable plan card whenever that card is known.  Keeping its
            # message id avoids duplicate cards after an ambiguous Telegram
            # edit outcome: a later projection can always converge it again.
            link = (
                action_link
                if item.operation_type == "clear_action" and action_link is not None
                else plan_link or action_link
            )
        else:
            link = await session.scalar(
                select(TelegramMessageLink).where(
                    TelegramMessageLink.work_package_id == package_id,
                    TelegramMessageLink.message_role == role,
                )
            )
    if item.operation_type in {"clear_detail", "clear_action", "clear_plan"}:
        if (
            item.operation_type == "clear_action"
            and link is not None
            and link.message_role == WORK_PACKAGE_PLAN_ROLE
        ):
            try:
                card = await build_work_package_plan_card(session, package_id)
            except WorkPackageProjectionError as error:
                raise PermanentDeliveryError(str(error)) from error
            return PreparedDelivery(
                DeliveryAction.EDIT_STATUS,
                chat_id=link.chat_id,
                thread_id=link.message_thread_id,
                html=card.html,
                revision=card.status_generation,
                link_id=link.id,
                message_id=link.message_id,
                message_role=WORK_PACKAGE_PLAN_ROLE,
                callback_buttons=card.callback_buttons,
                work_package_id=card.package_id,
                plan_revision_id=card.revision_id,
                control_status_generation=card.status_generation,
            )
        if link is None:
            return PreparedDelivery(DeliveryAction.NOOP, chat_id=0, thread_id=None)
        return PreparedDelivery(
            DeliveryAction.DELETE_MESSAGE,
            chat_id=link.chat_id,
            thread_id=link.message_thread_id,
            link_id=link.id,
            message_id=link.message_id,
            work_package_id=package_id,
        )
    try:
        if item.operation_type == "render_plan":
            raw_page = item.payload.get("page", 1)
            if not isinstance(raw_page, int):
                raise WorkPackageProjectionError("invalid_page")
            card = await build_work_package_plan_card(session, package_id, page=raw_page)
        elif item.operation_type == "render_status":
            card = await build_work_package_status_card(session, package_id)
        elif item.operation_type == "render_action":
            card = await build_work_package_action_card(session, package_id)
        else:
            detail_card = await build_work_package_detail_card(session, package_id)
            if detail_card is None:
                if link is None:
                    return PreparedDelivery(DeliveryAction.NOOP, chat_id=0, thread_id=None)
                return PreparedDelivery(
                    DeliveryAction.DELETE_MESSAGE,
                    chat_id=link.chat_id,
                    thread_id=link.message_thread_id,
                    link_id=link.id,
                    message_id=link.message_id,
                    work_package_id=package_id,
                )
            card = detail_card
    except WorkPackageProjectionError as error:
        raise PermanentDeliveryError(str(error)) from error
    if role == WORK_PACKAGE_STATUS_ROLE:
        link = await session.scalar(
            select(TelegramMessageLink).where(
                TelegramMessageLink.chat_id == card.chat_id,
                TelegramMessageLink.message_thread_id == card.thread_id,
                TelegramMessageLink.message_role == WORK_PACKAGE_STATUS_ROLE,
            )
        )
    if (
        link is None
        and role in {WORK_PACKAGE_PLAN_ROLE, WORK_PACKAGE_ACTION_ROLE}
        and await _plan_card_unneeded(session, card)
    ):
        return PreparedDelivery(DeliveryAction.NOOP, chat_id=0, thread_id=None)
    action = DeliveryAction.SEND_STATUS if link is None else DeliveryAction.EDIT_STATUS
    return PreparedDelivery(
        action,
        chat_id=card.chat_id,
        thread_id=card.thread_id,
        html=card.html,
        revision=card.status_generation,
        link_id=None if link is None else link.id,
        message_id=None if link is None else link.message_id,
        message_role=card.role if link is None else link.message_role,
        callback_buttons=card.callback_buttons,
        work_package_id=card.package_id,
        plan_revision_id=card.revision_id,
        control_status_generation=card.status_generation,
        pin_after_send=role == WORK_PACKAGE_STATUS_ROLE and link is None,
    )


async def _plan_card_unneeded(session: AsyncSession, card: WorkPackageCard) -> bool:
    """A lead's plan is shown only while it needs the owner; the goal card tells the rest."""
    package = await session.get(WorkPackage, card.package_id)
    if package is None or package.managed_goal_id is None:
        return False
    if any(data.startswith("v1:approve:") for row in card.callback_buttons for _, data in row):
        return False
    if package.status is WorkPackageStatus.DRAFT:
        goal = await session.get(ManagedGoal, package.managed_goal_id)
        return goal is not None and is_cleared(goal, card.revision_id)
    if package.status is WorkPackageStatus.PAUSED:
        return False
    # Already on screen: a requested or stale card is refreshed, never sent anew.
    return not await session.scalar(
        select(TelegramMessageLink.id)
        .where(
            TelegramMessageLink.work_package_id == card.package_id,
            TelegramMessageLink.message_role == WORK_PACKAGE_PLAN_ROLE,
        )
        .limit(1)
    )


async def _prepare_topic_line(session: AsyncSession, item: TransactionalOutbox) -> PreparedDelivery:
    """The pinned line, rendered by the executor's refresher; a newer one supersedes it."""
    try:
        chat_id = int(item.payload["chat_id"])
        thread_id = int(item.payload["thread_id"])
        revision = int(item.payload["revision"])
        html = str(item.payload["html"])
    except (KeyError, TypeError, ValueError) as error:
        raise PermanentDeliveryError("invalid_topic_line_payload") from error
    newer = await session.scalar(
        select(TransactionalOutbox.id).where(
            TransactionalOutbox.destination == WORK_PACKAGE_PROJECTION_DESTINATION,
            TransactionalOutbox.operation_type == "render_topic_line",
            TransactionalOutbox.payload["chat_id"].astext == str(chat_id),
            TransactionalOutbox.payload["thread_id"].astext == str(thread_id),
            TransactionalOutbox.created_at > item.created_at,
        )
    )
    link = await session.scalar(
        select(TelegramMessageLink).where(
            TelegramMessageLink.chat_id == chat_id,
            TelegramMessageLink.message_thread_id == thread_id,
            TelegramMessageLink.message_role == WORK_PACKAGE_STATUS_ROLE,
        )
    )
    if newer is not None or (link is not None and link.projection_revision == revision):
        return PreparedDelivery(DeliveryAction.NOOP, chat_id=chat_id, thread_id=thread_id)
    return PreparedDelivery(
        DeliveryAction.SEND_STATUS if link is None else DeliveryAction.EDIT_STATUS,
        chat_id=chat_id,
        thread_id=thread_id,
        html=html,
        revision=revision,
        link_id=None if link is None else link.id,
        message_id=None if link is None else link.message_id,
        message_role=WORK_PACKAGE_STATUS_ROLE,
        pin_after_send=link is None,
        content_revision=True,
        project_id=str(item.payload.get("project_id") or "") or None,
    )


async def _prepare_project_topic_status(
    session: AsyncSession, item: TransactionalOutbox, *, idle: bool = False
) -> PreparedDelivery:
    if item.linked_entity_type != "topic_mapping":
        raise PermanentDeliveryError("invalid_topic_status_entity")
    mapping = await session.get(TopicMapping, item.linked_entity_id)
    if mapping is None or not mapping.enabled or mapping.project_id is None:
        raise PermanentDeliveryError("topic_status_mapping_missing")
    try:
        chat_id = int(item.payload["chat_id"])
        thread_id = int(item.payload["thread_id"])
        revision = int(item.payload["revision"])
        project_id = str(item.payload["project_id"])
    except (KeyError, TypeError, ValueError) as error:
        raise PermanentDeliveryError("invalid_topic_status_payload") from error
    if (
        mapping.chat_id != chat_id
        or mapping.message_thread_id != thread_id
        or mapping.project_id != project_id
    ):
        raise PermanentDeliveryError("topic_status_mapping_mismatch")
    link = await session.scalar(
        select(TelegramMessageLink).where(
            TelegramMessageLink.chat_id == chat_id,
            TelegramMessageLink.message_thread_id == thread_id,
            TelegramMessageLink.message_role == WORK_PACKAGE_STATUS_ROLE,
        )
    )
    if link is not None and link.projection_revision >= revision:
        return PreparedDelivery(DeliveryAction.NOOP, chat_id=chat_id, thread_id=thread_id)
    from vuzol.leadership.persistence import LIVE_GOAL_LIFECYCLES, ManagedGoal

    if await session.scalar(
        select(ManagedGoal.id)
        .where(
            ManagedGoal.project_id == project_id,
            ManagedGoal.lifecycle.in_(LIVE_GOAL_LIFECYCLES),
        )
        .limit(1)
    ):
        return PreparedDelivery(DeliveryAction.NOOP, chat_id=chat_id, thread_id=thread_id)
    preference = await load_preference(session, project_id)
    worker = (
        format_preference_label(preference)
        if preference.model is not None
        else "Auto"
        if preference.worker_key is None
        else preference.worker_key.value.title()
    )
    state = "Waiting" if idle else "Thinking"
    return PreparedDelivery(
        DeliveryAction.SEND_STATUS if link is None else DeliveryAction.EDIT_STATUS,
        chat_id=chat_id,
        thread_id=thread_id,
        html=f"<b>{state} | {telegram_html(worker)}</b>",
        revision=revision,
        link_id=None if link is None else link.id,
        message_id=None if link is None else link.message_id,
        message_role=WORK_PACKAGE_STATUS_ROLE,
        pin_after_send=link is None,
        project_id=project_id,
    )


async def _resolve_status_dashboard_thread(
    session: AsyncSession,
    chat_id: int,
    topics: TopicRegistry | None,
) -> int:
    """Resolve the existing task_dashboard topic thread for this forum chat."""

    destination = (
        topics.system_topic(chat_id, STATUS_DASHBOARD_TOPIC_KIND) if topics is not None else None
    )
    if destination is not None and destination.enabled:
        return destination.message_thread_id
    mapping = await session.scalar(
        select(TopicMapping).where(
            TopicMapping.chat_id == chat_id,
            TopicMapping.topic_kind == STATUS_DASHBOARD_TOPIC_KIND.value,
            TopicMapping.enabled.is_(True),
        )
    )
    if mapping is None:
        raise PermanentDeliveryError("status_dashboard_topic_missing")
    return mapping.message_thread_id


def _stored_message_parts(raw: object, category: str) -> tuple[tuple[str, str], ...]:
    if (
        not isinstance(raw, list)
        or not raw
        or any(
            not isinstance(part, list)
            or len(part) != 2
            or not all(isinstance(value, str) for value in part)
            for part in raw
        )
    ):
        raise PermanentDeliveryError(category)
    return tuple((str(part[0]), str(part[1])) for part in raw)


async def _prepare_discussion_reply(
    session: AsyncSession,
    item: TransactionalOutbox,
    *,
    rich_messages: bool = False,
    project_lead_enabled: bool = False,
) -> PreparedDelivery:
    if item.linked_entity_type != "conversation_turn":
        raise PermanentDeliveryError("invalid_discussion_reply_entity")
    turn = await session.get(ConversationTurn, item.linked_entity_id)
    if (
        turn is None
        or turn.role is not ConversationTurnRole.ASSISTANT
        or turn.source is not ConversationTurnSource.MODEL
    ):
        raise PermanentDeliveryError("discussion_reply_turn_missing")
    discussion = await session.get(ProjectDiscussionSession, turn.session_id)
    if discussion is None or str(discussion.id) != item.payload.get("session_id"):
        raise PermanentDeliveryError("discussion_reply_session_mismatch")
    part_index = item.payload.get("reply_part_index", 0)
    if type(part_index) is not int or part_index < 0:
        raise PermanentDeliveryError("discussion_reply_part_invalid")
    stored_parts = item.payload.get("reply_parts")
    reply_text = turn.content
    from vuzol.discussion.agent import validated_handoff
    from vuzol.leadership.text import owner_text

    route = item.payload.get("conversation_route")
    handoff = (
        validated_handoff(item.payload.get("handoff"))
        if project_lead_enabled
        and isinstance(route, dict)
        and route.get("conversation_mode") == "think"
        else None
    )
    if handoff is not None:
        brief = ["Задача для лида:", owner_text(handoff.request)]
        if handoff.scope:
            brief.append(owner_text(handoff.scope))
        if handoff.criteria:
            brief.append("Критерии:")
            brief.extend(f"• {owner_text(value)}" for value in handoff.criteria)
        reply_text += "\n\n" + "\n".join(brief)
    if item.payload.get("conversation_route") is not None:
        from vuzol.discussion.conversation import ConversationRoute

        try:
            speaker = ConversationRoute.model_validate(item.payload["conversation_route"])
        except ValueError as error:
            raise PermanentDeliveryError("discussion_speaker_invalid") from error
        # An inline code span makes a configured model name literal Markdown.
        # Never let model-generated text decide who the actual speaker was.
        label = speaker.label.replace("`", "'")
        reply_text = f"`{label}`\n\n{reply_text}"
    lead_reply = item.idempotency_key.startswith("lead:reply:")
    if lead_reply and item.payload.get("conversation_route") is None and stored_parts is None:
        # Marks the lead's own voice, apart from forwarded tasks; the stored turn is untouched.
        reply_text = f"🧭 **Лид**\n\n{reply_text}"
    if stored_parts is None:
        parts = telegram_markdown_parts(reply_text)
    else:
        parts = _stored_message_parts(stored_parts, "discussion_reply_part_invalid")
    if part_index >= len(parts):
        raise PermanentDeliveryError("discussion_reply_part_invalid")
    html_body, fallback_body = parts[part_index]
    # Rich posts cannot carry an inline keyboard. Deliver briefs as ordinary
    # messages, placing the authorization button on the last chunk only.
    rich_body = (
        (telegram_answer_rich_html(reply_text) if lead_reply else telegram_rich_html(reply_text))
        if rich_messages and part_index == 0 and handoff is None
        else None
    )
    callback_buttons = (
        ((("➡️ Передать лиду", f"v2:th:{turn.id.hex}"),),)
        if handoff is not None and part_index == len(parts) - 1
        else ()
    )
    worker_task_id = item.payload.get("worker_task_id")
    task_id = uuid.UUID(str(worker_task_id)) if handoff is not None and worker_task_id else None
    if not lead_reply and rich_body is not None and len(parts) == 1 and "<table>" not in rich_body:
        # Ordinary Markdown formatting already works in short messages.
        # Posts are useful for long replies or rich-only structure, not every turn.
        rich_body = None
    source_turn_id = item.payload.get("source_turn_id")
    thinking_link = None
    if part_index == 0 and isinstance(source_turn_id, str):
        try:
            thinking_role = _discussion_thinking_message_role(uuid.UUID(source_turn_id))
        except ValueError:
            thinking_role = ""
        if thinking_role:
            thinking_link = await session.scalar(
                select(TelegramMessageLink).where(
                    TelegramMessageLink.chat_id == discussion.chat_id,
                    TelegramMessageLink.message_thread_id == discussion.message_thread_id,
                    TelegramMessageLink.message_role == thinking_role,
                )
            )
    if thinking_link is not None:
        return PreparedDelivery(
            DeliveryAction.EDIT_MESSAGE,
            chat_id=discussion.chat_id,
            thread_id=discussion.message_thread_id,
            html=html_body,
            fallback_html=fallback_body,
            link_id=thinking_link.id,
            message_id=thinking_link.message_id,
            message_role=DISCUSSION_REPLY_DESTINATION,
            project_id=discussion.project_id,
            discussion_parts=parts,
            discussion_part_index=part_index,
            rich_html=rich_body,
            callback_buttons=callback_buttons,
            task_id=task_id,
        )
    return PreparedDelivery(
        DeliveryAction.SEND_DISCUSSION_REPLY,
        chat_id=discussion.chat_id,
        thread_id=discussion.message_thread_id,
        html=html_body,
        fallback_html=fallback_body,
        message_role=DISCUSSION_REPLY_DESTINATION,
        project_id=discussion.project_id,
        discussion_parts=parts,
        discussion_part_index=part_index,
        rich_html=rich_body,
        callback_buttons=callback_buttons,
        task_id=task_id,
    )


async def _prepare_discussion_thinking(
    session: AsyncSession, item: TransactionalOutbox
) -> PreparedDelivery:
    if item.linked_entity_type != "conversation_turn":
        raise PermanentDeliveryError("invalid_discussion_thinking_entity")
    turn = await session.get(ConversationTurn, item.linked_entity_id)
    if turn is None or turn.role is not ConversationTurnRole.USER:
        raise PermanentDeliveryError("discussion_thinking_turn_missing")
    discussion = await session.get(ProjectDiscussionSession, turn.session_id)
    if discussion is None or str(discussion.id) != item.payload.get("session_id"):
        raise PermanentDeliveryError("discussion_thinking_session_mismatch")
    role = _discussion_thinking_message_role(turn.id)
    existing = await session.scalar(
        select(TelegramMessageLink).where(
            TelegramMessageLink.chat_id == discussion.chat_id,
            TelegramMessageLink.message_thread_id == discussion.message_thread_id,
            TelegramMessageLink.message_role == role,
        )
    )
    if existing is not None:
        return PreparedDelivery(
            DeliveryAction.NOOP,
            chat_id=discussion.chat_id,
            thread_id=discussion.message_thread_id,
        )
    return PreparedDelivery(
        DeliveryAction.SEND_DISCUSSION_REPLY,
        chat_id=discussion.chat_id,
        thread_id=discussion.message_thread_id,
        html="<i>Думаю…</i>",
        message_role=role,
    )


def _discussion_thinking_message_role(turn_id: uuid.UUID) -> str:
    return f"thinking:{turn_id.hex}"


async def _resolve_system_trace_thread(
    session: AsyncSession,
    chat_id: int,
    topics: TopicRegistry | None,
) -> int:
    destination = topics.system_topic(chat_id, TopicKind.SYSTEM) if topics is not None else None
    if destination is not None and destination.enabled:
        return destination.message_thread_id
    mapping = await session.scalar(
        select(TopicMapping).where(
            TopicMapping.chat_id == chat_id,
            TopicMapping.topic_kind == TopicKind.SYSTEM.value,
            TopicMapping.enabled.is_(True),
        )
    )
    if mapping is None:
        raise PermanentDeliveryError("system_topic_missing")
    return mapping.message_thread_id


async def _prepare_orchestration_trace(
    session: AsyncSession,
    item: TransactionalOutbox,
    *,
    topics: TopicRegistry | None,
    trace_enabled: bool,
    trace_sample_percent: int,
    trace_always_include_anomalies: bool,
) -> PreparedDelivery:
    try:
        task_id = uuid.UUID(str(item.payload["task_id"]))
    except (KeyError, TypeError, ValueError) as error:
        raise PermanentDeliveryError("invalid_orchestration_trace_task_id") from error
    task = await session.get(Task, task_id)
    if task is None:
        raise PermanentDeliveryError("orchestration_trace_task_missing")
    if task.source_chat_id is None:
        # Explicit: orchestration traces are Telegram-only; chatless tasks
        # carry no trace destination.
        raise PermanentDeliveryError("orchestration_trace_chat_missing")
    trace_kind = item.payload.get("trace_kind")
    if trace_kind == INTERPRETER_TRACE_KIND:
        interpretation = await session.get(Interpretation, item.linked_entity_id)
        if interpretation is None or interpretation.task_id != task.id:
            raise PermanentDeliveryError("orchestration_trace_interpretation_missing")
        if not should_deliver_orchestration_trace(
            task.id,
            enabled=trace_enabled,
            sample_percent=trace_sample_percent,
            anomalous=interpreter_trace_is_anomalous(interpretation, item.payload),
            always_include_anomalies=trace_always_include_anomalies,
        ):
            return PreparedDelivery(
                DeliveryAction.NOOP,
                chat_id=task.source_chat_id,
                thread_id=None,
            )
        thread_id = await _resolve_system_trace_thread(session, task.source_chat_id, topics)
        return PreparedDelivery(
            DeliveryAction.SEND_STATUS,
            chat_id=task.source_chat_id,
            thread_id=thread_id,
            html=build_interpreter_trace_html(task, interpretation, item.payload),
            task_id=task.id,
            revision=1,
            message_role="trace_interpreter",
        )
    raise PermanentDeliveryError("invalid_orchestration_trace_kind")


async def _prepare_task_history_report(
    session: AsyncSession,
    item: TransactionalOutbox,
    *,
    topics: TopicRegistry | None,
    projects: ProjectRegistry | None,
) -> PreparedDelivery:
    """Deliver a one-shot completion report into «История» (changelog)."""

    raw_task_id = item.payload.get("task_id")
    try:
        task_id = uuid.UUID(str(raw_task_id))
    except (TypeError, ValueError) as error:
        raise PermanentDeliveryError("invalid_history_task_id") from error
    project_names = (
        {project.id: project.display_name for project in projects.items()}
        if projects is not None
        else None
    )
    raw_status = item.payload.get("terminal_status")
    try:
        expected_status = TaskStatus(str(raw_status)) if raw_status else None
    except ValueError as error:
        raise PermanentDeliveryError("invalid_history_terminal_status") from error
    report = await build_task_history_report(
        session,
        task_id,
        project_names=project_names,
        expected_status=expected_status,
    )
    if report is None:
        return PreparedDelivery(
            DeliveryAction.NOOP,
            chat_id=int(item.payload.get("chat_id") or 0),
            thread_id=None,
        )
    thread_id = report.thread_id
    if topics is not None:
        destination = topics.system_topic(report.chat_id, HISTORY_TOPIC_KIND)
        if destination is not None and destination.enabled:
            thread_id = destination.message_thread_id
    if expected_status is None or expected_status is TaskStatus.COMPLETED:
        message_role = TASK_HISTORY_ROLE
    else:
        message_role = f"{TASK_HISTORY_ROLE}_{expected_status.value}"
    existing = await session.scalar(
        select(TelegramMessageLink).where(
            TelegramMessageLink.task_id == task_id,
            TelegramMessageLink.message_role == message_role,
        )
    )
    if existing is not None:
        return PreparedDelivery(
            DeliveryAction.NOOP,
            chat_id=report.chat_id,
            thread_id=thread_id,
        )
    return PreparedDelivery(
        DeliveryAction.SEND_STATUS,
        chat_id=report.chat_id,
        thread_id=thread_id,
        html=report.html,
        task_id=task_id,
        revision=report.revision,
        message_role=message_role,
    )


def _prepare_project_model_message(item: TransactionalOutbox) -> PreparedDelivery:
    """Deliver the project ``/model`` picker or confirmation card."""

    try:
        chat_id = int(item.payload["chat_id"])
        thread_id = int(item.payload["message_thread_id"])
        html = str(item.payload["html"])
    except (KeyError, TypeError, ValueError) as error:
        raise PermanentDeliveryError("invalid_model_picker_payload") from error
    if not html.strip():
        raise PermanentDeliveryError("invalid_model_picker_payload")
    raw_buttons = item.payload.get("callback_buttons") or ()
    callback_buttons: list[tuple[tuple[str, str], ...]] = []
    if not isinstance(raw_buttons, (list, tuple)):
        raise PermanentDeliveryError("invalid_model_picker_payload")
    for row in raw_buttons:
        if not isinstance(row, (list, tuple)):
            raise PermanentDeliveryError("invalid_model_picker_payload")
        parsed_row: list[tuple[str, str]] = []
        for button in row:
            if not isinstance(button, (list, tuple)) or len(button) != 2:
                raise PermanentDeliveryError("invalid_model_picker_payload")
            label, data = button
            if not isinstance(label, str) or not isinstance(data, str):
                raise PermanentDeliveryError("invalid_model_picker_payload")
            parsed_row.append((label, data))
        callback_buttons.append(tuple(parsed_row))
    message_id = item.payload.get("message_id")
    if message_id is not None:
        try:
            message_id = int(message_id)
        except (TypeError, ValueError) as error:
            raise PermanentDeliveryError("invalid_model_picker_payload") from error
        if message_id < 1:
            raise PermanentDeliveryError("invalid_model_picker_payload")
    return PreparedDelivery(
        DeliveryAction.SEND_MODEL_PICKER if message_id is None else DeliveryAction.EDIT_MESSAGE,
        chat_id=chat_id,
        thread_id=thread_id,
        html=html,
        message_id=message_id,
        message_role=str(item.payload.get("role") or PROJECT_MODEL_PICKER_ROLE),
        callback_buttons=tuple(callback_buttons),
        project_id=str(item.payload.get("project_id") or "") or None,
    )


async def _prepare_detached_run_card(
    session: AsyncSession, item: TransactionalOutbox
) -> PreparedDelivery:
    """One message per run: sent once, then edited."""
    from vuzol.telegram.detached_runs import load_card

    card = await load_card(session, item.linked_entity_id) if item.linked_entity_id else None
    if card is None:
        raise PermanentDeliveryError("detached_run_missing")
    run, html, buttons = card
    return PreparedDelivery(
        DeliveryAction.SEND_MODEL_PICKER
        if run.card_message_id is None
        else DeliveryAction.EDIT_MESSAGE,
        chat_id=run.chat_id,
        thread_id=run.thread_id,
        html=html,
        message_id=run.card_message_id,
        message_role=CARD_ROLE,
        callback_buttons=buttons,
        detached_run_id=run.id,
    )


async def _prepare_project_status_dashboard(
    session: AsyncSession,
    item: TransactionalOutbox,
    *,
    topics: TopicRegistry | None,
    projects: ProjectRegistry | None,
    profiles: ProfileRegistry | None,
    rich_messages: bool,
) -> PreparedDelivery:
    """Deliver into the forum's configured «Статус проектов» (task_dashboard) topic."""

    try:
        chat_id = int(item.payload["chat_id"])
    except (KeyError, TypeError, ValueError) as error:
        raise PermanentDeliveryError("invalid_dashboard_chat_id") from error
    thread_id = await _resolve_status_dashboard_thread(session, chat_id, topics)
    project_names = (
        {project.id: project.display_name for project in projects.items()}
        if projects is not None
        else None
    )
    profile_models = (
        {profile.id: profile.model for profile in profiles.items()}
        if profiles is not None
        else None
    )
    profile_efforts = (
        {profile.id: profile.model_reasoning_effort for profile in profiles.items()}
        if profiles is not None
        else None
    )
    profile_providers = (
        {profile.id: profile.provider for profile in profiles.items()}
        if profiles is not None
        else None
    )
    card = await build_project_status_dashboard(
        session,
        chat_id,
        project_names=project_names,
        profile_models=profile_models,
        profile_efforts=profile_efforts,
        profile_providers=profile_providers,
        subscription_profiles=profiles.items() if profiles is not None else None,
    )
    link = await session.scalar(
        select(TelegramMessageLink).where(
            TelegramMessageLink.chat_id == chat_id,
            TelegramMessageLink.message_thread_id == thread_id,
            TelegramMessageLink.message_role == PROJECT_STATUS_DASHBOARD_ROLE,
        )
    )
    if link is not None and card.revision == link.projection_revision:
        return PreparedDelivery(
            DeliveryAction.NOOP,
            chat_id=chat_id,
            thread_id=thread_id,
        )
    if link is None:
        return PreparedDelivery(
            DeliveryAction.SEND_STATUS,
            chat_id=chat_id,
            thread_id=thread_id,
            html=card.html,
            rich_html=card.rich_html if rich_messages else None,
            revision=card.revision,
            message_role=PROJECT_STATUS_DASHBOARD_ROLE,
        )
    return PreparedDelivery(
        DeliveryAction.EDIT_STATUS,
        chat_id=link.chat_id,
        thread_id=link.message_thread_id,
        html=card.html,
        rich_html=card.rich_html if rich_messages else None,
        revision=card.revision,
        link_id=link.id,
        message_id=link.message_id,
        message_role=PROJECT_STATUS_DASHBOARD_ROLE,
    )


class TelegramDeliveryService:
    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        client: TelegramClient,
        *,
        owner: str,
        lease_seconds: int,
        max_attempts: int,
        retry_min_seconds: float,
        retry_max_seconds: float,
        topics: TopicRegistry | None = None,
        projects: ProjectRegistry | None = None,
        profiles: ProfileRegistry | None = None,
        trace_enabled: bool = True,
        trace_sample_percent: int = 100,
        trace_always_include_anomalies: bool = True,
        rich_messages: bool = False,
        artifacts: ArtifactStore | None = None,
        project_lead_enabled: bool = False,
    ) -> None:
        self._factory = session_factory
        self._client = client
        self._owner = owner
        self._lease_seconds = lease_seconds
        self._max_attempts = max_attempts
        self._retry_min = retry_min_seconds
        self._retry_max = retry_max_seconds
        self._topics = topics
        self._projects = projects
        self._profiles = profiles
        self._trace_enabled = trace_enabled
        self._trace_sample_percent = trace_sample_percent
        self._trace_always_include_anomalies = trace_always_include_anomalies
        self._project_lead_enabled = project_lead_enabled
        self._rich_messages = rich_messages
        self._artifacts = artifacts
        self._logger = get_logger(__name__)

    async def deliver_one(self) -> bool:
        async with self._factory.begin() as session:
            token = await claim_outbox_item(
                session,
                owner=self._owner,
                lease_seconds=self._lease_seconds,
                allowed_destinations=TELEGRAM_DESTINATIONS,
            )
        if token is None:
            return False
        try:
            async with self._factory() as session:
                item = await session.get(TransactionalOutbox, token.item_id)
                assert item is not None
                attempt_count = item.attempt_count
                prepared = await prepare_delivery(
                    session,
                    item,
                    self._topics,
                    projects=self._projects,
                    profiles=self._profiles,
                    trace_enabled=self._trace_enabled,
                    trace_sample_percent=self._trace_sample_percent,
                    trace_always_include_anomalies=self._trace_always_include_anomalies,
                    rich_messages=self._rich_messages,
                    artifacts=self._artifacts,
                    project_lead_enabled=self._project_lead_enabled,
                )
            if prepared.action == DeliveryAction.NOOP:
                await self._complete(token, prepared, None)
                return True
            try:
                if prepared.rich_html is not None:
                    try:
                        confirmed_message_id = await self._call_rich_telegram(prepared)
                    except RichMessageRejected:
                        # Only a definite API rejection permits a new send path.
                        # Timeouts/unknown IDs must not duplicate an accepted post.
                        prepared = replace(prepared, rich_html=None)
                        confirmed_message_id = await self._call_telegram(prepared)
                    else:
                        # The whole reply was delivered as one rich post/edit.
                        prepared = replace(prepared, discussion_parts=())
                else:
                    confirmed_message_id = await self._call_telegram(prepared)
            except BadRequest:
                # BadRequest subclasses NetworkError. An explicit API refusal is not
                # an unknown send, so it must not become LostTelegramResponse.
                raise
            except (TimedOut, NetworkError) as error:
                if prepared.action == DeliveryAction.SEND_PHOTO and _never_sent(error):
                    raise
                if prepared.action in {
                    DeliveryAction.SEND_PHOTO,
                    DeliveryAction.SEND_DOCUMENT,
                    DeliveryAction.SEND_STATUS,
                    DeliveryAction.SEND_CLARIFICATION,
                    DeliveryAction.SEND_PROJECT_WELCOME,
                    DeliveryAction.SEND_PROJECT_NAMES,
                    DeliveryAction.SEND_MODEL_PICKER,
                    DeliveryAction.SEND_HELP,
                    DeliveryAction.SEND_DISCUSSION_REPLY,
                }:
                    raise LostTelegramResponse("Telegram send outcome is unknown") from error
                raise
            await self._complete(token, prepared, confirmed_message_id)
            self._logger.info(
                "Telegram outbox item delivered",
                extra={"event": "telegram.delivery.delivered", "outbox_id": str(token.item_id)},
            )
        except LostTelegramResponse:
            await self._mark_ambiguous(token)
        except RetryAfter as error:
            await self._defer_rate_limit(token, error)
        except (BadRequest, Forbidden) as error:
            await self._dead_letter(token, f"telegram_{type(error).__name__.lower()}")
        except (TimedOut, NetworkError) as error:
            await self._handle_transient(token, attempt_count, type(error).__name__.lower())
        except TelegramError as error:
            await self._dead_letter(token, f"telegram_{type(error).__name__.lower()}")
        except PermanentDeliveryError as error:
            await self._dead_letter(token, error.category)
        except LeaseLost:
            self._logger.warning(
                "Telegram delivery lease was lost",
                extra={"event": "telegram.delivery.lease_lost", "outbox_id": str(token.item_id)},
            )
        return True

    async def _call_rich_telegram(self, prepared: PreparedDelivery) -> int | None:
        assert prepared.rich_html is not None
        if prepared.action in {DeliveryAction.EDIT_MESSAGE, DeliveryAction.EDIT_STATUS}:
            assert prepared.message_id is not None
            await self._client.edit_rich_message(
                chat_id=prepared.chat_id, message_id=prepared.message_id, html=prepared.rich_html
            )
            return None
        assert prepared.action in {DeliveryAction.SEND_DISCUSSION_REPLY, DeliveryAction.SEND_STATUS}
        message_id = await self._client.send_rich_message(
            chat_id=prepared.chat_id,
            thread_id=prepared.thread_id,
            html=prepared.rich_html,
            disable_notification=prepared.disable_notification,
        )
        if type(message_id) is not int or message_id <= 0:
            raise LostTelegramResponse("rich send returned no confirmed message ID")
        return message_id

    async def _call_telegram(self, prepared: PreparedDelivery) -> int | None:
        if prepared.action == DeliveryAction.EDIT_REPLY_MARKUP:
            assert prepared.message_id is not None
            await self._client.edit_reply_markup(
                chat_id=prepared.chat_id,
                message_id=prepared.message_id,
                callback_buttons=prepared.callback_buttons,
            )
            return None
        if prepared.action == DeliveryAction.SEND_DOCUMENT:
            message_id = await self._client.send_document(
                chat_id=prepared.chat_id,
                thread_id=prepared.thread_id,
                content=prepared.document_content,
                filename=prepared.document_filename,
                caption=prepared.html,
            )
            if type(message_id) is not int or message_id <= 0:
                raise LostTelegramResponse("document send returned no confirmed message ID")
            return message_id
        if prepared.action == DeliveryAction.SEND_PHOTO:
            return await self._client.send_photo(
                chat_id=prepared.chat_id,
                thread_id=prepared.thread_id,
                photo=prepared.photo,
                caption=prepared.html,
                disable_notification=prepared.disable_notification,
            )
        if prepared.action in {
            DeliveryAction.SEND_STATUS,
            DeliveryAction.SEND_CLARIFICATION,
            DeliveryAction.SEND_PROJECT_WELCOME,
            DeliveryAction.SEND_PROJECT_NAMES,
            DeliveryAction.SEND_MODEL_PICKER,
            DeliveryAction.SEND_HELP,
            DeliveryAction.SEND_DISCUSSION_REPLY,
        }:
            try:
                message_id = await self._client.send_message(
                    chat_id=prepared.chat_id,
                    thread_id=prepared.thread_id,
                    html=prepared.html,
                    buttons=prepared.buttons,
                    task_id=prepared.task_id,
                    approval_id=prepared.approval_id,
                    callback_buttons=prepared.callback_buttons,
                    disable_notification=prepared.disable_notification,
                )
            except BadRequest:
                if prepared.fallback_html is None:
                    raise
                message_id = await self._client.send_message(
                    chat_id=prepared.chat_id,
                    thread_id=prepared.thread_id,
                    html=prepared.fallback_html,
                    buttons=prepared.buttons,
                    task_id=prepared.task_id,
                    approval_id=prepared.approval_id,
                    callback_buttons=prepared.callback_buttons,
                    disable_notification=prepared.disable_notification,
                )
            if not message_id:
                raise LostTelegramResponse("Telegram returned no confirmed message ID")
            if prepared.pin_after_send:
                await self._client.pin_message(chat_id=prepared.chat_id, message_id=message_id)
            return message_id
        if prepared.action == DeliveryAction.DELETE_MESSAGE:
            assert prepared.message_id is not None
            await self._client.delete_message(
                chat_id=prepared.chat_id,
                message_id=prepared.message_id,
            )
            return None
        assert prepared.message_id is not None
        try:
            await self._client.edit_message(
                chat_id=prepared.chat_id,
                message_id=prepared.message_id,
                html=prepared.html,
                buttons=prepared.buttons,
                task_id=prepared.task_id,
                approval_id=prepared.approval_id,
                callback_buttons=prepared.callback_buttons,
            )
        except BadRequest as error:
            if prepared.detached_run_id is not None and "to edit not found" in str(error).lower():
                # The owner deleted the card of a run that may go on for days: post it again,
                # its stop button included, instead of failing every later edit.
                return await self._call_telegram(
                    replace(prepared, action=DeliveryAction.SEND_MODEL_PICKER, message_id=None)
                )
            if prepared.fallback_html is None:
                raise
            await self._client.edit_message(
                chat_id=prepared.chat_id,
                message_id=prepared.message_id,
                html=prepared.fallback_html,
                buttons=prepared.buttons,
                task_id=prepared.task_id,
                approval_id=prepared.approval_id,
                callback_buttons=prepared.callback_buttons,
            )
        return None

    async def _complete(
        self,
        token: OutboxLeaseToken,
        prepared: PreparedDelivery,
        confirmed_message_id: int | None,
    ) -> None:
        async with self._factory.begin() as session:
            if prepared.action == DeliveryAction.SEND_DOCUMENT:
                assert confirmed_message_id is not None
                session.add(
                    TelegramMessageLink(
                        chat_id=prepared.chat_id,
                        message_thread_id=prepared.thread_id,
                        message_id=confirmed_message_id,
                        task_id=prepared.task_id,
                        run_id=prepared.run_id,
                        step_id=prepared.step_id,
                        message_role="task_result_archive",
                    )
                )
            if prepared.action == DeliveryAction.SEND_STATUS:
                assert prepared.revision is not None
                assert confirmed_message_id is not None
                message_role = prepared.message_role or "task_status"
                if message_role == "task_control_snapshot":
                    # Promote only a confirmed send, retaining old reply lineage.
                    task = await session.get(Task, prepared.task_id, with_for_update=True)
                    if task is None:
                        raise LeaseLost("task disappeared before snapshot confirmation")
                    previous = await session.scalars(
                        select(TelegramMessageLink).where(
                            TelegramMessageLink.task_id == task.id,
                            TelegramMessageLink.message_role == "task_status",
                        )
                    )
                    for previous_link in previous:
                        previous_link.message_role = "task_status_archived"
                    message_role = "task_status"
                    if task.version != prepared.revision:
                        session.add(
                            TransactionalOutbox(
                                destination="telegram",
                                operation_type="send_message",
                                linked_entity_type="task",
                                linked_entity_id=task.id,
                                idempotency_key=f"task:snapshot-refresh:{confirmed_message_id}:{task.id}",
                                payload={
                                    "role": "intake_ack",
                                    "task_id": str(task.id),
                                    "chat_id": prepared.chat_id,
                                    "message_thread_id": prepared.thread_id,
                                },
                            )
                        )
                if (
                    prepared.message_role
                    not in {PROJECT_STATUS_DASHBOARD_ROLE, WORK_PACKAGE_STATUS_ROLE}
                    and prepared.work_package_id is None
                    and not (prepared.message_role or "").startswith(
                        ("ls:", "lq:", "lp:", "la:", "lf:", "lw:", "lr:", "lm:", "mu:", "td:")
                    )
                ):
                    assert prepared.task_id is not None
                if message_role == WORK_PACKAGE_PLAN_ROLE and prepared.work_package_id is not None:
                    await retire_plan_cards(session, prepared.work_package_id)
                session.add(
                    TelegramMessageLink(
                        chat_id=prepared.chat_id,
                        message_thread_id=prepared.thread_id,
                        message_id=confirmed_message_id,
                        task_id=prepared.task_id,
                        run_id=prepared.run_id,
                        step_id=prepared.step_id,
                        approval_id=prepared.approval_id,
                        work_package_id=prepared.work_package_id,
                        plan_revision_id=prepared.plan_revision_id,
                        control_status_generation=prepared.control_status_generation,
                        message_role=message_role,
                        projection_revision=prepared.revision,
                    )
                )
            elif prepared.action == DeliveryAction.EDIT_STATUS:
                assert prepared.link_id is not None and prepared.revision is not None
                link = await session.get(TelegramMessageLink, prepared.link_id)
                if link is None:
                    raise LeaseLost(f"Telegram projection disappeared: {prepared.link_id}")
                # Dashboard revisions are content identities, not ordered
                # counters. Persist the exact successfully delivered hash.
                # Other cards retain their monotonic stale-edit protection.
                if (
                    prepared.message_role == PROJECT_STATUS_DASHBOARD_ROLE
                    or prepared.content_revision
                    or prepared.revision > link.projection_revision
                ):
                    link.projection_revision = prepared.revision
                # A task card changes roles in place (work -> approval ->
                # result). Keep the callback target synchronized with the
                # buttons rendered by this exact edit.
                link.approval_id = prepared.approval_id
                if (
                    prepared.message_role == WORK_PACKAGE_STATUS_ROLE
                    or prepared.work_package_id is not None
                ):
                    link.work_package_id = prepared.work_package_id
                    link.plan_revision_id = prepared.plan_revision_id
                    link.control_status_generation = prepared.control_status_generation
            elif prepared.detached_run_id is not None and confirmed_message_id is not None:
                run = await session.get(DetachedRun, prepared.detached_run_id, with_for_update=True)
                if run is not None:
                    run.card_message_id = confirmed_message_id
            elif prepared.action == DeliveryAction.SEND_CLARIFICATION:
                assert confirmed_message_id is not None
                session.add(
                    TelegramMessageLink(
                        chat_id=prepared.chat_id,
                        message_thread_id=prepared.thread_id,
                        message_id=confirmed_message_id,
                        task_id=prepared.task_id,
                        message_role="clarification",
                    )
                )
            elif (
                prepared.action == DeliveryAction.EDIT_MESSAGE
                and prepared.message_role == DISCUSSION_REPLY_DESTINATION
                and prepared.task_id is not None
            ):
                assert prepared.link_id is not None
                link = await session.get(TelegramMessageLink, prepared.link_id)
                assert link is not None
                link.message_role = DISCUSSION_REPLY_DESTINATION
                link.task_id = prepared.task_id
            elif prepared.action == DeliveryAction.SEND_DISCUSSION_REPLY:
                assert confirmed_message_id is not None
                session.add(
                    TelegramMessageLink(
                        chat_id=prepared.chat_id,
                        message_thread_id=prepared.thread_id,
                        message_id=confirmed_message_id,
                        task_id=prepared.task_id,
                        message_role=prepared.message_role or DISCUSSION_REPLY_DESTINATION,
                    )
                )
            elif prepared.action == DeliveryAction.SEND_PROJECT_WELCOME:
                assert confirmed_message_id is not None
                session.add(
                    TelegramMessageLink(
                        chat_id=prepared.chat_id,
                        message_thread_id=prepared.thread_id,
                        message_id=confirmed_message_id,
                        task_id=prepared.task_id,
                        message_role=prepared.message_role or "project_welcome",
                    )
                )
            elif prepared.action == DeliveryAction.SEND_PROJECT_NAMES:
                assert prepared.task_id is not None and prepared.revision is not None
                assert confirmed_message_id is not None
                session.add(
                    TelegramMessageLink(
                        chat_id=prepared.chat_id,
                        message_thread_id=prepared.thread_id,
                        message_id=confirmed_message_id,
                        task_id=prepared.task_id,
                        message_role="project_naming",
                        projection_revision=prepared.revision,
                    )
                )
            elif prepared.action == DeliveryAction.DELETE_MESSAGE:
                # Project-naming deletes track a projection link; /update command deletes do not.
                if prepared.link_id is not None:
                    link = await session.get(TelegramMessageLink, prepared.link_id)
                    if link is not None:
                        await session.delete(link)
            more_discussion_parts = prepared.discussion_part_index + 1 < len(
                prepared.discussion_parts
            )
            if more_discussion_parts:
                item = await session.get(TransactionalOutbox, token.item_id)
                assert item is not None
                next_index = prepared.discussion_part_index + 1
                prefix = (
                    "chat_notice" if prepared.message_role == "chat_notice" else "discussion_reply"
                )
                # Next send becomes claimable ONLY after this confirmed part,
                # in the same fenced transaction as complete_outbox_item.
                await OutboxRepository(session).enqueue(
                    destination=item.destination,
                    operation_type="send_message",
                    entity_type=item.linked_entity_type,
                    entity_id=item.linked_entity_id,
                    idempotency_key=f"{prefix}:{item.linked_entity_id}:part:{next_index}",
                    payload={
                        **item.payload,
                        "reply_part_index": next_index,
                        "reply_parts": [list(part) for part in prepared.discussion_parts],
                    },
                )
            if (
                prepared.message_role == DISCUSSION_REPLY_DESTINATION
                and prepared.project_id is not None
                and prepared.thread_id is not None
                and not more_discussion_parts
            ):
                from vuzol.discussion.chat_memory import publish_reply_summary

                item = await session.get(TransactionalOutbox, token.item_id)
                assert item is not None
                await publish_reply_summary(session, item)
                await enqueue_project_topic_idle(
                    session,
                    chat_id=prepared.chat_id,
                    thread_id=prepared.thread_id,
                    project_id=prepared.project_id,
                    source_outbox_id=token.item_id,
                )
            message_id = confirmed_message_id
            if (
                message_id is not None
                and prepared.action == DeliveryAction.SEND_STATUS
                and not (prepared.message_role or "").startswith("la:")
            ):
                from vuzol.telegram.attention import refresh_attention_links

                await session.flush()
                source_link = await session.scalar(
                    select(TelegramMessageLink).where(
                        TelegramMessageLink.chat_id == prepared.chat_id,
                        TelegramMessageLink.message_id == message_id,
                    )
                )
                if source_link is not None:
                    await refresh_attention_links(session, source_link)
            await complete_outbox_item(session, token)

    async def _mark_ambiguous(self, token: OutboxLeaseToken) -> None:
        async with self._factory.begin() as session:
            await mark_outbox_ambiguous(session, token)
            await _enqueue_delivery_failure(session, token.item_id, ambiguous=True)

    async def _handle_transient(
        self, token: OutboxLeaseToken, attempt_count: int, category: str
    ) -> None:
        if attempt_count >= self._max_attempts:
            await self._dead_letter(token, category)
            return
        delay = min(self._retry_max, self._retry_min * (2 ** (attempt_count - 1)))
        async with self._factory.begin() as session:
            await retry_outbox_item(session, token, delay_seconds=delay, error_category=category)

    async def _defer_rate_limit(self, token: OutboxLeaseToken, error: RetryAfter) -> None:
        """Honor Telegram backpressure without consuming the retry budget."""

        retry_after = error.retry_after
        delay = (
            retry_after.total_seconds() if hasattr(retry_after, "total_seconds") else retry_after
        )
        delay_seconds = max(self._retry_min, min(self._retry_max, float(delay)))
        async with self._factory.begin() as session:
            await defer_outbox_item(
                session,
                token,
                delay_seconds=delay_seconds,
                reason="retryafter",
            )

    async def _dead_letter(self, token: OutboxLeaseToken, category: str) -> None:
        async with self._factory.begin() as session:
            await dead_letter_outbox_item(session, token, error_category=category[:100])
            await _enqueue_delivery_failure(session, token.item_id)


async def _enqueue_delivery_failure(
    session: AsyncSession,
    item_id: uuid.UUID,
    *,
    ambiguous: bool = False,
) -> None:
    from vuzol.discussion.chat_recovery import enqueue_chat_failure

    item = await session.get(TransactionalOutbox, item_id)
    if item is None or item.payload.get("role") != "discussion_reply":
        return
    try:
        task_id = uuid.UUID(str(item.payload["worker_task_id"]))
    except (KeyError, ValueError):
        return
    task = await session.get(Task, task_id)
    if task is not None and task.task_type == "discussion_agent_internal":
        await enqueue_chat_failure(
            session,
            task,
            key=f"chat:delivery-failed:{item.id}:{item.lease_generation}",
            delivery=True,
            ambiguous=ambiguous,
        )


async def run_delivery_loop(
    service: DeliveryRunner,
    *,
    poll_interval_seconds: float,
    stop_event: asyncio.Event,
) -> None:
    logger = get_logger(__name__)
    logger.info("Telegram delivery ready", extra={"event": "telegram.delivery.ready"})
    while not stop_event.is_set():
        delivered = await service.deliver_one()
        if not delivered:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=poll_interval_seconds)
    logger.info("Telegram delivery stopped", extra={"event": "telegram.delivery.stopped"})
