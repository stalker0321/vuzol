"""Telegram message linkage, intake, and control-action tables."""

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from vuzol.storage.base import Base
from vuzol.storage.models._common import JSON_ARRAY, JSON_OBJECT, IdentityMixin
from vuzol.storage.types import (
    ControlActionStatus,
    IntakeStatus,
    enum_type,
)


class TelegramMessageLink(IdentityMixin, Base):
    __tablename__ = "telegram_message_links"
    __table_args__ = (
        UniqueConstraint("chat_id", "message_id", name="uq_telegram_chat_message"),
        Index(
            "uq_telegram_topic_work_package_status",
            "chat_id",
            "message_thread_id",
            unique=True,
            postgresql_where=text("message_role = 'work_package_status'"),
        ),
        ForeignKeyConstraint(
            ["plan_revision_id", "work_package_id"],
            ["plan_revisions.id", "plan_revisions.work_package_id"],
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "(work_package_id IS NULL AND plan_revision_id IS NULL) OR "
            "(work_package_id IS NOT NULL AND plan_revision_id IS NOT NULL)",
            name="telegram_message_link_package_revision_shape",
        ),
        CheckConstraint(
            "control_status_generation IS NULL OR control_status_generation >= 1",
            name="telegram_message_link_control_generation_positive",
        ),
        CheckConstraint(
            "control_status_generation IS NULL OR work_package_id IS NOT NULL",
            name="telegram_message_link_control_generation_target",
        ),
    )

    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_thread_id: Mapped[int | None] = mapped_column(BigInteger)
    message_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    task_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("tasks.id", ondelete="RESTRICT"))
    run_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("runs.id", ondelete="RESTRICT"))
    step_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("steps.id", ondelete="RESTRICT"))
    approval_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("approvals.id", ondelete="RESTRICT")
    )
    work_package_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)
    plan_revision_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    control_status_generation: Mapped[int | None] = mapped_column(Integer)
    message_role: Mapped[str] = mapped_column(String(50), nullable=False)
    projection_revision: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class TelegramIntakeMessage(IdentityMixin, Base):
    __tablename__ = "telegram_intake_messages"
    __table_args__ = (UniqueConstraint("chat_id", "message_id", name="uq_intake_chat_message"),)

    inbox_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("external_inbox.id", ondelete="RESTRICT"), nullable=False, unique=True
    )
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    task_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), index=True
    )
    original_text: Mapped[str | None] = mapped_column(Text)
    attachments: Mapped[list[dict[str, Any]]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=JSON_ARRAY
    )
    affinity_kind: Mapped[str | None] = mapped_column(String(50))
    ambiguous_task_ids: Mapped[list[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=JSON_ARRAY
    )
    status: Mapped[IntakeStatus] = mapped_column(
        enum_type(IntakeStatus, "intake_status"),
        nullable=False,
        default=IntakeStatus.RECEIVED,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class TelegramControlAction(IdentityMixin, Base):
    __tablename__ = "telegram_control_actions"

    external_action_id: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    action_kind: Mapped[str] = mapped_column(String(50), nullable=False)
    requested_by_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    task_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), index=True
    )
    step_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("steps.id", ondelete="RESTRICT"))
    approval_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("approvals.id", ondelete="RESTRICT")
    )
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    status: Mapped[ControlActionStatus] = mapped_column(
        enum_type(ControlActionStatus, "control_action_status"),
        nullable=False,
        default=ControlActionStatus.QUEUED,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
