"""Task lifecycle core: tasks, events, inbox/outbox, approvals."""

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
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
from vuzol.storage.models._common import JSON_OBJECT, IdentityMixin, TimestampMixin
from vuzol.storage.types import (
    ApprovalStatus,
    DeliveryStatus,
    InboxStatus,
    RiskLevel,
    TaskStatus,
    enum_type,
)


class Task(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "tasks"
    __table_args__ = (
        CheckConstraint(
            "topic_task_number IS NULL OR topic_task_number BETWEEN 1 AND 9999",
            name="topic_task_number_range",
        ),
        CheckConstraint("budget_epoch >= 0", name="tasks_budget_epoch_nonnegative"),
        UniqueConstraint(
            "source_chat_id",
            "source_thread_id",
            "topic_task_number",
            name="uq_task_topic_number",
        ),
        UniqueConstraint("source_chat_id", "public_task_number", name="uq_task_public_number"),
    )

    user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_chat_id: Mapped[int | None] = mapped_column(BigInteger)
    source_thread_id: Mapped[int | None] = mapped_column(BigInteger)
    # Explicit ingress origin (telegram/cli/api/legacy). NULL chat means no
    # chat; no sentinel value (such as 0) carries that meaning.
    ingress_source: Mapped[str | None] = mapped_column(String(20))
    topic_task_number: Mapped[int | None] = mapped_column(Integer)
    public_task_number: Mapped[int | None] = mapped_column(BigInteger)
    project_id: Mapped[str | None] = mapped_column(String(100), index=True)
    original_text: Mapped[str] = mapped_column(Text, nullable=False)
    transcript: Mapped[str | None] = mapped_column(Text)
    voice_reference: Mapped[str | None] = mapped_column(String(500))
    task_draft: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    draft_schema_version: Mapped[str | None] = mapped_column(String(100))
    interpreter_profile: Mapped[str | None] = mapped_column(String(100))
    prompt_version: Mapped[str | None] = mapped_column(String(100))
    status: Mapped[TaskStatus] = mapped_column(
        enum_type(TaskStatus, "task_status"), nullable=False, default=TaskStatus.RECEIVED
    )
    risk: Mapped[RiskLevel] = mapped_column(
        enum_type(RiskLevel, "risk_level"), nullable=False, default=RiskLevel.LOW
    )
    task_type: Mapped[str] = mapped_column(String(100), nullable=False)
    parent_task_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT")
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    budget_epoch: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    # D1 identity (additive, nullable): typed ref to the source discussion
    # turn/goal (cf. AcceptedDecision.source_turn_id) + current spec/intent
    # revision pointer. NULL = legacy/unknown provenance, never backfilled.
    source_turn_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("conversation_turns.id", ondelete="RESTRICT"), index=True
    )
    spec_revision: Mapped[str | None] = mapped_column(String(64))


class TopicTaskCounter(IdentityMixin, Base):
    __tablename__ = "topic_task_counters"
    __table_args__ = (
        CheckConstraint("last_number BETWEEN 1 AND 9999", name="last_number_range"),
        UniqueConstraint("chat_id", "message_thread_id", name="uq_topic_task_counter"),
    )

    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    last_number: Mapped[int] = mapped_column(Integer, nullable=False)


class Event(IdentityMixin, Base):
    __tablename__ = "events"
    __table_args__ = (Index("ix_events_entity_time", "entity_type", "entity_id", "created_at"),)

    entity_type: Mapped[str] = mapped_column(String(50), nullable=False)
    entity_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    event_type: Mapped[str] = mapped_column(String(100), nullable=False)
    actor_type: Mapped[str] = mapped_column(String(50), nullable=False)
    actor_id: Mapped[str | None] = mapped_column(String(200))
    previous_state: Mapped[str | None] = mapped_column(String(100))
    new_state: Mapped[str | None] = mapped_column(String(100))
    correlation_id: Mapped[str | None] = mapped_column(String(100), index=True)
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()"), index=True
    )


class ExternalInbox(IdentityMixin, Base):
    __tablename__ = "external_inbox"
    __table_args__ = (
        UniqueConstraint(
            "source", "consumer", "external_event_id", name="uq_inbox_external_identity"
        ),
    )

    source: Mapped[str] = mapped_column(String(50), nullable=False)
    consumer: Mapped[str] = mapped_column(String(100), nullable=False)
    external_event_id: Mapped[str] = mapped_column(String(255), nullable=False)
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    raw_payload_reference: Mapped[str | None] = mapped_column(String(500))
    status: Mapped[InboxStatus] = mapped_column(
        enum_type(InboxStatus, "inbox_status"), nullable=False, default=InboxStatus.RECEIVED
    )
    outcome: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    linked_entity_type: Mapped[str | None] = mapped_column(String(50))
    linked_entity_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class TransactionalOutbox(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "transactional_outbox"
    __table_args__ = (
        UniqueConstraint("destination", "idempotency_key", name="uq_outbox_idempotency"),
        Index(
            "ix_outbox_queue",
            "available_at",
            "created_at",
            postgresql_where=text("status IN ('pending', 'ambiguous')"),
        ),
    )

    destination: Mapped[str] = mapped_column(String(100), nullable=False)
    operation_type: Mapped[str] = mapped_column(String(100), nullable=False)
    linked_entity_type: Mapped[str] = mapped_column(String(50), nullable=False)
    linked_entity_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    event_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("events.id", ondelete="RESTRICT"))
    projection_revision: Mapped[int | None] = mapped_column(Integer)
    idempotency_key: Mapped[str] = mapped_column(String(255), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    artifact_reference: Mapped[str | None] = mapped_column(String(500))
    status: Mapped[DeliveryStatus] = mapped_column(
        enum_type(DeliveryStatus, "delivery_status"),
        nullable=False,
        default=DeliveryStatus.PENDING,
    )
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    last_error_category: Mapped[str | None] = mapped_column(String(100))
    last_error_ambiguous: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    lease_owner: Mapped[str | None] = mapped_column(String(200))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_generation: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    delivered_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    retention_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Approval(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "approvals"

    step_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("steps.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    action_envelope_hash: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    requested_action: Mapped[str] = mapped_column(Text, nullable=False)
    normalized_target: Mapped[str] = mapped_column(Text, nullable=False)
    human_summary: Mapped[str] = mapped_column(Text, nullable=False)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    status: Mapped[ApprovalStatus] = mapped_column(
        enum_type(ApprovalStatus, "approval_status"),
        nullable=False,
        default=ApprovalStatus.PENDING,
    )
    requested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    deciding_user_id: Mapped[int | None] = mapped_column(BigInteger)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    consumed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
