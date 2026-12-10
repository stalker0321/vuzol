"""Project discussion sessions, conversation history, decisions, and memory."""

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Computed,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, TSVECTOR, UUID
from sqlalchemy.orm import Mapped, mapped_column

from vuzol.storage.base import Base
from vuzol.storage.models._common import IdentityMixin, TimestampMixin
from vuzol.storage.types import (
    AcceptedDecisionStatus,
    ConversationSummaryGenerator,
    ConversationTurnRole,
    ConversationTurnSource,
    DiscussionSessionStatus,
    InteractionMode,
    MemoryScope,
    MemoryUnitStatus,
    enum_type,
)


class ProjectDiscussionSession(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "project_discussion_sessions"
    __table_args__ = (
        CheckConstraint("summary_revision >= 0", name="discussion_summary_revision_nonnegative"),
        CheckConstraint("version >= 1", name="discussion_session_version_positive"),
        Index(
            "uq_active_project_discussion_topic",
            "chat_id",
            "message_thread_id",
            unique=True,
            postgresql_where=text("status = 'active'"),
        ),
        Index("ix_project_discussion_project_status", "project_id", "status"),
        ForeignKeyConstraint(
            ["active_work_package_id", "id"],
            ["work_packages.id", "work_packages.session_id"],
            ondelete="RESTRICT",
            use_alter=True,
            name="fk_discussion_active_work_package",
        ),
    )

    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[DiscussionSessionStatus] = mapped_column(
        enum_type(DiscussionSessionStatus, "discussion_session_status"),
        nullable=False,
        default=DiscussionSessionStatus.ACTIVE,
    )
    summary_revision: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    active_work_package_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))


class ConversationTurn(IdentityMixin, Base):
    __tablename__ = "conversation_turns"
    __table_args__ = (
        UniqueConstraint("session_id", "ordinal", name="uq_conversation_turn_ordinal"),
        CheckConstraint("ordinal >= 1", name="conversation_turn_ordinal_positive"),
        CheckConstraint(
            "classifier_confidence IS NULL OR "
            "(classifier_confidence >= 0 AND classifier_confidence <= 1)",
            name="conversation_turn_confidence_range",
        ),
        CheckConstraint(
            "NOT should_create_task OR classifier_mode = 'task_request'",
            name="conversation_turn_task_mode_consistent",
        ),
        CheckConstraint(
            "char_length(content) BETWEEN 1 AND 100000",
            name="conversation_turn_content_bounded",
        ),
        CheckConstraint("char_length(content_hash) = 64", name="conversation_turn_hash_length"),
    )

    session_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("project_discussion_sessions.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    role: Mapped[ConversationTurnRole] = mapped_column(
        enum_type(ConversationTurnRole, "conversation_turn_role"), nullable=False
    )
    source: Mapped[ConversationTurnSource] = mapped_column(
        enum_type(ConversationTurnSource, "conversation_turn_source"), nullable=False
    )
    intake_message_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("telegram_intake_messages.id", ondelete="RESTRICT"), unique=True
    )
    content: Mapped[str] = mapped_column(Text, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    classifier_mode: Mapped[InteractionMode] = mapped_column(
        enum_type(InteractionMode, "interaction_mode"), nullable=False
    )
    classifier_confidence: Mapped[Decimal | None] = mapped_column(Numeric(5, 4))
    classifier_prompt_version: Mapped[str | None] = mapped_column(String(100))
    should_create_task: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    override_kind: Mapped[str | None] = mapped_column(String(50))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class ConversationSummary(IdentityMixin, Base):
    __tablename__ = "conversation_summaries"
    __table_args__ = (
        UniqueConstraint("session_id", "revision", name="uq_conversation_summary_revision"),
        CheckConstraint("revision >= 1", name="conversation_summary_revision_positive"),
        CheckConstraint(
            "covered_through_turn_ordinal >= 1",
            name="conversation_summary_covered_turn_positive",
        ),
        CheckConstraint(
            "char_length(body) BETWEEN 1 AND 100000", name="conversation_summary_body_bounded"
        ),
        CheckConstraint("char_length(content_hash) = 64", name="conversation_summary_hash_length"),
    )

    session_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("project_discussion_sessions.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    revision: Mapped[int] = mapped_column(Integer, nullable=False)
    body: Mapped[str] = mapped_column(Text, nullable=False)
    covered_through_turn_ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    generator: Mapped[ConversationSummaryGenerator] = mapped_column(
        enum_type(ConversationSummaryGenerator, "conversation_summary_generator"), nullable=False
    )
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class AcceptedDecision(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "accepted_decisions"
    __table_args__ = (
        CheckConstraint("char_length(key) BETWEEN 1 AND 64", name="accepted_decision_key_bounded"),
        CheckConstraint("key ~ '^[a-z0-9]+(?:-[a-z0-9]+)*$'", name="accepted_decision_key_slug"),
        CheckConstraint(
            "char_length(statement) BETWEEN 1 AND 500",
            name="accepted_decision_statement_bounded",
        ),
        Index(
            "uq_active_accepted_decision_key",
            "session_id",
            "key",
            unique=True,
            postgresql_where=text("status = 'active'"),
        ),
    )

    session_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("project_discussion_sessions.id", ondelete="RESTRICT"),
        nullable=False,
        index=True,
    )
    key: Mapped[str] = mapped_column(String(64), nullable=False)
    statement: Mapped[str] = mapped_column(Text, nullable=False)
    source_turn_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("conversation_turns.id", ondelete="RESTRICT")
    )
    accepted_by_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[AcceptedDecisionStatus] = mapped_column(
        enum_type(AcceptedDecisionStatus, "accepted_decision_status"),
        nullable=False,
        default=AcceptedDecisionStatus.ACTIVE,
    )


class MemoryUnit(IdentityMixin, TimestampMixin, Base):
    """Derived memory and lead notebook notes with explicit scope and provenance.

    Derived units reference accepted decisions rather than duplicating their
    authority. Notebook notes are curated by the lead through command receipts.
    Both retain supersession/retraction history.
    """

    __tablename__ = "memory_units"
    __table_args__ = (
        CheckConstraint(
            "unit_type IN ('decision_template', 'outcome_template', 'observation', 'lesson', "
            "'notebook_note', 'decision_entry')",
            name="memory_unit_type_bounded",
        ),
        CheckConstraint(
            "(scope = 'project' AND project_id IS NOT NULL) OR "
            "(scope IN ('session', 'global') AND project_id IS NULL)",
            name="memory_unit_scope_project",
        ),
        CheckConstraint(
            "unit_type <> 'notebook_note' OR "
            "(scope IN ('project', 'global') AND char_length(text) <= 600)",
            name="memory_unit_notebook_bounded",
        ),
        CheckConstraint("char_length(text) BETWEEN 1 AND 4000", name="memory_unit_text_bounded"),
        CheckConstraint(
            "unit_type <> 'decision_entry' OR scope = 'project'",
            name="memory_unit_decision_scope",
        ),
        CheckConstraint(
            "char_length(extraction_identity) BETWEEN 1 AND 255",
            name="memory_unit_extraction_identity_bounded",
        ),
        UniqueConstraint("extraction_identity", name="uq_memory_unit_extraction_identity"),
        Index("ix_memory_units_project_type_status", "project_id", "unit_type", "status"),
        Index(
            "ix_memory_units_chain",
            "project_id",
            "session_id",
            "unit_type",
            "source_key",
        ),
        Index("ix_memory_units_source_artifact", "source_artifact_id"),
        Index(
            "ix_memory_units_text_search",
            "text_search",
            postgresql_using="gin",
        ),
    )

    project_id: Mapped[str | None] = mapped_column(String(100), index=True)
    session_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("project_discussion_sessions.id", ondelete="RESTRICT"), index=True
    )
    scope: Mapped[MemoryScope] = mapped_column(
        enum_type(MemoryScope, "memory_scope", length=30), nullable=False
    )
    goal_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("managed_goals.id", ondelete="RESTRICT")
    )
    unit_type: Mapped[str] = mapped_column(String(30), nullable=False)
    details: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    status: Mapped[MemoryUnitStatus] = mapped_column(
        enum_type(MemoryUnitStatus, "memory_unit_status"),
        nullable=False,
        default=MemoryUnitStatus.HYPOTHESIS,
    )
    text: Mapped[str] = mapped_column(Text, nullable=False)
    text_search: Mapped[str] = mapped_column(
        TSVECTOR,
        Computed(
            "to_tsvector('simple', text || CASE WHEN unit_type = 'decision_entry' "
            "THEN ' ' || coalesce(details::text, '') ELSE '' END)",
            persisted=True,
        ),
    )
    trigger_event_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    extractor_version: Mapped[str] = mapped_column(String(30), nullable=False)
    source_event_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("events.id", ondelete="RESTRICT")
    )
    source_decision_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("accepted_decisions.id", ondelete="RESTRICT"), index=True
    )
    source_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("artifacts.id", ondelete="RESTRICT")
    )
    source_turn_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("conversation_turns.id", ondelete="RESTRICT")
    )
    source_summary_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    source_key: Mapped[str | None] = mapped_column(String(64))
    effective_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    # NOTE: func.now(), not text("now()"): the `text` column above shadows the
    # sqlalchemy.text() helper inside this class namespace.
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    superseded_by: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("memory_units.id", ondelete="RESTRICT")
    )
    superseded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    extraction_identity: Mapped[str] = mapped_column(String(255), nullable=False)
    tombstone_event_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    redaction_revision: Mapped[str | None] = mapped_column(String(64))
