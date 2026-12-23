"""Project registry, provisioning, environments, and task queue tables."""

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
from vuzol.storage.models._common import JSON_ARRAY, JSON_OBJECT, IdentityMixin, TimestampMixin
from vuzol.storage.types import (
    ProjectNamingStatus,
    ProjectProvisioningStatus,
    enum_type,
)


class TopicMapping(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "topic_mappings"
    __table_args__ = (
        UniqueConstraint("chat_id", "message_thread_id", name="uq_topic_chat_thread"),
    )

    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    topic_kind: Mapped[str] = mapped_column(String(50), nullable=False)
    project_id: Mapped[str | None] = mapped_column(String(100))
    accepts_new_tasks: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    default_workflow: Mapped[str] = mapped_column(String(100), nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    conversation_mode: Mapped[str] = mapped_column(
        String(16), nullable=False, default="think", server_default="think"
    )
    conversation_mode_message_id: Mapped[int | None] = mapped_column(BigInteger)


class ProjectDependencySource(IdentityMixin, TimestampMixin, Base):
    """One user-originated custom dependency source scoped to a project/package."""

    __tablename__ = "project_dependency_sources"
    __table_args__ = (
        UniqueConstraint(
            "project_id",
            "ecosystem",
            "package_name",
            "source_kind",
            "source_url",
            "source_pin",
            name="uq_project_dependency_source_exact",
        ),
        CheckConstraint(
            "ecosystem IN ('python', 'node')",
            name="project_dependency_source_ecosystem",
        ),
        CheckConstraint(
            "source_kind IN ('git', 'https')",
            name="project_dependency_source_kind",
        ),
        CheckConstraint(
            "(source_kind = 'git' AND source_pin ~ '^[0-9a-f]{40}$') OR "
            "(source_kind = 'https' AND source_pin ~ '^[0-9a-f]{64}$')",
            name="project_dependency_source_pin",
        ),
        CheckConstraint(
            "ecosystem <> 'node' OR source_kind = 'git'",
            name="project_dependency_source_node_git_only",
        ),
    )

    project_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    ecosystem: Mapped[str] = mapped_column(String(20), nullable=False)
    package_name: Mapped[str] = mapped_column(String(214), nullable=False)
    source_kind: Mapped[str] = mapped_column(String(20), nullable=False)
    source_url: Mapped[str] = mapped_column(String(500), nullable=False)
    source_pin: Mapped[str] = mapped_column(String(64), nullable=False)
    created_by_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class SecretIngressRequest(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "secret_ingress_requests"

    token_hash: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    secret_name: Mapped[str] = mapped_column(String(100), nullable=False)
    requested_by_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    message_thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending")
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    consumed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    cancelled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ProjectProvisioning(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "project_provisioning"

    task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), nullable=False, unique=True
    )
    requested_by_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    display_name: Mapped[str] = mapped_column(String(100), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    repository_path: Mapped[str] = mapped_column(String(500), nullable=False)
    source_repository_url: Mapped[str | None] = mapped_column(String(1000))
    default_branch: Mapped[str] = mapped_column(String(255), nullable=False, default="main")
    topic_thread_id: Mapped[int | None] = mapped_column(BigInteger, unique=True)
    status: Mapped[ProjectProvisioningStatus] = mapped_column(
        enum_type(ProjectProvisioningStatus, "project_provisioning_status"),
        nullable=False,
        default=ProjectProvisioningStatus.PENDING,
    )
    configuration_revision: Mapped[str | None] = mapped_column(String(64))
    last_error_category: Mapped[str | None] = mapped_column(String(100))


class ProjectEnvironmentRevision(IdentityMixin, Base):
    """Immutable declared environment accepted or detected for one project."""

    __tablename__ = "project_environment_revisions"
    __table_args__ = (
        UniqueConstraint(
            "project_id", "revision_number", name="uq_project_environment_revision_number"
        ),
        UniqueConstraint(
            "source_plan_revision_id", name="uq_project_environment_source_plan_revision"
        ),
        CheckConstraint("revision_number >= 1", name="project_environment_revision_positive"),
        CheckConstraint(
            "content_hash ~ '^[0-9a-f]{64}$'", name="project_environment_content_hash_lower_hex"
        ),
        CheckConstraint(
            "source IN ('detected', 'plan_approval', 'manual')",
            name="project_environment_source_known",
        ),
        CheckConstraint(
            "jsonb_typeof(contract) = 'object'", name="project_environment_contract_object"
        ),
    )

    project_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    revision_number: Mapped[int] = mapped_column(Integer, nullable=False)
    parent_revision_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("project_environment_revisions.id", ondelete="RESTRICT")
    )
    source: Mapped[str] = mapped_column(String(30), nullable=False)
    source_plan_revision_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("plan_revisions.id", ondelete="RESTRICT", use_alter=True)
    )
    contract: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    approved_by_user_id: Mapped[int | None] = mapped_column(BigInteger)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class ProjectNamingRequest(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "project_naming_requests"

    task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), nullable=False, unique=True
    )
    requested_by_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False)
    options: Mapped[list[dict[str, str]]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=JSON_ARRAY
    )
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    status: Mapped[ProjectNamingStatus] = mapped_column(
        enum_type(ProjectNamingStatus, "project_naming_status"),
        nullable=False,
        default=ProjectNamingStatus.PENDING,
    )
    selected_option_index: Mapped[int | None] = mapped_column(Integer)
    selected_project_id: Mapped[str | None] = mapped_column(String(100))
    selected_display_name: Mapped[str | None] = mapped_column(String(100))
    last_error_category: Mapped[str | None] = mapped_column(String(100))


class ProjectExecutorPreference(TimestampMixin, Base):
    """Per-project durable executor selection (auto routing or pinned worker)."""

    __tablename__ = "project_executor_preferences"
    __table_args__ = (
        CheckConstraint("mode IN ('auto', 'pin')", name="project_executor_preference_mode"),
        CheckConstraint(
            "(mode = 'auto' AND worker_key IS NULL AND reasoning_effort IS NULL) OR "
            "(mode = 'pin' AND worker_key IS NOT NULL)",
            name="project_executor_preference_shape",
        ),
        CheckConstraint(
            "worker_key IS NULL OR worker_key IN ('sol', 'terra', 'luna', 'grok', 'kimi')",
            name="project_executor_preference_worker",
        ),
        CheckConstraint(
            "reasoning_effort IS NULL OR reasoning_effort IN "
            "('low', 'medium', 'high', 'xhigh', 'max', 'ultra')",
            name="project_executor_preference_effort",
        ),
        CheckConstraint("revision >= 1", name="project_executor_preference_revision"),
    )

    project_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    mode: Mapped[str] = mapped_column(String(20), nullable=False, default="auto")
    worker_key: Mapped[str | None] = mapped_column(String(40))
    profile_id: Mapped[str | None] = mapped_column(String(100))
    reasoning_effort: Mapped[str | None] = mapped_column(String(20))
    model_assignments: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    updated_by_user_id: Mapped[int | None] = mapped_column(BigInteger)


class ProjectTaskQueueItem(IdentityMixin, Base):
    """A separate owner task waiting for the project's current goal to end."""

    __tablename__ = "project_task_queue"
    __table_args__ = (
        Index("ix_project_task_queue_waiting", "project_id", "state", "created_at"),
        # One owner message is queued at most once, however often the lead says so.
        UniqueConstraint("source_event_id", name="uq_project_task_queue_source"),
    )

    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    owner_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    discussion_session_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    # The owner's message as the lead got it (text, scope, origin, attachments, preapproval).
    source_event_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    body: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    summary: Mapped[str] = mapped_column(String(200), nullable=False)
    # queued | started | dropped
    state: Mapped[str] = mapped_column(String(10), nullable=False, default="queued")
    queued_by_goal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    started_goal_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class ServerOpRequest(IdentityMixin, Base):
    """An allowlisted server operation the system project's lead asked the owner to run."""

    __tablename__ = "server_op_requests"
    __table_args__ = (
        CheckConstraint(
            "state IN ('proposed', 'approved', 'running', 'succeeded', 'failed', 'cancelled')",
            name="server_op_request_state",
        ),
        Index("ix_server_op_requests_recent", "project_id", "created_at"),
    )

    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    goal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    owner_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    op_id: Mapped[str] = mapped_column(String(50), nullable=False)
    params: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    # The host runner alone sets running, succeeded and failed (vuzol-ops-runner.sh).
    state: Mapped[str] = mapped_column(String(10), nullable=False, default="proposed")
    card_message_id: Mapped[int | None] = mapped_column(BigInteger)
    decided_by_user_id: Mapped[int | None] = mapped_column(BigInteger)
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    output: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class GoalDocument(IdentityMixin, Base):
    """A large document the owner attached to a goal: the lead sees an excerpt, workers all."""

    __tablename__ = "goal_documents"
    __table_args__ = (UniqueConstraint("goal_id", "sha256", name="uq_goal_document"),)

    goal_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("managed_goals.id", ondelete="CASCADE"), nullable=False, index=True
    )
    filename: Mapped[str] = mapped_column(String(255), nullable=False)
    media_type: Mapped[str] = mapped_column(String(200), nullable=False)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    body: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
