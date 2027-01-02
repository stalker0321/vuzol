"""Project registry, provisioning, environments, and task queue tables."""

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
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


class SystemRoleModelOverride(Base):
    """The owner's model for an installation-wide role; no row means the configured default."""

    __tablename__ = "system_role_model_overrides"

    role_key: Mapped[str] = mapped_column(String(40), primary_key=True)
    profile_id: Mapped[str] = mapped_column(String(100), nullable=False)
    model: Mapped[str] = mapped_column(String(200), nullable=False)
    content_revision: Mapped[str] = mapped_column(String(64), nullable=False)
    updated_by: Mapped[int | None] = mapped_column(BigInteger)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()"), onupdate=func.now()
    )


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
    """An allowlisted server operation a project lead asked the owner to run."""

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


class DeployRequestRow(IdentityMixin, Base):
    """A production deploy the owner approved in Telegram.

    The host runner deploys a queued commit only after it has claimed the matching row.
    """

    __tablename__ = "deploy_requests"
    __table_args__ = (
        CheckConstraint(
            "state IN ('approved', 'running', 'succeeded', 'failed', 'cancelled')",
            name="deploy_request_state",
        ),
        CheckConstraint("commit_sha ~ '^[0-9a-f]{40}$'", name="deploy_request_commit_sha"),
    )

    commit_sha: Mapped[str] = mapped_column(String(40), nullable=False)
    requested_by_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    # The host runner alone sets running, succeeded and failed (vuzol-deploy-runner.sh).
    state: Mapped[str] = mapped_column(String(10), nullable=False, default="approved")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DetachedRun(IdentityMixin, TimestampMixin, Base):
    """A long job in its own container that no agent waits for.

    ``state`` is what the owner and the lead see. ``outcome`` is the decided end of a run that
    still has to be stopped, its data collected and its container removed, so that a restart
    in between repeats only that.
    """

    __tablename__ = "detached_runs"
    __table_args__ = (
        CheckConstraint(
            "state IN ('proposed', 'queued', 'running', 'completed', 'stalled', 'failed', "
            "'cancelled')",
            name="detached_run_state",
        ),
        CheckConstraint(
            "outcome IS NULL OR outcome IN ('completed', 'stalled', 'failed', 'cancelled')",
            name="detached_run_outcome",
        ),
        CheckConstraint(
            "stall_timeout_seconds > 0 AND max_duration_seconds > 0", name="detached_run_limits"
        ),
        CheckConstraint(
            "CASE WHEN compute_target IS NULL "
            "THEN compute_spec IS NULL AND code_commit IS NOT NULL AND state <> 'proposed' "
            "ELSE compute_spec IS NOT NULL AND compute_rate_micro_usd > 0 "
            "AND compute_rate_micro_usd IS NOT NULL "
            "AND max_spend_usd > 0 AND max_spend_usd IS NOT NULL END",
            name="detached_run_compute",
        ),
        # Money is spent only on the owner's word, whatever the code above this table does.
        CheckConstraint(
            "compute_target IS NULL OR state IN ('proposed', 'cancelled') "
            "OR (approved_at IS NOT NULL "
            "AND approved_by_user_id IS NOT DISTINCT FROM owner_user_id)",
            name="detached_run_approval",
        ),
        CheckConstraint(
            "CASE WHEN batch_profile IS NULL THEN max_requests IS NULL "
            "ELSE compute_target IS NULL AND max_requests IS NOT NULL "
            "AND max_requests BETWEEN 1 AND 50000 END",
            name="detached_run_batch",
        ),
        Index("ix_detached_runs_recent", "project_id", "created_at"),
        # One writer of a project's /data/outputs at a time.
        Index(
            "uq_detached_runs_active_project",
            "project_id",
            unique=True,
            postgresql_where=text("state IN ('queued', 'running')"),
        ),
        Index(
            "uq_detached_runs_proposed_project",
            "project_id",
            unique=True,
            postgresql_where=text("state = 'proposed'"),
        ),
    )

    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    goal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    owner_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    command: Mapped[list[str]] = mapped_column(JSONB, nullable=False)
    node: Mapped[str] = mapped_column(String(31), nullable=False)
    container_name: Mapped[str] = mapped_column(String(100), nullable=False)
    # Empty while the launch is being prepared; the launch is repeatable until it is set.
    # For an external job this is the target's job id.
    container_id: Mapped[str | None] = mapped_column(String(64))
    # An external job gets an image and a command, never the project's code.
    code_commit: Mapped[str | None] = mapped_column(String(64))
    # External billed compute: what the owner approved. Secrets are names, never values.
    compute_target: Mapped[str | None] = mapped_column(String(31))
    compute_spec: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    compute_rate_micro_usd: Mapped[int | None] = mapped_column(Integer)
    max_spend_usd: Mapped[Decimal | None] = mapped_column(Numeric(10, 2))
    spent_usd: Mapped[Decimal | None] = mapped_column(Numeric(12, 6))
    approved_by_user_id: Mapped[int | None] = mapped_column(BigInteger)
    approved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # Files brought home, with their hashes.
    artifacts: Mapped[dict[str, Any] | None] = mapped_column(JSONB(none_as_null=True))
    resumed_from_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("detached_runs.id", ondelete="SET NULL")
    )
    # Only what the program itself declared in its progress file (or its predecessor's).
    checkpoint_path: Mapped[str | None] = mapped_column(String(500))
    progress_path: Mapped[str] = mapped_column(String(500), nullable=False)
    progress_digest: Mapped[str | None] = mapped_column(String(64))
    progress_note: Mapped[str | None] = mapped_column(String(500))
    state: Mapped[str] = mapped_column(String(10), nullable=False, default="queued")
    outcome: Mapped[str | None] = mapped_column(String(10))
    outcome_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    outputs_collected_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    stall_timeout_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    max_duration_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    done_count: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    # Where this run's own counting began: a resumed run continues from its predecessor.
    base_count: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    total_count: Mapped[int | None] = mapped_column(BigInteger)
    error_count: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    # Counters at the last milestone: an error spike is judged from here on.
    error_base_done: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    error_base_count: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    # Model calls through the run's own proxy, which counts them; unset: no model access.
    batch_profile: Mapped[str | None] = mapped_column(String(100))
    max_requests: Mapped[int | None] = mapped_column(Integer)
    batch_requests: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    batch_input_tokens: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    batch_output_tokens: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    # Answers that named no usage: the token counts miss them.
    batch_unmetered: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    last_progress_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_seen_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_milestone_percent: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    card_message_id: Mapped[int | None] = mapped_column(BigInteger)
    card_revision: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    error_summary: Mapped[str | None] = mapped_column(Text)
    result_summary: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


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


class GitHubRepoRequest(IdentityMixin, Base):
    """One owner-approved request to create a private GitHub repo and push main."""

    __tablename__ = "github_repo_requests"
    __table_args__ = (
        CheckConstraint(
            "state IN ('proposed', 'approved', 'running', 'succeeded', 'failed', "
            "'cancelled', 'unknown')",
            name="github_repo_request_state",
        ),
        Index("ix_github_repo_requests_recent", "project_id", "created_at"),
    )

    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    goal_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    owner_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chat_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    thread_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    repo_name: Mapped[str] = mapped_column(String(80), nullable=False)
    description: Mapped[str] = mapped_column(Text, nullable=False, default="", server_default="")
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    approved_commit: Mapped[str] = mapped_column(String(64), nullable=False)
    remote_id: Mapped[int | None] = mapped_column(BigInteger)
    remote_url: Mapped[str | None] = mapped_column(String(300))
    state: Mapped[str] = mapped_column(
        String(16), nullable=False, default="proposed", server_default="proposed"
    )
    card_message_id: Mapped[int | None] = mapped_column(BigInteger)
    decided_by_user_id: Mapped[int | None] = mapped_column(BigInteger)
    decided_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    output: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class ProjectRemote(IdentityMixin, Base):
    """Linked private GitHub remote for a project and its latest Actions CI status."""

    __tablename__ = "project_remotes"

    project_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    provider: Mapped[str] = mapped_column(
        String(30), nullable=False, default="github", server_default="github"
    )
    repo_owner: Mapped[str] = mapped_column(String(100), nullable=False)
    repo_name: Mapped[str] = mapped_column(String(100), nullable=False)
    remote_id: Mapped[int | None] = mapped_column(BigInteger)
    url: Mapped[str] = mapped_column(String(300), nullable=False)
    enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default="true"
    )
    last_pushed_commit: Mapped[str | None] = mapped_column(String(64))
    last_pushed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_ci_run_id: Mapped[int | None] = mapped_column(BigInteger)
    last_ci_status: Mapped[str | None] = mapped_column(String(40))
    last_ci_conclusion: Mapped[str | None] = mapped_column(String(40))
    last_ci_summary: Mapped[str | None] = mapped_column(Text)
    last_ci_artifacts: Mapped[list[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=JSON_ARRAY
    )
    last_error: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()"), onupdate=func.now()
    )
