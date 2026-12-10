"""Runs, steps, artifacts, effects, capabilities, workers, and attempts."""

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
    ArtifactStorageState,
    IdempotencyClass,
    ProcessOutcome,
    ProcessStatus,
    QueueClass,
    RetryClass,
    RunStatus,
    StepStatus,
    TerminationStage,
    WorktreeDeliveryState,
    enum_type,
)


class Run(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "runs"

    task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    source_interpretation_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("interpretations.id", ondelete="RESTRICT"), unique=True
    )
    workflow_type: Mapped[str] = mapped_column(String(100), nullable=False)
    workflow_version: Mapped[str] = mapped_column(String(100), nullable=False)
    status: Mapped[RunStatus] = mapped_column(
        enum_type(RunStatus, "run_status", length=20), nullable=False, default=RunStatus.CREATED
    )
    selected_route: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    budget_mode: Mapped[str] = mapped_column(String(30), nullable=False)
    configuration_revision: Mapped[str] = mapped_column(String(64), nullable=False)
    policy_revision: Mapped[str] = mapped_column(String(64), nullable=False)
    prompt_revision: Mapped[str | None] = mapped_column(String(64))
    repository_revision: Mapped[str | None] = mapped_column(String(64))
    # D0 pinned contract (nullable/additive): admission pins the executable
    # contract at materialization; active runs read their pinned value.
    # NULL = pre-D0 row, read through legacy behaviour.
    execution_contract_version: Mapped[str | None] = mapped_column(String(64))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    failure_category: Mapped[str | None] = mapped_column(String(100))
    failure_summary: Mapped[str | None] = mapped_column(Text)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)


class Step(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "steps"
    __table_args__ = (
        UniqueConstraint("run_id", "ordinal", name="uq_steps_run_ordinal"),
        Index(
            "ix_steps_queue",
            "queue_class",
            "priority",
            "available_at",
            "created_at",
            postgresql_where=text("status = 'queued'"),
        ),
        Index(
            "ix_steps_lease_expiry",
            "lease_expires_at",
            postgresql_where=text("status IN ('leased', 'running')"),
        ),
    )

    run_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("runs.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    ordinal: Mapped[int] = mapped_column(Integer, nullable=False)
    dependency_metadata: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    step_type: Mapped[str] = mapped_column(String(100), nullable=False)
    queue_class: Mapped[QueueClass] = mapped_column(
        enum_type(QueueClass, "queue_class", length=20),
        nullable=False,
        default=QueueClass.LIGHT,
    )
    status: Mapped[StepStatus] = mapped_column(
        enum_type(StepStatus, "step_status"), nullable=False, default=StepStatus.PENDING
    )
    executor_profile_id: Mapped[str | None] = mapped_column(String(100), index=True)
    required_capabilities: Mapped[list[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=JSON_ARRAY
    )
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    result: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    retry_class: Mapped[RetryClass] = mapped_column(
        enum_type(RetryClass, "retry_class"), nullable=False, default=RetryClass.NEVER
    )
    idempotency_class: Mapped[IdempotencyClass] = mapped_column(
        enum_type(IdempotencyClass, "idempotency_class"), nullable=False
    )
    external_idempotency_key: Mapped[str | None] = mapped_column(String(255))
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=100)
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    timeout_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    lease_owner: Mapped[str | None] = mapped_column(String(200))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_generation: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failure_category: Mapped[str | None] = mapped_column(String(100))
    failure_summary: Mapped[str | None] = mapped_column(Text)
    unknown_effects: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)


class Artifact(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "artifacts"

    task_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("tasks.id", ondelete="RESTRICT"))
    run_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("runs.id", ondelete="RESTRICT"))
    step_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("steps.id", ondelete="RESTRICT"))
    artifact_type: Mapped[str] = mapped_column(String(100), nullable=False)
    content_uri: Mapped[str] = mapped_column(String(1000), nullable=False)
    size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    media_type: Mapped[str] = mapped_column(String(200), nullable=False)
    sensitivity: Mapped[str] = mapped_column(String(50), nullable=False)
    visibility: Mapped[str] = mapped_column(String(50), nullable=False)
    retention_until: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, index=True
    )
    metadata_json: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    storage_state: Mapped[ArtifactStorageState] = mapped_column(
        enum_type(ArtifactStorageState, "artifact_storage_state"),
        nullable=False,
        default=ArtifactStorageState.AVAILABLE,
    )
    storage_key: Mapped[str | None] = mapped_column(String(500), unique=True)
    producer_process_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey(
            "supervised_processes.id",
            ondelete="RESTRICT",
            use_alter=True,
            name="fk_artifacts_producer_process_id",
        ),
    )
    redaction_revision: Mapped[str | None] = mapped_column(String(64))
    verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class InputBinding(IdentityMixin, Base):
    """One explicit, hash-pinned predecessor output for a consumer step (WP02).

    Created by the producer after its result is persisted and resolved by the
    consumer before its provider request is built. Required bindings fail closed
    on missing/unresolved/wrong-hash/foreign-scope/expired content.
    """

    __tablename__ = "input_bindings"
    __table_args__ = (
        UniqueConstraint("consumer_step_id", "slot", name="uq_input_binding_consumer_slot"),
    )

    consumer_step_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("steps.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    producer_step_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("steps.id", ondelete="RESTRICT"), index=True
    )
    artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("artifacts.id", ondelete="RESTRICT")
    )
    slot: Mapped[str] = mapped_column(
        String(100),
        nullable=False,
        default="predecessor_result",
        server_default="predecessor_result",
    )
    schema_name: Mapped[str] = mapped_column(String(100), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(100), nullable=False)
    content_hash: Mapped[str | None] = mapped_column(String(64))
    scope_project_id: Mapped[str | None] = mapped_column(String(100))
    access_scope: Mapped[str] = mapped_column(
        String(100), nullable=False, default="private", server_default="private"
    )
    required: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=text("true")
    )
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="pending", server_default="pending"
    )
    freshness_max_age_seconds: Mapped[int | None] = mapped_column(Integer)
    # D3 freshness anchor (lead Q7): source retrieval time carried on the
    # binding. The resolver anchors on the oldest credible timestamp, so a
    # repack without a propagated anchor falls back to artifact creation.
    source_retrieved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Effect(IdentityMixin, TimestampMixin, Base):
    """Durable intent/receipt for one mutating operation (WP05, effect.v1).

    Owner = applier. The stable ``operation_key`` is written before launch and
    reused on retry. ``context`` carries adapter-specific, non-secret observation
    data (for the Git adapter: repository path, target branch, expected head and
    result commit).
    """

    __tablename__ = "effects"

    schema_version: Mapped[str] = mapped_column(
        String(50), nullable=False, default="effect.v1", server_default="effect.v1"
    )
    operation_key: Mapped[str] = mapped_column(String(255), nullable=False, unique=True)
    step_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("steps.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    task_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("tasks.id", ondelete="RESTRICT"))
    run_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("runs.id", ondelete="RESTRICT"))
    horizon_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    attempt_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    effect_class: Mapped[str] = mapped_column(String(30), nullable=False)
    target_kind: Mapped[str] = mapped_column(String(30), nullable=False)
    target_reference: Mapped[str] = mapped_column(String(500), nullable=False)
    idempotency: Mapped[str] = mapped_column(String(30), nullable=False)
    permission_envelope_hash: Mapped[str | None] = mapped_column(String(64))
    approval_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("approvals.id", ondelete="RESTRICT")
    )
    approval_envelope_hash: Mapped[str | None] = mapped_column(String(64))
    payload_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    lease_generation: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default="intent_recorded",
        server_default="intent_recorded",
        index=True,
    )
    launch_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    launch_dispatch_token: Mapped[str | None] = mapped_column(String(255))
    launch_generation: Mapped[int | None] = mapped_column(Integer)
    receipt_status: Mapped[str | None] = mapped_column(String(20))
    receipt_observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    receipt_external_ref: Mapped[str | None] = mapped_column(String(500))
    receipt_output_hash: Mapped[str | None] = mapped_column(String(64))
    reconcile_status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="not_started", server_default="not_started"
    )
    reconcile_reconciled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    reconcile_method: Mapped[str | None] = mapped_column(String(100))
    context: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )


class CapabilityInstallation(IdentityMixin, TimestampMixin, Base):
    """Verified installation state for one capability on one node (WP03).

    Descriptor != installation != permission grant. This record carries the
    receipt hash, the environment hash it was verified against, the last probe
    result and a health TTL. A stale/failed probe excludes the capability.
    """

    __tablename__ = "capability_installations"
    __table_args__ = (
        UniqueConstraint("capability_key", "node_id", name="uq_capability_installation_node"),
    )

    capability_key: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    version: Mapped[str] = mapped_column(String(100), nullable=False)
    status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="unknown", server_default="unknown", index=True
    )
    receipt_hash: Mapped[str | None] = mapped_column(String(64))
    environment_hash: Mapped[str | None] = mapped_column(String(64))
    installation_root: Mapped[str] = mapped_column(String(1000), nullable=False)
    node_id: Mapped[str] = mapped_column(
        String(100), nullable=False, default="local", server_default="local"
    )
    probe_status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="unknown", server_default="unknown"
    )
    probed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    health_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    detail: Mapped[str | None] = mapped_column(String(500))


class CapabilityRunPin(IdentityMixin, TimestampMixin, Base):
    """Pins the verified toolchain version a run resolved, so later installs or
    downgrades cannot silently change an in-flight run (WP03)."""

    __tablename__ = "capability_run_pins"
    __table_args__ = (UniqueConstraint("run_id", "capability_key", name="uq_capability_run_pin"),)

    run_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("runs.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    capability_key: Mapped[str] = mapped_column(String(64), nullable=False)
    version: Mapped[str] = mapped_column(String(100), nullable=False)
    receipt_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    pinned_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class Node(IdentityMixin, TimestampMixin, Base):
    """Second-node registry row: one control plane, local + one remote (WP12).

    Onboarding inserts a row; revocation flips status (never deletes, so the
    audit trail survives). ``credential_ref`` is an alias for operator-staged
    credentials — never a value.
    """

    __tablename__ = "nodes"
    __table_args__ = (UniqueConstraint("node_id", name="uq_node_node_id"),)

    node_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    trust_class: Mapped[str] = mapped_column(String(20), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="offline")
    protocol_version: Mapped[str] = mapped_column(String(50), nullable=False)
    credential_ref: Mapped[str | None] = mapped_column(String(100))
    last_heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    detail: Mapped[str | None] = mapped_column(String(500))


class Worktree(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "worktrees"
    __table_args__ = (
        UniqueConstraint("run_id", name="uq_worktrees_run_id"),
        UniqueConstraint(
            "project_id", "repository_identity_hash", "branch", name="uq_worktree_project_branch"
        ),
    )

    task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    run_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("runs.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    source_remote: Mapped[str | None] = mapped_column(String(1000))
    source_remote_hash: Mapped[str | None] = mapped_column(String(64))
    repository_identity_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    base_commit: Mapped[str] = mapped_column(String(64), nullable=False)
    default_branch: Mapped[str] = mapped_column(String(255), nullable=False)
    expected_target_head: Mapped[str] = mapped_column(String(64), nullable=False)
    branch: Mapped[str] = mapped_column(String(255), nullable=False)
    path: Mapped[str] = mapped_column(String(1000), nullable=False, unique=True)
    owner: Mapped[str] = mapped_column(String(200), nullable=False)
    delivery_state: Mapped[WorktreeDeliveryState] = mapped_column(
        enum_type(WorktreeDeliveryState, "worktree_delivery_state"),
        nullable=False,
        default=WorktreeDeliveryState.ACTIVE,
    )
    result_commit: Mapped[str | None] = mapped_column(String(64))
    lifecycle_generation: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    diff_hash: Mapped[str | None] = mapped_column(String(64))
    changed_files_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("artifacts.id", ondelete="RESTRICT")
    )
    patch_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("artifacts.id", ondelete="RESTRICT")
    )
    retention_until: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_inspected_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    cleanup_reason: Mapped[str | None] = mapped_column(String(100))
    delivery_operation_hash: Mapped[str | None] = mapped_column(String(64))
    delivered_remote: Mapped[str | None] = mapped_column(String(1000))
    delivered_ref: Mapped[str | None] = mapped_column(String(500))
    cleaned_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class SupervisedProcess(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "supervised_processes"
    __table_args__ = (
        CheckConstraint(
            "(leadership_turn_id IS NULL AND invocation_id IS NULL "
            "AND task_id IS NOT NULL AND run_id IS NOT NULL "
            "AND step_id IS NOT NULL AND worktree_id IS NOT NULL AND model_call_id IS NULL) OR "
            "(leadership_turn_id IS NOT NULL AND invocation_id IS NOT NULL "
            "AND task_id IS NULL AND run_id IS NULL AND step_id IS NULL AND worktree_id IS NULL "
            "AND model_call_id IS NULL) OR "
            "(model_call_id IS NOT NULL AND invocation_id IS NOT NULL "
            "AND leadership_turn_id IS NULL AND task_id IS NULL AND run_id IS NULL "
            "AND step_id IS NULL AND worktree_id IS NULL)",
            name="supervised_process_binding_xor",
        ),
        Index(
            "uq_supervised_process_invocation",
            "invocation_id",
            unique=True,
            postgresql_where=text("invocation_id IS NOT NULL"),
        ),
    )

    step_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("steps.id", ondelete="RESTRICT"), index=True
    )
    task_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), index=True
    )
    run_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("runs.id", ondelete="RESTRICT"), index=True
    )
    worktree_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("worktrees.id", ondelete="RESTRICT"), index=True
    )
    leadership_turn_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("leadership_turns.id", ondelete="RESTRICT"), index=True
    )
    model_call_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("model_calls.id", ondelete="RESTRICT"), index=True
    )
    invocation_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    profile_id: Mapped[str] = mapped_column(String(100), nullable=False)
    lease_generation: Mapped[int] = mapped_column(Integer, nullable=False)
    provider_attempt: Mapped[int] = mapped_column(Integer, nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(64), nullable=False, unique=True)
    command_envelope_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    command_envelope: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    sandbox_spec_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    container_runtime: Mapped[str] = mapped_column(String(50), nullable=False)
    image_digest: Mapped[str] = mapped_column(String(255), nullable=False)
    working_directory: Mapped[str] = mapped_column(String(1000), nullable=False)
    host_pid: Mapped[int | None] = mapped_column(BigInteger)
    container_id: Mapped[str | None] = mapped_column(String(200))
    status: Mapped[ProcessStatus] = mapped_column(
        enum_type(ProcessStatus, "process_status"),
        nullable=False,
        default=ProcessStatus.STARTING,
    )
    outcome: Mapped[ProcessOutcome | None] = mapped_column(
        enum_type(ProcessOutcome, "process_outcome")
    )
    termination_stage: Mapped[TerminationStage] = mapped_column(
        enum_type(TerminationStage, "termination_stage"),
        nullable=False,
        default=TerminationStage.NONE,
    )
    timed_out: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    resource_limited: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    exit_code: Mapped[int | None] = mapped_column(Integer)
    signal_number: Mapped[int | None] = mapped_column(Integer)
    stdout_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("artifacts.id", ondelete="RESTRICT")
    )
    stderr_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("artifacts.id", ondelete="RESTRICT")
    )
    provider_events_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("artifacts.id", ondelete="RESTRICT")
    )
    provider_result_artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("artifacts.id", ondelete="RESTRICT")
    )
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    heartbeat_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    cancellation_requested_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    termination_started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    reaped_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    runtime_metadata: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )


class WorkAttempt(IdentityMixin, Base):
    """Append-only work lineage row (D1, ADR-A01.3 attempt.v1).

    Wraps Task/Run/Step without replacing them: ``attempt_no`` is work
    lineage monotonic within ``step_id`` (never conflated with
    ``lease_generation`` or ``provider_attempt``). A closed attempt
    (``closed_at`` set) is never mutated — repair/retry/takeover creates a
    NEW row with ``parent_attempt_id``. No backfill: legacy executions simply
    have no rows (NULL/unknown, never fabricated).
    """

    __tablename__ = "work_attempts"
    __table_args__ = (
        UniqueConstraint("step_id", "attempt_no", name="uq_work_attempt_step_number"),
        CheckConstraint("attempt_no >= 1", name="work_attempt_number_positive"),
    )

    task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    run_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("runs.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    step_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("steps.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    plan_revision_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("plan_revisions.id", ondelete="RESTRICT")
    )
    item_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    # Logical item identity across retries: WorkItemDraft.id for materialized
    # package items, else the task's own id. tasks.id / MaterializationLink
    # SQL links are never rewritten by this table.
    stable_item_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)
    horizon_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    attempt_no: Mapped[int] = mapped_column(Integer, nullable=False)
    parent_attempt_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("work_attempts.id", ondelete="RESTRICT")
    )
    attempt_kind: Mapped[str] = mapped_column(String(20), nullable=False)
    purpose: Mapped[str] = mapped_column(String(30), nullable=False)
    executor_profile_id: Mapped[str | None] = mapped_column(String(100))
    executor_model: Mapped[str | None] = mapped_column(String(200))
    node_id: Mapped[str | None] = mapped_column(String(100))
    lease_owner: Mapped[str | None] = mapped_column(String(200))
    lease_generation: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    input_bindings: Mapped[list[Any]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=JSON_ARRAY
    )
    input_hash: Mapped[str | None] = mapped_column(String(64))
    output_hash: Mapped[str | None] = mapped_column(String(64))
    usage_ref: Mapped[str | None] = mapped_column(String(100))
    cost_known: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    outcome: Mapped[str] = mapped_column(String(20), nullable=False, default="running")
    failure_category: Mapped[str | None] = mapped_column(String(100))
    failure_fingerprint: Mapped[str | None] = mapped_column(String(64))
    # REDO lineage: hash of the superseded candidate + review summary ref.
    prior_candidate_hash: Mapped[str | None] = mapped_column(String(64))
    prior_review_summary: Mapped[str | None] = mapped_column(Text)
    intent_revision: Mapped[str | None] = mapped_column(String(64))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class TaskSpecRevision(IdentityMixin, Base):
    """Versioned TaskSpec snapshots (D1 L2).

    The spec lives separately from the mutating ``task_draft``: every
    mutation point snapshots the new draft here first; ``Task.spec_revision``
    points at the current row. Append-only, never backfilled.
    """

    __tablename__ = "task_spec_revisions"
    __table_args__ = (
        UniqueConstraint("task_id", "spec_revision", name="uq_task_spec_task_revision"),
    )

    task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    spec_revision: Mapped[str] = mapped_column(String(64), nullable=False)
    spec: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    source_turn_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("conversation_turns.id", ondelete="RESTRICT")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class ReviewOutcomeHistory(IdentityMixin, Base):
    """Review/outcome history separate from the mutable ``Step.result`` (D1 L3).

    Acceptance key (lead consent on T048 REDO, dossier L3 candidate): the
    verdict content hash, unique within ``(run_id, step_id)`` — never a
    global unique, so a second BLOCKED verdict with different content is
    always recorded and never swallowed. Q11-as-decided
    (``Approval.action_envelope_hash``) is NOT implemented: a BLOCKED review
    precedes approval creation in the workflow
    (``definitions.py:93-127``), so no approval exists for the verdict's
    step at record time — the branch would be unreachable in production.
    History is evidence retention only: it is never read as proof of a past
    review (a changed hash still requires a fresh review).
    """

    __tablename__ = "review_outcome_history"
    __table_args__ = (
        UniqueConstraint(
            "run_id",
            "step_id",
            "acceptance_key",
            name="uq_review_outcome_run_step_key",
        ),
    )

    task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    run_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("runs.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    step_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("steps.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    acceptance_key: Mapped[str] = mapped_column(String(64), nullable=False)
    verdict: Mapped[str] = mapped_column(String(30), nullable=False)
    review_kind: Mapped[str | None] = mapped_column(String(30))
    risk: Mapped[str | None] = mapped_column(String(20))
    base_commit: Mapped[str | None] = mapped_column(String(64))
    result_commit: Mapped[str | None] = mapped_column(String(64))
    diff_hash: Mapped[str | None] = mapped_column(String(64))
    findings: Mapped[list[Any]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=JSON_ARRAY
    )
    summary: Mapped[str | None] = mapped_column(Text)
    policy_revision: Mapped[str | None] = mapped_column(String(64))
    partition_count: Mapped[int | None] = mapped_column(Integer)
    unknown_usage: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
