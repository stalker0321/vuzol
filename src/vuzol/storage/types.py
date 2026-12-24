"""Stable database vocabularies shared by mappings and repositories."""

from enum import StrEnum

from sqlalchemy import Enum as SqlEnum


class TaskStatus(StrEnum):
    RECEIVED = "received"
    INTERPRETED = "interpreted"
    CONTEXT_PREPARED = "context_prepared"
    PLANNED = "planned"
    WAITING_APPROVAL = "waiting_approval"
    EXECUTING = "executing"
    VALIDATING = "validating"
    REVIEWING = "reviewing"
    AWAITING_USER = "awaiting_user"
    PAUSED = "paused"
    RETRYING = "retrying"
    QUOTA_EXHAUSTED = "quota_exhausted"
    BLOCKED = "blocked"
    FAILED = "failed"
    CANCELLED = "cancelled"
    ROLLED_BACK = "rolled_back"
    COMPLETED = "completed"


# BLOCKED keeps its distinct canonical meaning (notably for unknown external
# effects), while being a terminal unsuccessful outcome in user projections.
USER_TERMINAL_TASK_STATUSES = frozenset(
    {
        TaskStatus.BLOCKED,
        TaskStatus.FAILED,
        TaskStatus.CANCELLED,
        TaskStatus.ROLLED_BACK,
        TaskStatus.COMPLETED,
    }
)
USER_REPORTABLE_TASK_STATUSES = frozenset(
    {TaskStatus.BLOCKED, TaskStatus.FAILED, TaskStatus.COMPLETED}
)


class RunStatus(StrEnum):
    CREATED = "created"
    RUNNING = "running"
    AWAITING_USER = "awaiting_user"
    PAUSED = "paused"
    BLOCKED = "blocked"
    FAILED = "failed"
    CANCELLED = "cancelled"
    COMPLETED = "completed"


class StepStatus(StrEnum):
    PENDING = "pending"
    QUEUED = "queued"
    LEASED = "leased"
    RUNNING = "running"
    WAITING_APPROVAL = "waiting_approval"
    AWAITING_USER = "awaiting_user"
    BLOCKED = "blocked"
    FAILED = "failed"
    CANCELLED = "cancelled"
    COMPLETED = "completed"


class RiskLevel(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    PRIVILEGED = "privileged"


class RetryClass(StrEnum):
    NEVER = "never"
    TRANSIENT = "transient"
    POLICY = "policy"


class IdempotencyClass(StrEnum):
    READ_ONLY = "read_only"
    IDEMPOTENT = "idempotent"
    ISOLATED_RETRYABLE = "isolated_retryable"
    NON_IDEMPOTENT = "non_idempotent"
    UNKNOWN_EFFECTS_POSSIBLE = "unknown_effects_possible"


class QueueClass(StrEnum):
    CONTROL = "control"
    LIGHT = "light"
    HEAVY = "heavy"
    PRIVILEGED = "privileged"


class BudgetReservationStatus(StrEnum):
    RESERVED = "reserved"
    RECONCILED = "reconciled"
    CONSERVATIVE = "conservative"
    RELEASED = "released"


class AccountingPurpose(StrEnum):
    """Why a provider invocation happened. Orthogonal to AttemptKind."""

    INTAKE = "intake"
    PLANNING = "planning"
    CODING = "coding"
    REVIEW = "review"
    RESEARCH = "research"
    SETUP = "setup"


class AttemptKind(StrEnum):
    """Lineage of an invocation. Orthogonal to AccountingPurpose."""

    INITIAL = "initial"
    REPAIR = "repair"
    RETRY = "retry"
    TAKEOVER = "takeover"


class ApprovalStatus(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    EXPIRED = "expired"
    CONSUMED = "consumed"


class DeliveryStatus(StrEnum):
    PENDING = "pending"
    LEASED = "leased"
    DELIVERED = "delivered"
    AMBIGUOUS = "ambiguous"
    DEAD_LETTER = "dead_letter"


class InboxStatus(StrEnum):
    RECEIVED = "received"
    PROCESSED = "processed"
    REJECTED = "rejected"
    FAILED = "failed"


class WorktreeDeliveryState(StrEnum):
    ACTIVE = "active"
    WORKTREE_RETAINED = "worktree_retained"
    PATCH_DELIVERED = "patch_delivered"
    APPLIED = "applied"
    MERGED = "merged"
    PUSHED = "pushed"
    CLEANED = "cleaned"


class ProcessStatus(StrEnum):
    STARTING = "starting"
    RUNNING = "running"
    TERMINATING = "terminating"
    EXITED = "exited"
    UNKNOWN = "unknown"


class ProcessOutcome(StrEnum):
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"
    RESOURCE_EXHAUSTED = "resource_exhausted"
    UNKNOWN = "unknown"


class TerminationStage(StrEnum):
    NONE = "none"
    INTERRUPT = "interrupt"
    TERMINATE = "terminate"
    KILL = "kill"


class ArtifactStorageState(StrEnum):
    STAGING = "staging"
    AVAILABLE = "available"
    QUARANTINED = "quarantined"
    MISSING = "missing"
    DELETED = "deleted"


class IntakeStatus(StrEnum):
    RECEIVED = "received"
    AWAITING_INTERPRETATION = "awaiting_interpretation"
    NEEDS_CLARIFICATION = "needs_clarification"
    COMPLETED = "completed"
    REJECTED = "rejected"


class ControlActionStatus(StrEnum):
    QUEUED = "queued"
    PROCESSED = "processed"
    REJECTED = "rejected"


class ProjectProvisioningStatus(StrEnum):
    PENDING = "pending"
    REPOSITORY_CREATED = "repository_created"
    TOPIC_CREATING = "topic_creating"
    TOPIC_CREATED = "topic_created"
    CONFIGURED = "configured"
    COMPLETED = "completed"
    BLOCKED = "blocked"
    FAILED = "failed"


class ProjectNamingStatus(StrEnum):
    PENDING = "pending"
    GENERATING = "generating"
    SELECTED = "selected"
    FAILED = "failed"


class DiscussionSessionStatus(StrEnum):
    ACTIVE = "active"
    ARCHIVED = "archived"
    SUPERSEDED = "superseded"


class ConversationTurnRole(StrEnum):
    USER = "user"
    ASSISTANT = "assistant"
    SYSTEM = "system"


class ConversationTurnSource(StrEnum):
    TELEGRAM_USER = "telegram_user"
    MODEL = "model"
    CONTROL = "control"


class InteractionMode(StrEnum):
    DISCUSSION = "discussion"
    PLAN_REQUEST = "plan_request"
    TASK_REQUEST = "task_request"
    PLAN_CONTROL = "plan_control"
    ITEM_EDIT = "item_edit"
    QUERY_ONLY = "query_only"
    QUERY_REFUSE = "query_refuse"


class ConversationSummaryGenerator(StrEnum):
    MODEL = "model"
    HEURISTIC = "heuristic"
    USER_EDIT = "user_edit"


class AcceptedDecisionStatus(StrEnum):
    ACTIVE = "active"
    SUPERSEDED = "superseded"
    RETRACTED = "retracted"


class MemoryScope(StrEnum):
    SESSION = "session"
    PROJECT = "project"
    GLOBAL = "global"


class MemoryUnitStatus(StrEnum):
    """Derived-memory lifecycle (D5). Only observation/verified are recalled."""

    HYPOTHESIS = "hypothesis"
    OBSERVATION = "observation"
    VERIFIED = "verified"
    SUPERSEDED = "superseded"
    RETRACTED = "retracted"
    TOMBSTONED = "tombstoned"


class WorkPackageStatus(StrEnum):
    DRAFT = "draft"
    APPROVED = "approved"
    RUNNING = "running"
    PAUSED = "paused"
    COMPLETED = "completed"
    STOPPED = "stopped"
    DISCARDED = "discarded"


class PlanRevisionState(StrEnum):
    DRAFT = "draft"
    APPROVED = "approved"
    SUPERSEDED = "superseded"
    DISCARDED = "discarded"


class PlanRevisionCreatedBy(StrEnum):
    USER = "user"
    PLANNER_MODEL = "planner_model"
    SYSTEM = "system"


class WorkPackagePauseReason(StrEnum):
    USER = "user"
    ITEM_FAILED = "item_failed"
    ITEM_BLOCKED = "item_blocked"
    REPLAN_REQUIRED = "replan_required"
    POLICY = "policy"


class WorkPackageQueueMode(StrEnum):
    SEQUENTIAL = "sequential"


class WorkKind(StrEnum):
    """What a plan item delivers, and so what proves it (``leadership.work_kind``)."""

    CODE = "code"
    DATA = "data"
    EXPERIMENT = "experiment"
    OPS = "ops"


class EstimatedComplexity(StrEnum):
    SMALL = "small"
    MEDIUM = "medium"
    LARGE = "large"


class EditSessionStatus(StrEnum):
    OPEN = "open"
    ACCEPTED = "accepted"
    CLOSED = "closed"
    EXPIRED = "expired"


def enum_type(enum: type[StrEnum], name: str, *, length: int | None = None) -> SqlEnum:
    if length is not None:
        return SqlEnum(
            enum,
            name=name,
            native_enum=False,
            create_constraint=True,
            length=length,
            values_callable=lambda members: [member.value for member in members],
            validate_strings=True,
        )
    return SqlEnum(
        enum,
        name=name,
        native_enum=False,
        create_constraint=True,
        values_callable=lambda members: [member.value for member in members],
        validate_strings=True,
    )
