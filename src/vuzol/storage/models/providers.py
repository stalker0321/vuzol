"""Provider profiles, usage, routing, budget, and model-call tables."""

import uuid
from datetime import datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    UniqueConstraint,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from vuzol.storage.base import Base
from vuzol.storage.models._common import JSON_OBJECT, IdentityMixin, TimestampMixin
from vuzol.storage.types import (
    BudgetReservationStatus,
    enum_type,
)


class ProviderProfile(IdentityMixin, TimestampMixin, Base):
    __tablename__ = "provider_profiles"

    stable_id: Mapped[str] = mapped_column(String(100), nullable=False, unique=True)
    configuration_revision: Mapped[str] = mapped_column(String(64), nullable=False)
    enabled: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )


class UsageRecord(IdentityMixin, Base):
    __tablename__ = "usage_records"
    provider: Mapped[str] = mapped_column(String(100), nullable=False)
    profile_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    model: Mapped[str] = mapped_column(String(200), nullable=False)
    task_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("tasks.id", ondelete="RESTRICT"))
    run_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("runs.id", ondelete="RESTRICT"))
    step_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("steps.id", ondelete="RESTRICT"))
    input_tokens: Mapped[int | None] = mapped_column(BigInteger)
    output_tokens: Mapped[int | None] = mapped_column(BigInteger)
    cached_tokens: Mapped[int | None] = mapped_column(BigInteger)
    # Prompt tokens written to the cache. NULL: the provider did not report them.
    cache_creation_input_tokens: Mapped[int | None] = mapped_column(BigInteger)
    cost_units: Mapped[Decimal | None] = mapped_column(Numeric(20, 6))
    quota_units: Mapped[Decimal | None] = mapped_column(Numeric(20, 6))
    duration_ms: Mapped[int] = mapped_column(BigInteger, nullable=False)
    provider_request_id: Mapped[str | None] = mapped_column(String(255), index=True)
    reservation_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("provider_budget_reservations.id", ondelete="RESTRICT"), unique=True
    )
    # D3 step-less invocation identity (lead Q3): links usage written without
    # a workflow reservation back to its reserve.
    invocation_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)
    outcome: Mapped[str] = mapped_column(String(100), nullable=False)
    # Additive accounting provenance (WP01). Legacy rows are backfilled with
    # pricing_revision='legacy' and cost_known=false; purpose/attempt_kind/currency
    # stay NULL rather than fabricated.
    purpose: Mapped[str | None] = mapped_column(String(30))
    attempt_kind: Mapped[str | None] = mapped_column(String(20))
    horizon_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)
    pricing_revision: Mapped[str | None] = mapped_column(String(100))
    currency: Mapped[str | None] = mapped_column(String(16))
    # cost_known=false means the recorded cost is a conservative reservation floor,
    # not measured usage. Unknown is never zero.
    cost_known: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    # True when a receipt was settled after the originating lease was lost. Such a
    # row affects money only and never changes business state.
    late_receipt: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class RoutingDecision(IdentityMixin, Base):
    __tablename__ = "routing_decisions"
    __table_args__ = (
        Index(
            "uq_routing_decisions_step_attempt",
            "step_id",
            "provider_attempt",
            unique=True,
            postgresql_where=text("step_id IS NOT NULL"),
        ),
    )

    run_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("runs.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    step_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("steps.id", ondelete="RESTRICT"), index=True
    )
    provider_attempt: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    decision_kind: Mapped[str] = mapped_column(String(30), nullable=False, default="initial")
    role: Mapped[str] = mapped_column(String(50), nullable=False)
    selected_profile_id: Mapped[str | None] = mapped_column(String(100))
    alternatives: Mapped[list[dict[str, Any]]] = mapped_column(JSONB, nullable=False)
    inputs: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    policy_revision: Mapped[str] = mapped_column(String(64), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class ProfileHealthObservation(IdentityMixin, Base):
    __tablename__ = "profile_health_observations"

    profile_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("provider_profiles.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    configuration_revision: Mapped[str] = mapped_column(String(64), nullable=False)
    healthy: Mapped[bool] = mapped_column(Boolean, nullable=False)
    category: Mapped[str | None] = mapped_column(String(100))
    detail: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    unhealthy_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    rate_limit_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    quota_state: Mapped[str] = mapped_column(String(20), nullable=False, default="unknown")
    quota_remaining: Mapped[Decimal | None] = mapped_column(Numeric(20, 6))
    last_success_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_failure_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ProviderBudgetReservation(IdentityMixin, Base):
    __tablename__ = "provider_budget_reservations"
    __table_args__ = (
        UniqueConstraint("step_id", "provider_attempt", name="uq_budget_step_attempt"),
        CheckConstraint("budget_epoch >= 0", name="provider_budget_reservations_epoch_nonnegative"),
        Index("ix_provider_budget_reservations_task_epoch", "task_id", "budget_epoch"),
        Index("ix_provider_budget_reservations_status", "status"),
        Index(
            "uq_budget_invocation",
            "invocation_id",
            unique=True,
            postgresql_where=text("invocation_id IS NOT NULL"),
        ),
    )

    task_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), index=True
    )
    run_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("runs.id", ondelete="RESTRICT"), index=True
    )
    step_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("steps.id", ondelete="RESTRICT"), index=True
    )
    # D3 step-less invocation identity (lead Q3): nullable additive ref, no
    # fake Step. Unique while present (partial index above).
    invocation_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)
    profile_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    budget_epoch: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    provider_attempt: Mapped[int] = mapped_column(Integer, nullable=False)
    # Additive attempt provenance (WP01). Nullable so legacy reservations and
    # non-workflow callers do not have to fabricate a purpose.
    purpose: Mapped[str | None] = mapped_column(String(30))
    attempt_kind: Mapped[str | None] = mapped_column(String(20))
    horizon_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True), index=True)
    pricing_revision: Mapped[str | None] = mapped_column(String(100))
    currency: Mapped[str | None] = mapped_column(String(16))
    reserved_input_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False)
    reserved_output_tokens: Mapped[int] = mapped_column(BigInteger, nullable=False)
    reserved_cost_units: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False)
    reserved_quota_units: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False)
    # D3 review suballocation (lead Q4): deductible allowance recorded on the
    # reservation inside the shared ledger — no second ledger. Task-cap
    # checks deduct previously consumed allowance instead of bypassing caps.
    allowance_input_tokens: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    allowance_output_tokens: Mapped[int] = mapped_column(
        BigInteger, nullable=False, default=0, server_default="0"
    )
    allowance_cost_units: Mapped[Decimal] = mapped_column(
        Numeric(20, 6), nullable=False, default=Decimal("0"), server_default="0"
    )
    reconciled_input_tokens: Mapped[int | None] = mapped_column(BigInteger)
    reconciled_output_tokens: Mapped[int | None] = mapped_column(BigInteger)
    reconciled_cost_units: Mapped[Decimal | None] = mapped_column(Numeric(20, 6))
    reconciled_quota_units: Mapped[Decimal | None] = mapped_column(Numeric(20, 6))
    status: Mapped[BudgetReservationStatus] = mapped_column(
        enum_type(BudgetReservationStatus, "budget_reservation_status"),
        nullable=False,
        default=BudgetReservationStatus.RESERVED,
    )
    provider_request_id: Mapped[str | None] = mapped_column(String(255))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    reconciled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class ModelCall(IdentityMixin, TimestampMixin, Base):
    """One model call a service asks the executor to make on a CLI subscription account."""

    __tablename__ = "model_calls"
    __table_args__ = (Index("ix_model_calls_claim", "state", "lease_expires_at", "created_at"),)

    purpose: Mapped[str] = mapped_column(String(60), nullable=False)
    profile_id: Mapped[str] = mapped_column(String(100), nullable=False)
    # {"system", "user", "output_schema"}: frozen, so the sandbox can check what it runs.
    request: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    timeout_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    # queued | leased | succeeded | failed
    state: Mapped[str] = mapped_column(String(12), nullable=False, default="queued")
    lease_owner: Mapped[str | None] = mapped_column(String(200))
    lease_generation: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    # The caller stops waiting after this; a call nobody claimed by then is not run.
    deadline_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    output: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    error: Mapped[str | None] = mapped_column(String(200))
    usage: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )


class SubscriptionLimitSnapshotRow(Base):
    """Latest subscription limit observation per provider profile (host-collected)."""

    __tablename__ = "subscription_limit_snapshots"

    profile_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    company: Mapped[str] = mapped_column(String(50), nullable=False)
    plan_label: Mapped[str] = mapped_column(String(50), nullable=False)
    five_hour_remaining_percent: Mapped[int | None] = mapped_column(Integer)
    five_hour_reset_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    weekly_remaining_percent: Mapped[int | None] = mapped_column(Integer)
    weekly_reset_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ok: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    detail: Mapped[str | None] = mapped_column(String(200))
    payload: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=JSON_OBJECT
    )
    observed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class SubscriptionLimitSampleRow(Base):
    """One change of a profile's weekly usage, kept to attribute spending to days."""

    __tablename__ = "subscription_limit_samples"
    __table_args__ = (
        Index("ix_subscription_limit_samples_profile_observed", "profile_id", "observed_at"),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    profile_id: Mapped[str] = mapped_column(String(100), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    weekly_used_percent: Mapped[float] = mapped_column(Float, nullable=False)
    weekly_reset_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
