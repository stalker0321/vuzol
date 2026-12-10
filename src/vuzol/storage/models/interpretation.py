"""Interpretation, clarification, validation, and transcription tables."""

import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import Mapped, mapped_column

from vuzol.storage.base import Base
from vuzol.storage.models._common import IdentityMixin


class Interpretation(IdentityMixin, Base):
    __tablename__ = "interpretations"

    task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    original_input_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    transcript: Mapped[str | None] = mapped_column(Text)
    task_draft: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    profile_id: Mapped[str] = mapped_column(String(100), nullable=False)
    model: Mapped[str] = mapped_column(String(200), nullable=False)
    prompt_version: Mapped[str] = mapped_column(String(100), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(100), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class ClarificationDecision(IdentityMixin, Base):
    __tablename__ = "clarification_decisions"

    task_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("tasks.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    interpretation_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("interpretations.id", ondelete="RESTRICT")
    )
    question: Mapped[str] = mapped_column(Text, nullable=False)
    answer: Mapped[str] = mapped_column(Text, nullable=False)
    deciding_user_id: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class ValidationResult(IdentityMixin, Base):
    __tablename__ = "validation_results"

    step_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("steps.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    validator_type: Mapped[str] = mapped_column(String(100), nullable=False)
    command_hash: Mapped[str | None] = mapped_column(String(64))
    status: Mapped[str] = mapped_column(String(50), nullable=False)
    exit_code: Mapped[int | None] = mapped_column(Integer)
    result: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    artifact_id: Mapped[uuid.UUID | None] = mapped_column(
        ForeignKey("artifacts.id", ondelete="RESTRICT")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )


class TranscriptionTerm(IdentityMixin, Base):
    """Owner work slang sent to speech-to-text as keywords; curated through the lead."""

    __tablename__ = "transcription_terms"
    __table_args__ = (
        CheckConstraint(
            "char_length(btrim(term)) BETWEEN 1 AND 100 AND term !~ '[<>\\n\\r]'",
            name="transcription_term_text",
        ),
        Index(
            "uq_transcription_terms_active",
            text("lower(term)"),
            unique=True,
            postgresql_where=text("removed_at IS NULL"),
        ),
    )

    term: Mapped[str] = mapped_column(String(100), nullable=False)
    added_by_user_id: Mapped[int | None] = mapped_column(BigInteger)
    goal_id: Mapped[uuid.UUID | None] = mapped_column(UUID(as_uuid=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=text("now()")
    )
    removed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
