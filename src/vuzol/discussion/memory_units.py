"""Pure derived-memory values: identity, status rules, templates (D5).

Templates-first, no embeddings, no generative expansion. The async writer
(`memory_writer.py`) persists these; retrieval filters active statuses only.
Hypotheses can never become verified facts in code.
"""

from __future__ import annotations

import hashlib
import uuid
from datetime import datetime

from vuzol.discussion.domain import DomainError
from vuzol.discussion.memory import ensure_memory_safe
from vuzol.storage.memory_policy import (
    MAX_RECALL_LIMIT,
    RECALLABLE_STATUSES,
    UNIT_TYPES,
    RecallQuery,
    check_status_transition,
    clamp_recall_limit,
)

EXTRACTOR_VERSION = "memory-extractor.v1"
MEMORY_DESTINATION = "memory_extract"
MEMORY_EXTRACT_OPERATION = "extract_memory_unit"

MAX_TEXT_CHARS = 4_000

_JOB_KEY_VERSION = "memory-job.v1"

__all__ = [
    "EXTRACTOR_VERSION",
    "MAX_RECALL_LIMIT",
    "MAX_TEXT_CHARS",
    "MEMORY_DESTINATION",
    "MEMORY_EXTRACT_OPERATION",
    "RECALLABLE_STATUSES",
    "UNIT_TYPES",
    "RecallQuery",
    "check_status_transition",
    "check_unit_type",
    "clamp_recall_limit",
    "decision_template",
    "extraction_identity",
    "extraction_scope",
    "job_idempotency_key",
    "lesson_text",
    "observation_text",
    "should_supersede",
]


def extraction_scope(*, project_id: str | None, session_id: uuid.UUID | None) -> str:
    """Stable scope fragment for job and unit identity."""

    return f"{project_id or '-'}:{session_id or '-'}:"


def job_idempotency_key(
    *, trigger_event_id: uuid.UUID, scope: str, operation: str = MEMORY_EXTRACT_OPERATION
) -> str:
    """Outbox dedup key: (trigger_event_id, extractor_version, scope)."""

    return f"{_JOB_KEY_VERSION}:{operation}:{EXTRACTOR_VERSION}:{trigger_event_id}:{scope}"


def extraction_identity(
    *,
    trigger_event_id: uuid.UUID,
    scope: str,
    unit_type: str,
    unit_key: str,
) -> str:
    """Unit-level unique extraction identity (DELTA §D5 migrations)."""

    if unit_type not in UNIT_TYPES:
        raise DomainError("invalid_memory_unit", f"unknown unit type: {unit_type}")
    normalized_key = unit_key.strip()
    if not normalized_key or len(normalized_key) > 128:
        raise DomainError("invalid_memory_unit", "unit key must contain 1..128 characters")
    digest = hashlib.sha256(
        f"{EXTRACTOR_VERSION}:{trigger_event_id}:{scope}:{unit_type}:{normalized_key}".encode()
    ).hexdigest()
    return f"memory:{digest}"


def check_unit_type(unit_type: str) -> str:
    if unit_type not in UNIT_TYPES:
        raise DomainError("invalid_memory_unit", f"unknown unit type: {unit_type}")
    return unit_type


def should_supersede(
    *,
    current_effective_at: datetime,
    incoming_effective_at: datetime,
) -> bool:
    """Delayed-writer rule: source revisions decide, never job completion order.

    The incoming unit wins only on a strictly newer effective timestamp; ties
    keep the first writer (deterministic, order-independent).
    """

    return incoming_effective_at > current_effective_at


def decision_template(*, key: str, statement: str, accepted_by_user_id: int) -> str:
    """Deterministic verified template for an explicit accepted decision."""

    return ensure_memory_safe(
        f"Decision {key.strip()}: {statement.strip()} (accepted by user {accepted_by_user_id})"
    )[:MAX_TEXT_CHARS]


def observation_text(*, body: str) -> str:
    return ensure_memory_safe(body)[:MAX_TEXT_CHARS]


def lesson_text(*, body: str, evidence_present: bool) -> str:
    """Failed-attempt lessons only from confirmed evidence with context."""

    if not evidence_present:
        raise DomainError("invalid_memory_lesson", "lessons require confirmed evidence")
    return ensure_memory_safe(body)[:MAX_TEXT_CHARS]
