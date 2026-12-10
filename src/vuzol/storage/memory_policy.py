"""Pure persistence-layer status transitions and recall query bounds for memory units."""

from __future__ import annotations

import uuid
from dataclasses import dataclass

from vuzol.storage.errors import DomainError
from vuzol.storage.types import MemoryScope, MemoryUnitStatus

UNIT_TYPES = frozenset(
    {
        "decision_template",
        "outcome_template",
        "observation",
        "lesson",
        "notebook_note",
        "decision_entry",
    }
)

RECALLABLE_STATUSES = frozenset({MemoryUnitStatus.OBSERVATION, MemoryUnitStatus.VERIFIED})

MAX_RECALL_LIMIT = 50


def check_status_transition(*, source: MemoryUnitStatus, target: MemoryUnitStatus) -> None:
    """Fail closed on hypothesis promotion and tombstone resurrection."""

    if source is MemoryUnitStatus.HYPOTHESIS and target is MemoryUnitStatus.VERIFIED:
        raise DomainError("invalid_memory_transition", "hypotheses never become verified facts")
    if source is MemoryUnitStatus.TOMBSTONED:
        raise DomainError("invalid_memory_transition", "tombstoned units stay tombstoned")
    # Tombstoning is a privacy operation, orthogonal to the lifecycle: any
    # live status may be tombstoned; tombstoned rows stay terminal.
    allowed: dict[MemoryUnitStatus, frozenset[MemoryUnitStatus]] = {
        MemoryUnitStatus.HYPOTHESIS: frozenset(
            {MemoryUnitStatus.OBSERVATION, MemoryUnitStatus.TOMBSTONED}
        ),
        MemoryUnitStatus.OBSERVATION: frozenset(
            {
                MemoryUnitStatus.OBSERVATION,
                MemoryUnitStatus.SUPERSEDED,
                MemoryUnitStatus.RETRACTED,
                MemoryUnitStatus.TOMBSTONED,
            }
        ),
        MemoryUnitStatus.VERIFIED: frozenset(
            {
                MemoryUnitStatus.SUPERSEDED,
                MemoryUnitStatus.RETRACTED,
                MemoryUnitStatus.TOMBSTONED,
            }
        ),
        MemoryUnitStatus.SUPERSEDED: frozenset(),
        MemoryUnitStatus.RETRACTED: frozenset(),
        MemoryUnitStatus.TOMBSTONED: frozenset(),
    }
    if target not in allowed[source] and target is not source:
        raise DomainError(
            "invalid_memory_transition", f"{source.value} cannot become {target.value}"
        )


def clamp_recall_limit(limit: int) -> int:
    if limit < 1:
        raise DomainError("invalid_memory_recall", "recall limit must be positive")
    return min(limit, MAX_RECALL_LIMIT)


@dataclass(frozen=True, slots=True)
class RecallQuery:
    scope: MemoryScope
    project_id: str | None = None
    session_id: uuid.UUID | None = None
    unit_types: frozenset[str] = frozenset()
    query: str | None = None
    limit: int = 10

    def __post_init__(self) -> None:
        if (
            self.scope not in set(MemoryScope)
            or (self.scope == MemoryScope.PROJECT) != (self.project_id is not None)
            or (self.scope == MemoryScope.SESSION and self.session_id is None)
        ):
            raise DomainError("invalid_memory_recall", "recall requires an explicit valid scope")
        unknown = set(self.unit_types) - UNIT_TYPES
        if unknown:
            raise DomainError("invalid_memory_recall", f"unknown unit types: {sorted(unknown)}")
        if self.limit < 1:
            raise DomainError("invalid_memory_recall", "recall limit must be positive")
        if self.query is not None and not self.query.strip():
            raise DomainError("invalid_memory_recall", "recall query must not be blank")
