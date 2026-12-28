"""One content-free log event per finished lead decision, to compare prompt and harness changes."""

from __future__ import annotations

from collections.abc import Sequence

from vuzol.config.models import ProviderProfileConfig
from vuzol.leadership.invocation_context import current_turn
from vuzol.leadership.model import LeadSnapshot
from vuzol.leadership.read_tools import context_audits, was_executed
from vuzol.observability import get_logger
from vuzol.providers.domain import ContextItem, NormalizedUsage

TURN_EFFICIENCY_EVENT = "lead.turn_efficiency"

_logger = get_logger(__name__)


def _total(counts: Sequence[int | None]) -> int | None:
    """The sum of what providers reported; None, not zero, when no round reported it."""
    known = [count for count in counts if count is not None]
    return sum(known) if known else None


def log_turn_efficiency(
    snapshot: LeadSnapshot,
    profile: ProviderProfileConfig,
    *,
    prompt_revision: str,
    usages: Sequence[NormalizedUsage],
    reads: tuple[ContextItem, ...] | None,
    wall_time_ms: int,
    resumed: bool,
) -> None:
    """Log the counts only: tool arguments, results and the reply never reach this event.

    ``reads`` is None when what was read is unknown: a native session's saved answer.
    ``resumed`` marks a turn continued from saved receipts: its tokens are complete, but
    its wall time covers only this attempt. Token counts are the provider's own numbers;
    providers.token_usage says which of them count cache reads inside ``input_tokens``.
    """
    context = current_turn.get()
    audits = None if reads is None else context_audits(reads)
    _logger.info(
        "Lead turn decided",
        extra={
            "event": TURN_EFFICIENCY_EVENT,
            "turn_id": None if context is None else str(context.turn_id),
            "goal_id": str(snapshot.goal_id),
            "project_id": snapshot.project_id,
            "profile_id": profile.id,
            "provider": profile.provider,
            "prompt_revision": prompt_revision,
            "rounds": len(usages),
            "tool_calls_executed": None if audits is None else sum(map(was_executed, audits)),
            "duplicate_calls_suppressed": None
            if audits is None
            else sum(audit.get("duplicate") is True for audit in audits),
            "wall_time_ms": wall_time_ms,
            "input_tokens": _total([usage.input_tokens for usage in usages]),
            "cache_read_tokens": _total([usage.cached_tokens for usage in usages]),
            "cache_creation_tokens": _total(
                [usage.cache_creation_input_tokens for usage in usages]
            ),
            "output_tokens": _total([usage.output_tokens for usage in usages]),
            "resumed": resumed,
        },
    )
