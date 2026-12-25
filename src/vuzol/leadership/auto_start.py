"""Which plans start without the owner's button, and why the others still ask.

The owner states a goal and how it will be judged; approving the worker's step list is not
their job. The planner's word alone does not start work: the server reads the plan's own
flags, what kind of work it holds, who asked for it and whether the owner wanted to see the
plan first. Anything it cannot vouch for goes to the owner's plan card as before.

A start clears one immutable revision. It authorizes work on the goal's isolated branch
only: paid runs and server operations keep their own buttons, the goal is still reviewed
independently at its end, and merging it stays the owner's decision.
"""
# ruff: noqa: RUF001

from __future__ import annotations

import re
import uuid
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.leadership.persistence import (
    POLICY_REVISION,
    GoalDelegation,
    ManagedGoal,
    current_request,
    grant_owner_mandate,
    has_owner_mandate,
)
from vuzol.leadership.rules import delegation_is_expired
from vuzol.leadership.work_kind import parse_work_kind
from vuzol.storage.models import Event, PlanRevision, TransactionalOutbox
from vuzol.storage.types import WorkKind

# Set by the server for one revision; a later revision is judged again.
CLEARED_KEY = "auto_start_revision"
BLOCKED_KEY = "auto_start_blocked"

# Why the plan card asks, in the owner's words and in the order they matter.
BLOCKER_TEXT = {
    "owner_choice": "без твоего выбора продолжить нельзя",
    "risk": "есть действия с повышенным риском",
    "external_effect": "работа может затронуть что-то за пределами проекта",
    "server_operation": "нужна операция на сервере",
    "paid_model_calls": "нужны платные обращения к модели",
    "environment": "меняется окружение проекта",
    "review_requested": "ты просил сначала показать план",
    "external_request": "задача пришла не от тебя напрямую",
}

# Ingress the owner writes in or presses send in. An external assistant needs its own grant.
_OWNER_CHANNELS = frozenset({"telegram", "telegram_assistant", "think", "cli"})

_OWNER_CHOICE = re.compile(r"нуж(?:но|ен)\s+(?:решение|выбор|ответ)\s+владельца", re.IGNORECASE)

# The planner flags these itself. This catches a plan whose own title or summary names such
# an effect without the flag; a false match costs one tap, as before.
_EXTERNAL_EFFECT = re.compile(
    r"депло|\bdeploy|\bвыкат(?:ить|ка|им)|\b(?:на|в)\s+прод(?:акш\w*|е)?\b|\bproduction\b"
    r"|git\s+push|force[- ]push|\bопубликовать\b"
    r"|hf[- ]jobs|\b(?:оплатить|купить|арендовать)\b"
    r"|\bdrop\s+(?:table|database)|\b(?:удалить|стереть)\s+(?:\w+\s+)?"
    r"(?:баз[уы]|данные|таблиц|бэкап|резервн|репозитори)"
    r"|\b(?:сменить|заменить|перевыпустить|ротировать)\s+(?:\w+\s+){0,2}"
    r"(?:секрет|парол|токен|ключ)"
    r"|\b(?:отправить|разослать)\s+(?:\w+\s+){0,2}(?:письм|рассылк)",
    re.IGNORECASE,
)

_REVIEW_REQUEST = re.compile(
    r"(?:покажи|пришли|согласу\w*|обсуд\w*|утверд\w*)\s+(?:\S+\s+){0,3}план"
    r"|сначала\s+(?:\S+\s+){0,2}план"
    r"|план\S*\s+(?:\S+\s+){0,3}(?:на\s+)?(?:согласован|утвержден|одобрен)"
    r"|не\s+(?:запускай|начинай|приступай)"
    r"|без\s+моего\s+(?:одобрения|подтверждения|согласия|ок)\b"
    r"|show\s+(?:me\s+)?the\s+plan|plan\s+first",
    re.IGNORECASE,
)


def plan_blockers(body: Mapping[str, Any]) -> tuple[str, ...]:
    """What in the plan itself needs the owner; empty means ordinary sandboxed work."""
    items = [item for item in body.get("items") or [] if isinstance(item, dict)]
    found: set[str] = set()
    if not items:
        found.add("risk")
    if body.get("environment_delta"):
        found.add("environment")
    if _EXTERNAL_EFFECT.search(str(body.get("title") or "")):
        found.add("external_effect")
    for item in items:
        summary = str(item.get("summary") or "")
        if _OWNER_CHOICE.search(summary):
            found.add("owner_choice")
        elif item.get("needs_approval", False):
            found.add("risk")
        # Medium is intricate project work on an isolated branch; unknown levels ask.
        if item.get("suggested_risk", "low") not in {"low", "medium"}:
            found.add("risk")
        if parse_work_kind(item.get("work_kind")) is WorkKind.OPS:
            found.add("server_operation")
        if item.get("batch_profile"):
            found.add("paid_model_calls")
        if _EXTERNAL_EFFECT.search(summary):
            found.add("external_effect")
    return _ordered(found)


def asks_to_see_plan(text: str) -> bool:
    return bool(_REVIEW_REQUEST.search(text))


def blocker_line(reasons: object) -> str | None:
    """The card's one line on why it asks; unknown reasons stay silent."""
    if not isinstance(reasons, list | tuple):
        return None
    texts = [BLOCKER_TEXT[reason] for reason in reasons if reason in BLOCKER_TEXT]
    return "Почему спрашиваю: " + "; ".join(texts) + "." if texts else None


def recorded_blockers(goal: ManagedGoal, revision_id: uuid.UUID) -> list[str]:
    raw = goal.constraints.get(BLOCKED_KEY)
    if not isinstance(raw, dict) or raw.get("revision_id") != str(revision_id):
        return []
    return [str(reason) for reason in raw.get("reasons", [])]


def is_cleared(goal: ManagedGoal, revision_id: uuid.UUID) -> bool:
    return goal.constraints.get(CLEARED_KEY) == str(revision_id)


def mandate_is_policy(goal: ManagedGoal) -> bool:
    """The go-ahead came from this policy, not from the owner."""
    mandate = goal.constraints.get("owner_mandate")
    return isinstance(mandate, dict) and mandate.get("auto_start") is True


async def judge_start(
    session: AsyncSession,
    goal: ManagedGoal,
    revision: PlanRevision,
    *,
    corrections: Mapping[str, Any] | None = None,
) -> bool:
    """Clear this revision to start, or record why the owner has to decide.

    ``corrections`` is the owner message that caused a replan. The caller holds the goal lock.
    """
    if not await _can_start_now(session, goal):
        goal.constraints = _without_verdict(goal)
        return False
    reasons = set(plan_blockers(revision.immutable_body))
    reasons.update(await _request_blockers(session, goal, corrections))
    if reasons:
        goal.constraints = {
            **_without_verdict(goal),
            BLOCKED_KEY: {"revision_id": str(revision.id), "reasons": list(_ordered(reasons))},
        }
        return False
    goal.constraints = {**_without_verdict(goal), CLEARED_KEY: str(revision.id)}
    if not has_owner_mandate(goal) or mandate_is_policy(goal):
        delegation = await session.get(GoalDelegation, goal.delegation_id, with_for_update=True)
        assert delegation is not None
        grant_owner_mandate(
            goal,
            delegation,
            {
                "auto_start": True,
                "revision_id": str(revision.id),
                "content_hash": revision.content_hash,
            },
        )
    session.add(
        Event(
            entity_type="managed_goal",
            entity_id=goal.id,
            event_type="managed_goal.plan_auto_started",
            actor_type="system",
            actor_id="project-lead",
            payload={
                "revision_id": str(revision.id),
                "content_hash": revision.content_hash,
                "scope_revision": goal.scope_revision,
            },
        )
    )
    return True


async def _can_start_now(session: AsyncSession, goal: ManagedGoal) -> bool:
    """A pause, an open question or a pending change of the goal outranks any plan."""
    if goal.lifecycle not in {"draft", "active", "waiting"} or goal.constraints.get(
        "pending_amendment"
    ):
        return False
    if goal.lifecycle == "waiting" and (goal.wakeup_condition or {}).get("kind") == "owner":
        return False
    delegation = await session.get(GoalDelegation, goal.delegation_id)
    return (
        delegation is not None
        and delegation.revoked_at is None
        and delegation.policy_revision == POLICY_REVISION
        and not delegation_is_expired(delegation.expires_at, now=datetime.now(UTC))
    )


async def _request_blockers(
    session: AsyncSession, goal: ManagedGoal, corrections: Mapping[str, Any] | None
) -> set[str]:
    found: set[str] = set()
    texts = [current_request(goal)]
    approved_by_owner = has_owner_mandate(goal) and not mandate_is_policy(goal)
    if not approved_by_owner and not await _scope_from_owner(session, goal):
        found.add("external_request")
    if corrections is not None:
        texts.append(str(corrections.get("text") or ""))
        if not _sent_by_owner(corrections) and not corrections.get("request_preapproved"):
            found.add("external_request")
    if any(asks_to_see_plan(text) for text in texts):
        found.add("review_requested")
    return found


async def _scope_from_owner(session: AsyncSession, goal: ManagedGoal) -> bool:
    """Who set the current scope: the first request, or the message that amended it."""
    amendment = goal.constraints.get("last_amendment")
    if not isinstance(amendment, dict):
        return _is_owner_origin(goal.constraints.get("request_origin"))
    source = await session.get(TransactionalOutbox, uuid.UUID(str(amendment["source_event_id"])))
    return source is not None and _sent_by_owner(source.payload)


def _sent_by_owner(event: Mapping[str, Any]) -> bool:
    origin = event.get("request_origin")
    if origin is None:
        # Only a message that came through the Telegram ingress has a message id.
        return event.get("message_id") is not None
    return _is_owner_origin(origin)


def _is_owner_origin(origin: object) -> bool:
    return isinstance(origin, dict) and origin.get("channel") in _OWNER_CHANNELS


def _without_verdict(goal: ManagedGoal) -> dict[str, Any]:
    return {k: v for k, v in goal.constraints.items() if k not in {CLEARED_KEY, BLOCKED_KEY}}


def _ordered(reasons: set[str]) -> tuple[str, ...]:
    return tuple(reason for reason in BLOCKER_TEXT if reason in reasons)
