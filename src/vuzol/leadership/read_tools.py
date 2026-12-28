"""Read-only lead tools. Provider output is untrusted until validated here."""

from __future__ import annotations

import asyncio
import hashlib
import json
from collections.abc import Iterable
from contextlib import suppress
from pathlib import Path
from typing import Any, Literal, get_args

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, ValidationError
from sqlalchemy import func, select, text, union_all
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config.settings import HardLimits
from vuzol.execution.detached_runs import recent_runs
from vuzol.leadership.commands import LeadCommandName
from vuzol.leadership.invocation_context import current_turn, invocation_current
from vuzol.leadership.model import LeadModelUnavailable, LeadSnapshot
from vuzol.leadership.node_inventory import INVENTORY_KEY
from vuzol.leadership.persistence import (
    GoalDelegation,
    LeadershipInference,
    LeadershipTurn,
    ManagedGoal,
)
from vuzol.mcp.repo import git_inspect, list_repo_files, read_repo_file, search_repo_code
from vuzol.providers.domain import ContextItem
from vuzol.storage.models import (
    Event,
    InboxItem,
    InboxMessage,
    Run,
    Step,
    SubscriptionLimitSnapshotRow,
    SupervisedProcess,
    Task,
    TransactionalOutbox,
    WorkPackage,
)
from vuzol.storage.repositories.memory_units import MemoryUnitRepository
from vuzol.storage.types import DeliveryStatus

# The only project whose lead may see the system's own operational state.
_SYSTEM_PROJECT_ID = "vuzol"
_PREVIEW_CHARS = 200
_SENSITIVE_KEY_PARTS = ("secret", "token", "password", "auth", "credential", "key")
# Bounds that keep one event payload preview small.
_PAYLOAD_DEPTH = 3
_PAYLOAD_KEYS = 10
_PAYLOAD_ITEMS = 5
# With less room than this left, a read is refused instead of truncated to nothing.
MIN_RESULT_BYTES = 128
# Must fit in MIN_RESULT_BYTES, or the hint itself would be truncated.
_DUPLICATE_READ = {"hint": "already read earlier in this turn — use the result above"}
TOOL_RESULT_SOURCE = "untrusted_lead_tool_result"


class _Object(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, str_strip_whitespace=True)


class RecallArgs(_Object):
    query: str = Field(min_length=1, max_length=200)
    project: Literal["this", "all"] = "this"
    limit: int = Field(default=8, ge=1, le=8)


class ReadCall(_Object):
    name: Literal["read_status", "read_result"]
    args: _Object


class RecallCall(_Object):
    name: Literal["recall"]
    args: RecallArgs


class ReadJobArgs(_Object):
    job_id: str = Field(pattern=r"^[0-9a-f-]{36}$")


class ReadJobCall(_Object):
    name: Literal["read_job"]
    args: ReadJobArgs


class ListFilesArgs(_Object):
    path: str = ""
    ref: str | None = None
    limit: int = Field(default=200, ge=1, le=500)


class ListFilesCall(_Object):
    name: Literal["list_files"]
    args: ListFilesArgs


class ReadFileArgs(_Object):
    path: str = Field(min_length=1, max_length=300)
    start_line: int = Field(default=1, ge=1)
    end_line: int = Field(default=200, ge=1)
    ref: str | None = None


class ReadFileCall(_Object):
    name: Literal["read_file"]
    args: ReadFileArgs


class SearchCodeArgs(_Object):
    query: str = Field(min_length=1, max_length=200)
    path: str = ""
    glob: str | None = None
    ref: str | None = None
    limit: int = Field(default=50, ge=1, le=100)


class SearchCodeCall(_Object):
    name: Literal["search_code"]
    args: SearchCodeArgs


class GitInspectArgs(_Object):
    action: Literal["log", "status", "branches", "diff", "show"] = "log"
    ref: str | None = None
    path: str | None = None
    limit: int = Field(default=20, ge=1, le=50)


class GitInspectCall(_Object):
    name: Literal["git_inspect"]
    args: GitInspectArgs


class SystemDiagnosticsArgs(_Object):
    section: Literal[
        "overview",
        "goals",
        "tasks",
        "inferences",
        "outbox",
        "limits",
        "inbox",
        "events",
        "turns",
        "steps",
        "processes",
        "detached_runs",
    ] = "overview"
    project_id: str | None = Field(default=None, max_length=100)
    limit: int = Field(default=15, ge=1, le=30)


class SystemDiagnosticsCall(_Object):
    name: Literal["read_system_diagnostics"]
    args: SystemDiagnosticsArgs


class NodeInventoryCall(_Object):
    name: Literal["read_node_inventory"]
    args: _Object


RepositoryCall = ListFilesCall | ReadFileCall | SearchCodeCall | GitInspectCall
ToolCall = (
    ReadCall | RecallCall | ReadJobCall | NodeInventoryCall | SystemDiagnosticsCall | RepositoryCall
)


class ToolBatch(_Object):
    # Validate the envelope at the provider boundary, individual calls here.
    # Otherwise adapters reject malformed calls before we can return tool errors.
    tool_calls: list[Any] = Field(
        min_length=1,
        description="Read calls: {name: read_status|read_result, args: {}} or "
        "{name: recall, args: {query: text (1-200 chars), project: this|all, limit: 1-8}}. "
        "project defaults to this; limit defaults to 8. "
        "{name: read_job, args: {job_id: UUID}} reads this goal's untrusted job report. "
        "{name: read_node_inventory, args: {}} lists the connected servers. "
        "Repository reads (all args optional unless marked required; ref defaults to the "
        "current checkout): "
        "{name: list_files, args: {path, ref, limit: 1-500}}; "
        "{name: read_file, args: {path (required), start_line, end_line, ref}}; "
        "{name: search_code, args: {query (required, literal text), path, glob, ref, "
        "limit: 1-100}}; "
        "{name: git_inspect, args: {action: log|status|branches|diff|show, ref, path, "
        "limit: 1-50}}; diff compares ref with its parent. "
        "Project vuzol only: {name: read_system_diagnostics, args: {section: "
        "overview|goals|tasks|inferences|outbox|limits|inbox|events|turns|steps|processes|"
        "detached_runs, "
        "project_id, limit: 1-30}}; project_id filters goals, tasks, inferences, events, "
        "turns, steps, processes and detached_runs.",
    )


_TOOL_DESCRIPTIONS = {
    "read_status": "Read this goal's current project state.",
    "read_result": "Read this goal's result.",
    "recall": "Search active decisions, notebook notes and the owner's private inbox. "
    "project 'all' searches only the owner's projects.",
    "read_job": "Read the bounded, untrusted report of one of this goal's jobs.",
    "read_node_inventory": "List the servers connected to Vuzol: role, reachability, worker "
    "profiles, and this project's latest server operation on each.",
    "list_files": "List tracked repository files. ref defaults to the current checkout.",
    "read_file": "Read numbered lines of one repository file.",
    "search_code": "Search the repository for literal text.",
    "git_inspect": "Read git log, status, branches, diff or show. diff compares ref with "
    "its parent.",
    "read_system_diagnostics": "Read Vuzol's own operational state. project_id filters "
    "goals, tasks, inferences, events, turns, steps, processes and detached_runs.",
}


def tool_specs(project_id: str) -> tuple[tuple[str, str, dict[str, Any]], ...]:
    """(name, description, argument schema) of every read this project's lead may call.

    Derived from the same models parse_tool_call validates, so the two cannot drift.
    """
    return tuple(
        (name, _TOOL_DESCRIPTIONS[name], call.model_fields["args"].annotation.model_json_schema())
        for call in get_args(ToolCall)
        for name in get_args(call.model_fields["name"].annotation)
        if call is not SystemDiagnosticsCall or project_id == _SYSTEM_PROJECT_ID
    )


def parse_tool_call(raw: object) -> ToolCall:
    adapter: TypeAdapter[ToolCall] = TypeAdapter(ToolCall)
    return adapter.validate_python(raw)


async def execute_read(
    factory: async_sessionmaker[AsyncSession],
    snapshot: LeadSnapshot,
    call: ToolCall,
    *,
    repository: Path | None = None,
) -> dict[str, Any]:
    context = current_turn.get()
    if (
        context is None
        or context.claim.goal_id != snapshot.goal_id
        or context.project_id != snapshot.project_id
    ):
        raise LeadModelUnavailable("lead_model_unavailable")
    async with factory.begin() as session:
        await session.execute(text("SET TRANSACTION READ ONLY"))
        if not await invocation_current(session, context, lock=False):
            raise LeadModelUnavailable("lead_model_unavailable")
        if not isinstance(call, RepositoryCall):
            return await _read_database(session, snapshot, call)
    # Git and filesystem reads can be slow; they do not hold the transaction open.
    return await _read_repository(repository, call)


async def _read_database(
    session: AsyncSession,
    snapshot: LeadSnapshot,
    call: ReadCall | RecallCall | ReadJobCall | NodeInventoryCall | SystemDiagnosticsCall,
) -> dict[str, Any]:
    if isinstance(call, SystemDiagnosticsCall):
        if snapshot.project_id != _SYSTEM_PROJECT_ID:
            return {"error": "system_diagnostics_forbidden"}
        return await _system_diagnostics(session, call.args)
    if isinstance(call, NodeInventoryCall):
        from vuzol.leadership.server_ops import latest_node_ops

        latest = await latest_node_ops(session, snapshot.project_id)
        # Probed when this turn began.
        return {
            "nodes": [
                {**node, **({"last_server_op": latest[node["id"]]} if node["id"] in latest else {})}
                for node in snapshot.result_context.get(INVENTORY_KEY, [])
            ]
        }
    if isinstance(call, ReadJobCall):
        from vuzol.discussion.domain import DomainError
        from vuzol.leadership.jobs import read_job

        try:
            return await read_job(session, goal_id=snapshot.goal_id, job_id=call.args.job_id)
        except DomainError as error:
            return {"error": error.code}
    if isinstance(call, RecallCall):
        units = await MemoryUnitRepository(session).recall_lead(
            goal_id=snapshot.goal_id, **call.args.model_dump()
        )
        hits = [
            {
                "kind": unit.unit_type,
                "project_id": unit.project_id,
                "text": unit.text.encode("utf-8")[:4000].decode("utf-8", errors="ignore"),
                "created_at": unit.created_at.isoformat(),
                "goal_id": str(unit.goal_id)
                if unit.goal_id
                else (unit.details or {}).get("goal_id"),
                "links": (unit.details or {}).get("links"),
            }
            for unit in units
        ]
        # What the owner forwarded to the private inbox: tools, articles, ideas.
        from vuzol.inbox.recall import inbox_hits

        goal = await session.get(ManagedGoal, snapshot.goal_id)
        if goal is not None:
            hits += await inbox_hits(
                session, owner_user_id=goal.owner_user_id, query=call.args.query
            )
        return {"hits": hits, "message": "matches" if hits else "no matches"}
    from vuzol.leadership.service import read_projection

    goal = await session.get(ManagedGoal, snapshot.goal_id)
    if goal is None:
        raise LeadModelUnavailable("lead_model_unavailable")
    delegation = await session.get(GoalDelegation, goal.delegation_id)
    if delegation is None:
        raise LeadModelUnavailable("lead_model_unavailable")
    name = (
        LeadCommandName.GET_PROJECT_STATE
        if call.name == "read_status"
        else LeadCommandName.GET_RESULT
    )
    return await read_projection(session, name, goal, delegation)


async def _read_repository(repository: Path | None, call: RepositoryCall) -> dict[str, Any]:
    if repository is None or not await asyncio.to_thread(repository.exists):
        return {"error": "repository_unavailable"}
    try:
        if isinstance(call, ListFilesCall):
            result = await list_repo_files(
                repository, path=call.args.path, ref=call.args.ref, max_entries=call.args.limit
            )
        elif isinstance(call, ReadFileCall):
            result = await read_repo_file(repository, **call.args.model_dump())
        elif isinstance(call, SearchCodeCall):
            result = await search_repo_code(
                repository,
                query=call.args.query,
                path=call.args.path,
                glob=call.args.glob,
                ref=call.args.ref,
                max_matches=call.args.limit,
            )
        else:
            result = await git_inspect(
                repository,
                mode=call.args.action,
                ref=call.args.ref,
                path=call.args.path,
                limit=call.args.limit,
            )
    # PermissionError, FileNotFoundError and the git timeout are all OSError.
    except (ValueError, OSError) as error:
        return {"error": str(error)}
    safe: dict[str, Any] = json.loads(json.dumps(result, default=str))
    return safe


async def _system_diagnostics(session: AsyncSession, args: SystemDiagnosticsArgs) -> dict[str, Any]:
    """Operational state as selected columns and redacted previews: no prompts or credentials."""
    if args.section == "overview":
        value: dict[str, Any] = {
            "goals": await _goal_counts(session),
            "failed_inferences": await _inferences(session, limit=5, failed_only=True),
            "outbox": await _outbox_counts(session),
            "limits": await _limit_rows(session),
        }
    elif args.section == "goals":
        value = {"goals": await _goal_rows(session, args.limit, args.project_id)}
    elif args.section == "tasks":
        value = {"tasks": await _task_rows(session, args.limit, args.project_id)}
    elif args.section == "inferences":
        value = {
            "inferences": await _inferences(session, limit=args.limit, project_id=args.project_id)
        }
    elif args.section == "outbox":
        value = {"outbox": await _outbox_rows(session, args.limit)}
    elif args.section == "limits":
        value = {"limits": await _limit_rows(session)}
    elif args.section == "events":
        value = {"events": await _event_rows(session, args.limit, args.project_id)}
    elif args.section == "turns":
        value = {"turns": await _turn_rows(session, args.limit, args.project_id)}
    elif args.section == "steps":
        value = {"steps": await _step_rows(session, args.limit, args.project_id)}
    elif args.section == "processes":
        value = {"processes": await _process_rows(session, args.limit, args.project_id)}
    elif args.section == "detached_runs":
        value = {"detached_runs": await _detached_run_rows(session, args.limit, args.project_id)}
    else:
        value = await _inbox_rows(session, args.limit)
    return {"section": args.section, **value}


async def _goal_counts(session: AsyncSession) -> dict[str, int]:
    result = await session.execute(
        select(ManagedGoal.lifecycle, func.count())
        .where(ManagedGoal.lifecycle.in_(("active", "waiting")))
        .group_by(ManagedGoal.lifecycle)
    )
    counts = {"active": 0, "waiting": 0}
    for lifecycle, count in result.all():
        counts[lifecycle] = count
    return counts


def _wakeup_summary(condition: object) -> dict[str, Any] | None:
    if not isinstance(condition, dict) or not condition:
        return None
    return {
        "kind": condition.get("kind"),
        "question": str(condition.get("question") or "")[:_PREVIEW_CHARS],
    }


async def _goal_rows(
    session: AsyncSession, limit: int, project_id: str | None
) -> list[dict[str, Any]]:
    query = select(
        ManagedGoal.id,
        ManagedGoal.project_id,
        ManagedGoal.lifecycle,
        ManagedGoal.waiting_reason,
        ManagedGoal.version,
        ManagedGoal.updated_at,
        ManagedGoal.current_package_id,
        ManagedGoal.wakeup_condition,
    )
    if project_id is not None:
        query = query.where(ManagedGoal.project_id == project_id)
    result = await session.execute(query.order_by(ManagedGoal.updated_at.desc()).limit(limit))
    return [
        {
            "id": str(row.id),
            "project_id": row.project_id,
            "lifecycle": row.lifecycle,
            "waiting_reason": row.waiting_reason,
            "version": row.version,
            "updated_at": row.updated_at.isoformat(),
            "current_package_id": str(row.current_package_id) if row.current_package_id else None,
            "wakeup_condition": _wakeup_summary(row.wakeup_condition),
        }
        for row in result.all()
    ]


async def _task_rows(
    session: AsyncSession, limit: int, project_id: str | None
) -> list[dict[str, Any]]:
    query = select(Task.id, Task.project_id, Task.status, Task.updated_at, Task.original_text)
    if project_id is not None:
        query = query.where(Task.project_id == project_id)
    result = await session.execute(query.order_by(Task.updated_at.desc()).limit(limit))
    return [
        {
            "id": str(row.id),
            "project_id": row.project_id,
            "status": row.status.value,
            "updated_at": row.updated_at.isoformat(),
            "original_text": (row.original_text or "")[:140],
        }
        for row in result.all()
    ]


async def _inferences(
    session: AsyncSession, *, limit: int, failed_only: bool = False, project_id: str | None = None
) -> list[dict[str, Any]]:
    # Outer joins: the project label must never hide an inference from the unfiltered list.
    query = (
        select(
            LeadershipInference.phase,
            LeadershipInference.profile_id,
            LeadershipInference.state,
            LeadershipInference.result,
            LeadershipInference.created_at,
            ManagedGoal.project_id,
        )
        .outerjoin(LeadershipTurn, LeadershipTurn.id == LeadershipInference.turn_id)
        .outerjoin(ManagedGoal, ManagedGoal.id == LeadershipTurn.goal_id)
    )
    if project_id is not None:
        query = query.where(ManagedGoal.project_id == project_id)
    if failed_only:
        query = query.where(LeadershipInference.result["status"].as_string() == "failed")
    result = await session.execute(
        query.order_by(LeadershipInference.created_at.desc()).limit(limit)
    )
    items = []
    for row in result.all():
        receipt = row.result or {}
        usage = receipt.get("usage") or {}
        items.append(
            {
                "project_id": row.project_id,
                "phase": row.phase,
                "profile_id": row.profile_id,
                "state": row.state,
                "status": receipt.get("status"),
                "failure_category": (receipt.get("failure") or {}).get("category"),
                "input_tokens": usage.get("input_tokens"),
                "output_tokens": usage.get("output_tokens"),
                "cached_tokens": usage.get("cached_tokens"),
                "created_at": row.created_at.isoformat(),
            }
        )
    return items


async def _outbox_counts(session: AsyncSession) -> dict[str, int]:
    result = await session.execute(
        select(TransactionalOutbox.status, func.count()).group_by(TransactionalOutbox.status)
    )
    return {status.value: count for status, count in result.all()}


async def _outbox_rows(session: AsyncSession, limit: int) -> list[dict[str, Any]]:
    result = await session.execute(
        select(
            TransactionalOutbox.destination,
            TransactionalOutbox.operation_type,
            TransactionalOutbox.status,
            TransactionalOutbox.last_error_category,
            TransactionalOutbox.created_at,
            TransactionalOutbox.linked_entity_type,
            TransactionalOutbox.linked_entity_id,
            TransactionalOutbox.available_at,
        )
        .where(
            TransactionalOutbox.status.in_(
                (DeliveryStatus.PENDING, DeliveryStatus.AMBIGUOUS, DeliveryStatus.DEAD_LETTER)
            )
        )
        .order_by(TransactionalOutbox.created_at.desc())
        .limit(limit)
    )
    return [
        {
            "destination": row.destination,
            "operation_type": row.operation_type,
            "status": row.status.value,
            "last_error_category": row.last_error_category,
            "created_at": row.created_at.isoformat(),
            "linked_entity_type": row.linked_entity_type,
            "linked_entity_id": str(row.linked_entity_id),
            "available_at": row.available_at.isoformat(),
        }
        for row in result.all()
    ]


async def _limit_rows(session: AsyncSession) -> list[dict[str, Any]]:
    result = await session.execute(
        select(
            SubscriptionLimitSnapshotRow.profile_id,
            SubscriptionLimitSnapshotRow.company,
            SubscriptionLimitSnapshotRow.five_hour_remaining_percent,
            SubscriptionLimitSnapshotRow.five_hour_reset_at,
            SubscriptionLimitSnapshotRow.weekly_remaining_percent,
            SubscriptionLimitSnapshotRow.ok,
            SubscriptionLimitSnapshotRow.detail,
            SubscriptionLimitSnapshotRow.observed_at,
        ).order_by(SubscriptionLimitSnapshotRow.profile_id)
    )
    return [
        {
            "profile_id": row.profile_id,
            "company": row.company,
            "five_hour_remaining_percent": row.five_hour_remaining_percent,
            "five_hour_reset_at": row.five_hour_reset_at.isoformat()
            if row.five_hour_reset_at
            else None,
            "weekly_remaining_percent": row.weekly_remaining_percent,
            "ok": row.ok,
            "detail": row.detail,
            "observed_at": row.observed_at.isoformat(),
        }
        for row in result.all()
    ]


async def _inbox_rows(session: AsyncSession, limit: int) -> dict[str, Any]:
    items = await session.execute(
        select(InboxItem.title, InboxItem.kind, InboxItem.created_at)
        .where(InboxItem.removed_at.is_(None))
        .order_by(InboxItem.created_at.desc())
        .limit(limit)
    )
    messages = await session.execute(
        select(InboxMessage.received_at, InboxMessage.forward_label, InboxMessage.body)
        .order_by(InboxMessage.received_at.desc())
        .limit(limit)
    )
    return {
        "items": [
            {"title": row.title, "kind": row.kind, "created_at": row.created_at.isoformat()}
            for row in items.all()
        ],
        "messages": [
            {
                "received_at": row.received_at.isoformat(),
                "forward_label": row.forward_label,
                "body": (row.body or "")[:_PREVIEW_CHARS],
            }
            for row in messages.all()
        ],
    }


def _sanitize_payload(payload: object, depth: int = 0) -> object:
    """Compact preview of stored JSON with values under sensitive keys redacted."""
    if isinstance(payload, str):
        return payload[:_PREVIEW_CHARS]
    if not isinstance(payload, dict | list):
        return payload
    if depth >= _PAYLOAD_DEPTH:
        return "[TRUNCATED]"
    if isinstance(payload, list):
        return [_sanitize_payload(item, depth + 1) for item in payload[:_PAYLOAD_ITEMS]]
    return {
        str(key)[:_PREVIEW_CHARS]: "[REDACTED]"
        if any(part in str(key).lower() for part in _SENSITIVE_KEY_PARTS)
        else _sanitize_payload(value, depth + 1)
        for key, value in list(payload.items())[:_PAYLOAD_KEYS]
    }


async def _event_rows(
    session: AsyncSession, limit: int, project_id: str | None
) -> list[dict[str, Any]]:
    query = select(
        Event.event_type, Event.entity_type, Event.entity_id, Event.created_at, Event.payload
    )
    if project_id is not None:
        # Events carry no project column; match the project's goals, packages, tasks and runs.
        entity_ids = union_all(
            select(ManagedGoal.id).where(ManagedGoal.project_id == project_id),
            select(WorkPackage.id).where(WorkPackage.project_id == project_id),
            select(Task.id).where(Task.project_id == project_id),
            select(Run.id).join(Task, Task.id == Run.task_id).where(Task.project_id == project_id),
        )
        query = query.where(Event.entity_id.in_(entity_ids))
    result = await session.execute(query.order_by(Event.created_at.desc()).limit(limit))
    return [
        {
            "event_type": row.event_type,
            "entity_type": row.entity_type,
            "entity_id": str(row.entity_id),
            "created_at": row.created_at.isoformat(),
            "payload": _sanitize_payload(row.payload),
        }
        for row in result.all()
    ]


async def _turn_rows(
    session: AsyncSession, limit: int, project_id: str | None
) -> list[dict[str, Any]]:
    query = select(
        LeadershipTurn.goal_id,
        LeadershipTurn.status,
        LeadershipTurn.profile_id,
        LeadershipTurn.created_at,
        LeadershipTurn.updated_at,
        LeadershipTurn.decision,
        ManagedGoal.project_id,
    ).join(ManagedGoal, ManagedGoal.id == LeadershipTurn.goal_id)
    if project_id is not None:
        query = query.where(ManagedGoal.project_id == project_id)
    result = await session.execute(query.order_by(LeadershipTurn.created_at.desc()).limit(limit))
    items = []
    for row in result.all():
        decision = row.decision if isinstance(row.decision, dict) else None
        items.append(
            {
                "project_id": row.project_id,
                "goal_id": str(row.goal_id),
                "status": row.status,
                "profile_id": row.profile_id,
                "created_at": row.created_at.isoformat(),
                "updated_at": row.updated_at.isoformat(),
                "reply": None
                if decision is None
                else str(decision.get("reply") or "")[:_PREVIEW_CHARS],
                "commands": [
                    {"name": command.get("name"), "reason": str(command.get("reason") or "")[:120]}
                    for command in ((decision or {}).get("commands") or [])
                    if isinstance(command, dict)
                ],
            }
        )
    return items


async def _step_rows(
    session: AsyncSession, limit: int, project_id: str | None
) -> list[dict[str, Any]]:
    query = (
        select(
            Step.ordinal,
            Step.step_type,
            Step.status,
            Step.attempt_count,
            Step.created_at,
            Step.updated_at,
            Task.project_id,
            Run.task_id,
        )
        .join(Run, Run.id == Step.run_id)
        .join(Task, Task.id == Run.task_id)
    )
    if project_id is not None:
        query = query.where(Task.project_id == project_id)
    result = await session.execute(query.order_by(Step.updated_at.desc()).limit(limit))
    return [
        {
            "project_id": row.project_id,
            "task_id": str(row.task_id),
            "ordinal": row.ordinal,
            "step_type": row.step_type,
            "status": row.status.value,
            "attempt_count": row.attempt_count,
            "created_at": row.created_at.isoformat(),
            "updated_at": row.updated_at.isoformat(),
        }
        for row in result.all()
    ]


async def _detached_run_rows(
    session: AsyncSession, limit: int, project_id: str | None
) -> list[dict[str, Any]]:
    rows = await recent_runs(session, project_id, limit=limit)
    for row in rows:
        # What the program and its command line say may quote anything.
        for key in ("note", "error"):
            if key in row:
                row[key] = row[key][:_PREVIEW_CHARS]
        row["command"] = " ".join(row["command"])[:_PREVIEW_CHARS]
    return rows


async def _process_rows(
    session: AsyncSession, limit: int, project_id: str | None
) -> list[dict[str, Any]]:
    # A process belongs to a task or to a lead turn; model-call processes have no project.
    query = (
        select(
            SupervisedProcess.profile_id,
            SupervisedProcess.status,
            SupervisedProcess.outcome,
            SupervisedProcess.exit_code,
            SupervisedProcess.timed_out,
            SupervisedProcess.created_at,
            SupervisedProcess.ended_at,
            Task.project_id.label("task_project_id"),
            ManagedGoal.project_id.label("goal_project_id"),
        )
        .outerjoin(Task, Task.id == SupervisedProcess.task_id)
        .outerjoin(LeadershipTurn, LeadershipTurn.id == SupervisedProcess.leadership_turn_id)
        .outerjoin(ManagedGoal, ManagedGoal.id == LeadershipTurn.goal_id)
    )
    if project_id is not None:
        query = query.where(
            (Task.project_id == project_id) | (ManagedGoal.project_id == project_id)
        )
    result = await session.execute(query.order_by(SupervisedProcess.created_at.desc()).limit(limit))
    return [
        {
            "project_id": row.task_project_id or row.goal_project_id,
            "profile_id": row.profile_id,
            "status": row.status.value,
            "outcome": row.outcome.value if row.outcome else None,
            "exit_code": row.exit_code,
            "timed_out": row.timed_out,
            "created_at": row.created_at.isoformat(),
            "ended_at": row.ended_at.isoformat() if row.ended_at else None,
        }
        for row in result.all()
    ]


def _json(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def bounded_result(value: dict[str, Any], budget: int) -> tuple[dict[str, Any], int, bool]:
    """Count serialized UTF-8 bytes, including JSON escaping and truncation markers."""
    rendered = _json(value)
    size = len(rendered.encode("utf-8"))
    if size <= budget:
        return value, size, False
    # Preserve a readable prefix of oversized projections without claiming it is complete.
    low, high = 0, len(rendered)
    while low < high:
        middle = (low + high + 1) // 2
        candidate = {"truncated": True, "text": rendered[:middle]}
        if len(_json(candidate).encode("utf-8")) <= budget:
            low = middle
        else:
            high = middle - 1
    truncated = {"truncated": True, "text": rendered[:low]}
    return truncated, len(_json(truncated).encode("utf-8")), True


def _read_key(call: ToolCall) -> str:
    """Tool name and canonical arguments: neither key order nor a spelled-out default matters."""
    return json.dumps(call.model_dump(mode="json"), sort_keys=True, separators=(",", ":"))


def was_executed(audit: dict[str, Any]) -> bool:
    """Whether the read ran: not refused by a limit, malformed or a suppressed duplicate."""
    return "error" not in audit and not audit.get("duplicate")


def completed_reads(audits: Iterable[dict[str, Any]]) -> set[str]:
    """Keys of the reads whose result the lead already has. A failed read may be repeated."""
    keys: set[str] = set()
    for audit in audits:
        if was_executed(audit) and "error" not in audit["result"]:
            # Overlong arguments are kept only as a preview, which is not a valid call.
            with suppress(ValidationError):
                call = parse_tool_call({"name": audit["name"], "args": audit["args"]})
                keys.add(_read_key(call))
    return keys


def context_audits(items: Iterable[ContextItem]) -> list[dict[str, Any]]:
    """The audited calls a request carries, so a turn resumed from its receipt knows them too."""
    return [
        audit
        for item in items
        if item.source == TOOL_RESULT_SOURCE
        for audit in json.loads(item.content)["tool_results"]
    ]


async def run_tool_call(
    factory: async_sessionmaker[AsyncSession],
    snapshot: LeadSnapshot,
    raw: object,
    *,
    round: int,
    ordinal: int,
    used_bytes: int,
    limits: HardLimits,
    repository: Path | None = None,
    refusal: str | None = None,
    receipt_state: str = "received",
    already_read: Iterable[str] = (),
) -> dict[str, Any]:
    """Validate, execute, bound and audit one untrusted call; a refused call is only audited.

    A call in already_read is answered with a short hint instead of the same data again.
    """
    name = raw.get("name") if isinstance(raw, dict) else None
    args = raw.get("args") if isinstance(raw, dict) else raw
    # The full attempted call is already in this round's provider receipt.
    # Echo only a bounded preview of malformed/overlong arguments to the model.
    if len(_json(args).encode()) > 2048:
        args = {"truncated": True, "text": _json(args)[:1000]}
    if not isinstance(name, str | type(None)) or (name is not None and len(name) > 100):
        name = _json(name)[:100]
    audit: dict[str, Any] = {
        "round": round,
        "call": ordinal,
        "name": name,
        "args": args,
        "result_bytes": 0,
        "hit_count": 0,
    }
    if refusal is not None:
        audit["error"] = refusal
    else:
        try:
            call = parse_tool_call(raw)
        except ValidationError:
            audit["error"] = "invalid_tool_call"
            value = {"error": "invalid_tool_call"}
        else:
            if _read_key(call) in already_read:
                audit["duplicate"] = True
                value = dict(_DUPLICATE_READ)
            else:
                try:
                    value = await execute_read(factory, snapshot, call, repository=repository)
                except LeadModelUnavailable:
                    audit["error"] = "read_authority_unavailable"
                    await record_tool_audit(factory, round, audit, state=receipt_state)
                    raise
        audit["hit_count"] = len(value.get("hits", []))
        remaining = limits.lead_tool_total_bytes - used_bytes
        bounded, size, truncated = bounded_result(
            value, min(remaining, limits.lead_tool_result_bytes, 16000)
        )
        audit.update(result=bounded, result_bytes=size, truncated=truncated)
    await record_tool_audit(
        factory,
        round,
        {
            **audit,
            # Preserve exact attempted arguments in the receipt, even when the
            # model context needs a bounded preview of an invalid call.
            "name": raw.get("name") if isinstance(raw, dict) else None,
            "args": raw.get("args") if isinstance(raw, dict) else raw,
        },
        state=receipt_state,
    )
    return audit


async def run_tool_batch(
    factory: async_sessionmaker[AsyncSession],
    snapshot: LeadSnapshot,
    batch: ToolBatch,
    *,
    round: int,
    used_bytes: int,
    limits: HardLimits,
    repository: Path | None = None,
    earlier: tuple[ContextItem, ...] = (),
) -> tuple[tuple[ContextItem, ...], int, bool]:
    """Run one JSON round. earlier is the request's context, with the previous rounds' reads."""
    audits: list[dict[str, Any]] = []
    already_read = completed_reads(context_audits(earlier))
    exhausted = len(batch.tool_calls) >= limits.lead_tool_calls_per_round
    byte_exhausted = False
    for ordinal, raw in enumerate(batch.tool_calls):
        refusal = None
        if ordinal >= limits.lead_tool_calls_per_round:
            refusal = "tool_call_limit"
        elif byte_exhausted or limits.lead_tool_total_bytes - used_bytes < MIN_RESULT_BYTES:
            refusal = "tool_byte_limit"
            exhausted = True
        audit = await run_tool_call(
            factory,
            snapshot,
            raw,
            round=round,
            ordinal=ordinal,
            used_bytes=used_bytes,
            limits=limits,
            repository=repository,
            refusal=refusal,
            already_read=already_read,
        )
        already_read |= completed_reads([audit])
        if refusal is None:
            used_bytes += audit["result_bytes"]
            byte_exhausted = audit["truncated"] or used_bytes >= limits.lead_tool_total_bytes
            exhausted |= byte_exhausted
        audits.append(audit)
    return pack_audits(audits, round), used_bytes, exhausted


async def record_tool_audit(
    factory: async_sessionmaker[AsyncSession],
    round: int,
    audit: dict[str, Any],
    *,
    state: str = "received",
) -> None:
    """Receipt bookkeeping survives revocation; it grants no command authority.

    A JSON tool round is audited after its receipt ("received"); a native call is
    audited while its own provider session is still running ("sending").
    """
    context = current_turn.get()
    if context is None:
        return
    receipt = {key: value for key, value in audit.items() if key != "result"}
    async with factory.begin() as session:
        row = await session.scalar(
            select(LeadershipInference)
            .where(
                LeadershipInference.turn_id == context.turn_id,
                LeadershipInference.phase == "lead",
                LeadershipInference.round == round,
            )
            .with_for_update()
        )
        if row is None or row.state != state:
            raise LeadModelUnavailable("lead_inference_reconciliation")
        if receipt not in row.tool_audit:
            row.tool_audit = [*row.tool_audit, receipt]


def pack_audits(audits: list[dict[str, Any]], round: int) -> tuple[ContextItem, ...]:
    # Group small/error results so an overlong call list cannot exceed the
    # provider's 50 context-item limit and make a saved request unreplayable.
    chunks: list[list[dict[str, Any]]] = [[]]
    for audit in audits:
        if len(_json({"tool_results": [*chunks[-1], audit]})) > 20000 and chunks[-1]:
            chunks.append([])
        chunks[-1].append(audit)
    items = []
    for index, chunk in enumerate(chunks):
        content = _json({"tool_results": chunk})
        items.append(
            ContextItem(
                source=TOOL_RESULT_SOURCE,
                reference=f"lead-round:{round}:results:{index}",
                content=content,
                content_hash=hashlib.sha256(content.encode()).hexdigest(),
            )
        )
    return tuple(items)
