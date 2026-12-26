"""System overview, project history, and assistant notes for MCP."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import or_, select
from sqlalchemy.dialects.postgresql import insert as postgres_insert

from vuzol.inbox.todos import is_todo, open_duplicate
from vuzol.leadership.access import ProjectAccess, ProjectApplication
from vuzol.leadership.persistence import LIVE_GOAL_LIFECYCLES, ManagedGoal
from vuzol.leadership.task_queue import queue_view
from vuzol.storage.models import (
    AcceptedDecision,
    AssistantEntry,
    ConversationTurn,
    InboxCategory,
    InboxItem,
    ProjectDiscussionSession,
    SubscriptionLimitSnapshotRow,
    TransactionalOutbox,
)
from vuzol.storage.types import AcceptedDecisionStatus, DeliveryStatus, DiscussionSessionStatus


async def get_system_overview(
    application: ProjectApplication, access: ProjectAccess
) -> dict[str, Any]:
    projects_meta = await application.list_projects(access)
    project_ids = [item["project_id"] for item in projects_meta]
    active_limit_profiles = {
        profile.id
        for profile in application.runtime.registries.profiles.items()
        if profile.enabled and profile.subscription_limits_visible
    }

    async with application.factory() as session:
        projects_out: list[dict[str, Any]] = []
        for meta in projects_meta:
            pid = meta["project_id"]
            live_goal = await session.scalar(
                select(ManagedGoal)
                .where(
                    ManagedGoal.project_id == pid,
                    ManagedGoal.owner_user_id == access.user_id,
                    ManagedGoal.lifecycle.in_(LIVE_GOAL_LIFECYCLES),
                )
                .order_by(ManagedGoal.created_at.desc())
                .limit(1)
            )
            latest_goal = live_goal or await session.scalar(
                select(ManagedGoal)
                .where(
                    ManagedGoal.project_id == pid,
                    ManagedGoal.owner_user_id == access.user_id,
                )
                .order_by(ManagedGoal.created_at.desc())
                .limit(1)
            )
            queued = await queue_view(session, pid)
            goal_brief = None
            if latest_goal is not None:
                goal_brief = {
                    "goal_id": str(latest_goal.id),
                    "lifecycle": latest_goal.lifecycle,
                    "waiting_reason": latest_goal.waiting_reason,
                    "request": latest_goal.original_request[:240],
                    "integration_branch": latest_goal.integration_branch,
                    "updated_at": latest_goal.updated_at.isoformat(),
                }
            projects_out.append(
                {
                    **meta,
                    "has_live_goal": live_goal is not None,
                    "queue_length": len(queued),
                    "latest_goal": goal_brief,
                }
            )

        limit_rows = list(
            await session.scalars(
                select(SubscriptionLimitSnapshotRow).order_by(
                    SubscriptionLimitSnapshotRow.profile_id
                )
            )
        )
        limits_out = [
            {
                "profile_id": row.profile_id,
                "company": row.company,
                "plan": row.plan_label,
                "ok": row.ok,
                "five_hour_remaining_percent": row.five_hour_remaining_percent,
                "five_hour_reset_at": (
                    row.five_hour_reset_at.isoformat() if row.five_hour_reset_at else None
                ),
                "weekly_remaining_percent": row.weekly_remaining_percent,
                "weekly_reset_at": (
                    row.weekly_reset_at.isoformat() if row.weekly_reset_at else None
                ),
                "detail": row.detail,
                "observed_at": row.observed_at.isoformat(),
            }
            for row in limit_rows
            if not active_limit_profiles or row.profile_id in active_limit_profiles
        ]

        pending_assistant = list(
            await session.scalars(
                select(TransactionalOutbox)
                .where(
                    TransactionalOutbox.destination == "assistant",
                    TransactionalOutbox.status == DeliveryStatus.PENDING,
                )
                .order_by(TransactionalOutbox.available_at.asc())
                .limit(50)
            )
        )
        reminders = []
        watches = []
        for row in pending_assistant:
            key = row.idempotency_key or ""
            if key.startswith("assistant:remind:"):
                reminders.append(
                    {
                        "id": str(row.id),
                        "at": row.available_at.isoformat(),
                        "text": str(row.payload.get("text") or "")[:300],
                    }
                )
            elif key.startswith("assistant:watch:"):
                watches.append(
                    {
                        "id": str(row.id),
                        "watch_id": row.payload.get("watch_id"),
                        "next_check_at": row.available_at.isoformat(),
                        "topic": row.payload.get("topic"),
                        "condition": row.payload.get("condition"),
                    }
                )

    from vuzol.leadership.overrides import describe_available_targets

    return {
        "project_count": len(project_ids),
        "projects": projects_out,
        "limits": limits_out,
        "reminders": reminders,
        "watches": watches,
        "execution_targets": describe_available_targets(
            application.runtime.settings.execution.nodes,
            application.runtime.registries.profiles.items(),
        ),
    }


async def get_project_history(
    application: ProjectApplication,
    access: ProjectAccess,
    project_id: str,
    *,
    limit_goals: int = 10,
    limit_turns: int = 25,
) -> dict[str, Any]:
    application.resolve_project(access, project_id)
    n_goals = max(1, min(limit_goals, 30))
    n_turns = max(1, min(limit_turns, 60))

    async with application.factory() as session:
        session_id = await application._resolve_session_id(session, access, project_id)
        goals_query = select(ManagedGoal).where(
            ManagedGoal.project_id == project_id,
            ManagedGoal.owner_user_id == access.user_id,
        )
        if session_id is not None:
            goals_query = goals_query.where(ManagedGoal.discussion_session_id == session_id)
        goals = list(
            await session.scalars(
                goals_query.order_by(ManagedGoal.created_at.desc()).limit(n_goals)
            )
        )

        turns_out: list[dict[str, Any]] = []
        decisions_out: list[dict[str, Any]] = []
        active_session_id = session_id
        if active_session_id is None and access.all_projects:
            active_session_id = await session.scalar(
                select(ProjectDiscussionSession.id)
                .where(
                    ProjectDiscussionSession.project_id == project_id,
                    ProjectDiscussionSession.status == DiscussionSessionStatus.ACTIVE,
                )
                .order_by(ProjectDiscussionSession.created_at.desc())
                .limit(1)
            )
        if active_session_id is not None:
            turns = list(
                await session.scalars(
                    select(ConversationTurn)
                    .where(ConversationTurn.session_id == active_session_id)
                    .order_by(ConversationTurn.ordinal.desc())
                    .limit(n_turns)
                )
            )
            turns.reverse()
            turns_out = [
                {
                    "ordinal": turn.ordinal,
                    "role": turn.role.value,
                    "source": turn.source.value,
                    "content": turn.content[:2000],
                    "created_at": turn.created_at.isoformat(),
                }
                for turn in turns
            ]
            decisions = list(
                await session.scalars(
                    select(AcceptedDecision)
                    .where(
                        AcceptedDecision.session_id == active_session_id,
                        AcceptedDecision.status == AcceptedDecisionStatus.ACTIVE,
                    )
                    .order_by(AcceptedDecision.created_at.desc())
                    .limit(20)
                )
            )
            decisions_out = [
                {
                    "key": item.key,
                    "statement": item.statement,
                    "created_at": item.created_at.isoformat(),
                }
                for item in decisions
            ]

        queued = await queue_view(session, project_id)

    return {
        "project_id": project_id,
        "goals": [
            {
                "goal_id": str(g.id),
                "lifecycle": g.lifecycle,
                "waiting_reason": g.waiting_reason,
                "request": g.original_request[:1000],
                "scope": g.scope_text[:1000],
                "integration_branch": g.integration_branch,
                "owner_accepted": bool(g.constraints.get("owner_acceptance")),
                "auto_approve_plan": bool(g.constraints.get("auto_approve_plan")),
                "created_at": g.created_at.isoformat(),
                "updated_at": g.updated_at.isoformat(),
            }
            for g in goals
        ],
        "recent_turns": turns_out,
        "decisions": decisions_out,
        "queue": queued,
    }


async def list_assistant_notes(
    application: ProjectApplication,
    access: ProjectAccess,
    *,
    query: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    if access.user_id not in application.runtime.settings.allowed_user_ids:
        raise PermissionError("principal_not_available")
    n = max(1, min(limit, 50))
    async with application.factory() as session:
        stmt = select(InboxItem).where(
            InboxItem.owner_user_id == access.user_id,
            InboxItem.removed_at.is_(None),
        )
        cleaned = (query or "").strip()
        if cleaned:
            pattern = f"%{cleaned}%"
            stmt = stmt.where(
                or_(
                    InboxItem.title.ilike(pattern),
                    InboxItem.summary.ilike(pattern),
                    InboxItem.kind.ilike(pattern),
                )
            )
        items = list(await session.scalars(stmt.order_by(InboxItem.created_at.desc()).limit(n)))
        notes_out = [
            {
                "id": str(item.id),
                "kind": item.kind,
                "title": item.title,
                "summary": item.summary[:1500],
                "tags": item.tags,
                "url": item.fields.get("url") if isinstance(item.fields, dict) else None,
                "source": item.fields.get("source") if isinstance(item.fields, dict) else None,
                "event_start": item.event_start.isoformat() if item.event_start else None,
                "created_at": item.created_at.isoformat(),
            }
            for item in items
        ]

        recent_assistant: list[dict[str, Any]] = []
        if not cleaned:
            entries = list(
                await session.scalars(
                    select(AssistantEntry).order_by(AssistantEntry.created_at.desc()).limit(10)
                )
            )
            entries.reverse()
            recent_assistant = [
                {
                    "id": str(entry.id),
                    "role": entry.role,
                    "body": entry.body[:1000],
                    "created_at": entry.created_at.isoformat(),
                }
                for entry in entries
            ]

    return {
        "query": cleaned or None,
        "notes": notes_out,
        "recent_assistant_entries": recent_assistant,
    }


async def create_assistant_note(
    application: ProjectApplication,
    access: ProjectAccess,
    *,
    title: str,
    summary: str,
    kind: str = "note",
    tags: list[str] | None = None,
    url: str | None = None,
    source_name: str = "MCP",
) -> dict[str, Any]:
    if access.user_id not in application.runtime.settings.allowed_user_ids:
        raise PermissionError("principal_not_available")
    if not access.allow_submit:
        raise PermissionError("submission_not_allowed")
    clean_title = title.strip()[:300]
    clean_summary = summary.strip()[:10_000]
    if not clean_title:
        raise ValueError("title_required")
    clean_tags = [t.strip()[:50] for t in (tags or []) if t.strip()][:20]
    fields: dict[str, Any] = {"source": f"mcp:{source_name}"}
    if url and url.strip():
        fields["url"] = url.strip()[:500]

    todo = is_todo(clean_title, clean_tags)
    async with application.factory.begin() as session:
        if todo:
            double = await open_duplicate(session, access.user_id, clean_title)
            if double is not None:
                raise ValueError(f"todo_already_open: {double.title}")
        kinds = set(await session.scalars(select(InboxCategory.slug)))
        chosen_kind = kind if kind in kinds else "note"
        if chosen_kind not in kinds:
            await session.execute(
                postgres_insert(InboxCategory)
                .values(
                    slug="note",
                    name="Заметки",
                    emoji="📝",
                    description="Заметки и сохранённые мысли",
                    created_by="seed",
                )
                .on_conflict_do_nothing(index_elements=["slug"])
            )
            chosen_kind = "note"
        item = InboxItem(
            id=uuid.uuid4(),
            owner_user_id=access.user_id,
            chat_id=access.user_id,
            kind=chosen_kind,
            title=clean_title,
            summary=clean_summary,
            tags=clean_tags,
            fields=fields,
            todo_state="open" if todo else None,
        )
        session.add(item)
        await session.flush()
        return {
            "id": str(item.id),
            "kind": item.kind,
            "title": item.title,
            "tags": item.tags,
        }


async def queue_create_project(
    application: ProjectApplication,
    access: ProjectAccess,
    *,
    project_id: str,
    name: str,
    description: str,
    first_request: str | None = None,
    source_name: str = "MCP",
) -> dict[str, Any]:
    from vuzol.assistant.ingress import schedule
    from vuzol.assistant.schemas import NewProject
    from vuzol.config import RegistryError

    if access.user_id not in application.runtime.settings.allowed_user_ids:
        raise PermissionError("principal_not_available")
    if not access.allow_submit:
        raise PermissionError("submission_not_allowed")
    spec = NewProject(
        project_id=project_id.strip(),
        name=" ".join(name.split()),
        description=description.strip(),
        first_request=first_request.strip() if first_request and first_request.strip() else None,
    )
    try:
        application.runtime.registries.projects.get(spec.project_id)
    except (LookupError, RegistryError):
        pass
    else:
        raise ValueError("project_already_exists")

    entry_id = uuid.uuid5(uuid.NAMESPACE_URL, f"vuzol:mcp:create-project:{spec.project_id}")
    async with application.factory.begin() as session:
        await schedule(
            session,
            operation="mcp_create_project",
            key=f"mcp:create-project:{spec.project_id}",
            payload={
                "entry_id": str(entry_id),
                "project_id": spec.project_id,
                "name": spec.name,
                "description": spec.description,
                "first_request": spec.first_request,
                "user_id": access.user_id,
                "source_name": source_name,
            },
        )
    return {
        "status": "queued",
        "entry_id": str(entry_id),
        "project_id": spec.project_id,
        "name": spec.name,
        "message": (
            "Project creation queued via assistant; Telegram topic and repo will be "
            "provisioned shortly."
        ),
    }
