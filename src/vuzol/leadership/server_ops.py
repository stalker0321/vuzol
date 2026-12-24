"""Server operations a project lead proposes; the owner's button decides each one."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.discussion.domain import DomainError
from vuzol.leadership.persistence import ManagedGoal
from vuzol.leadership.wakeups import enqueue_goal_wakeup
from vuzol.ops.server_ops import ServerOpError, server_op_in_scope, validate_server_op
from vuzol.storage.models import ServerOpRequest
from vuzol.storage.unit_of_work import UnitOfWork

REASON_LIMIT = 500
_RECENT = 5
_OUTPUT_CHARS = 1500


async def propose_server_op(
    uow: UnitOfWork, goal: ManagedGoal, payload: dict[str, Any]
) -> ServerOpRequest:
    """Store one proposal and ask the owner about it. Nothing runs from here."""
    from vuzol.telegram.server_ops import enqueue_proposal_card

    session = uow.session
    assert session is not None
    if set(payload) - {"op_id", "params", "reason"}:
        raise DomainError("server_op_params_invalid")
    try:
        operation = validate_server_op(payload.get("op_id"), payload.get("params", {}))
    except ServerOpError as error:
        raise DomainError(error.code) from error
    # An operation on the Vuzol server itself must never get a row for another project.
    if not server_op_in_scope(goal.project_id, operation.op_id):
        raise DomainError("system_project_only")
    raw_reason = payload.get("reason")
    reason = raw_reason.strip() if isinstance(raw_reason, str) else ""
    if not reason or len(reason) > REASON_LIMIT:
        raise DomainError("server_op_reason_required")
    if goal.source_chat_id is None or goal.source_thread_id is None:
        raise DomainError("server_op_topic_missing")
    open_requests = list(
        await session.scalars(
            select(ServerOpRequest)
            .where(
                ServerOpRequest.project_id == goal.project_id,
                ServerOpRequest.op_id == operation.op_id,
                ServerOpRequest.state.in_(("proposed", "approved", "running")),
            )
            .with_for_update()
        )
    )
    same = [item for item in open_requests if item.params == operation.params]
    if any(item.state != "proposed" for item in same):
        raise DomainError("server_op_pending")
    for item in same:
        # One live card per operation: the older button stops working.
        item.state = "cancelled"
    request = ServerOpRequest(
        id=uuid.uuid4(),
        project_id=goal.project_id,
        goal_id=goal.id,
        owner_user_id=goal.owner_user_id,
        chat_id=goal.source_chat_id,
        thread_id=goal.source_thread_id,
        op_id=operation.op_id,
        params=operation.params,
        title=operation.title,
        reason=reason,
        state="proposed",
    )
    session.add(request)
    await session.flush()
    await enqueue_proposal_card(uow, request, operation)
    return request


async def has_open_server_op(session: AsyncSession, goal_id: uuid.UUID) -> bool:
    """An operation this goal asked for is still waiting for the owner or the server."""
    return (
        await session.scalar(
            select(ServerOpRequest.id)
            .where(
                ServerOpRequest.goal_id == goal_id,
                ServerOpRequest.state.in_(("proposed", "approved", "running")),
            )
            .limit(1)
        )
        is not None
    )


async def after_owner_cancel(
    factory: async_sessionmaker[AsyncSession], request_id: uuid.UUID
) -> None:
    """The owner refused an operation: nothing will finish and wake the goal that asked for it.

    A draft that asked for nothing else is closed, as an open one would take in the next,
    unrelated request. A goal at work gets a turn to go on without the operation.
    """
    from vuzol.leadership.actor import server_agent_principal
    from vuzol.leadership.commands import LeadCommand
    from vuzol.leadership.service import LeadershipCommandService

    async with factory() as session:
        request = await session.get(ServerOpRequest, request_id)
        goal = await session.get(ManagedGoal, request.goal_id) if request is not None else None
        if goal is not None and goal.lifecycle == "active":
            await enqueue_goal_wakeup(
                session,
                goal_id=goal.id,
                idempotency_key=f"lead:server-op-cancelled:{request_id}",
                package_id=goal.current_package_id,
                kind="continuation",
            )
            await session.commit()
            return
        if (
            goal is None
            or goal.lifecycle != "draft"
            or goal.current_package_id is not None
            or await has_open_server_op(session, goal.id)
        ):
            return
        command = LeadCommand(
            name="cancel_goal",
            project_id=goal.project_id,
            goal_id=goal.id,
            expected_version=goal.version,
            idempotency_key=f"lead:server-op-cancelled:{request_id}",
            payload={},
            reason="done_in_place",
        )
    await LeadershipCommandService(factory, enabled=True).apply_agent(
        server_agent_principal(command.project_id), "worker", command
    )


async def recent_server_ops(session: AsyncSession, project_id: str) -> list[dict[str, Any]]:
    """The latest operations with their results, so the lead can act on what it asked for."""
    rows = await session.scalars(
        select(ServerOpRequest)
        .where(ServerOpRequest.project_id == project_id)
        .order_by(ServerOpRequest.created_at.desc())
        .limit(_RECENT)
    )
    return [_op_view(row) for row in rows]


async def latest_node_ops(session: AsyncSession, project_id: str) -> dict[str, dict[str, Any]]:
    """The project's last finished operation on each connected node."""
    node = ServerOpRequest.params["node"].astext
    rows = await session.scalars(
        select(ServerOpRequest)
        .where(
            ServerOpRequest.project_id == project_id,
            ServerOpRequest.finished_at.is_not(None),
            node.is_not(None),
        )
        .distinct(node)
        .order_by(node, ServerOpRequest.finished_at.desc())
    )
    return {row.params["node"]: _op_view(row) for row in rows}


def _op_view(row: ServerOpRequest) -> dict[str, Any]:
    return {
        "id": str(row.id),
        "op_id": row.op_id,
        "params": row.params,
        "state": row.state,
        "created_at": row.created_at.isoformat(),
        **({"output": row.output[-_OUTPUT_CHARS:]} if row.output else {}),
    }
