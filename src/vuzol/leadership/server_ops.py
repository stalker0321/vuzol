"""Server operations the ``vuzol`` lead proposes; the owner's button decides each one."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.discussion.domain import DomainError
from vuzol.leadership.persistence import ManagedGoal
from vuzol.ops.server_ops import SERVER_OPS_PROJECT_ID, ServerOpError, validate_server_op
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
    # The policy already refuses other projects; the row must never exist for them.
    if goal.project_id != SERVER_OPS_PROJECT_ID:
        raise DomainError("system_project_only")
    if set(payload) - {"op_id", "params", "reason"}:
        raise DomainError("server_op_params_invalid")
    try:
        operation = validate_server_op(payload.get("op_id"), payload.get("params", {}))
    except ServerOpError as error:
        raise DomainError(error.code) from error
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


async def recent_server_ops(session: AsyncSession, project_id: str) -> list[dict[str, Any]]:
    """The latest operations with their results, so the lead can act on what it asked for."""
    rows = await session.scalars(
        select(ServerOpRequest)
        .where(ServerOpRequest.project_id == project_id)
        .order_by(ServerOpRequest.created_at.desc())
        .limit(_RECENT)
    )
    return [
        {
            "op_id": row.op_id,
            "params": row.params,
            "state": row.state,
            "created_at": row.created_at.isoformat(),
            **({"output": row.output[-_OUTPUT_CHARS:]} if row.output else {}),
        }
        for row in rows
    ]
