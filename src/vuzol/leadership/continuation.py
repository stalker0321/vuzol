"""One durable next turn when an accepted decision leaves no executing package."""

from __future__ import annotations

import hashlib
import re

from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.execution.detached_runs import goal_has_active_run
from vuzol.leadership.persistence import ManagedGoal
from vuzol.leadership.service import request_owner_recovery
from vuzol.leadership.wakeups import continuation_wakeup_key, enqueue_goal_wakeup
from vuzol.ops.github_publisher import GITHUB_PUBLISH_DESTINATION
from vuzol.storage.models import (
    Event,
    MaterializationLink,
    Run,
    Step,
    Task,
    TransactionalOutbox,
    WorkPackage,
)
from vuzol.storage.types import (
    DeliveryStatus,
    StepStatus,
    TaskStatus,
    WorkPackagePauseReason,
    WorkPackageStatus,
)

REPEATED_BLOCK = "repeated_block"
# Sizes, counters and ids differ between attempts that fail for the same reason.
_VARYING = re.compile(r"\b[0-9a-f]{8,}\b|\d+", re.IGNORECASE)
_REMEMBERED_REASONS = 20


async def stop_repeated_block(session: AsyncSession, goal: ManagedGoal, task: Task) -> bool:
    """Hand a plan item blocked twice for one reason to the owner instead of the lead.

    Caller holds the goal lock and has let the package observe the task. Live 2026-12-22:
    one item was refused seven times in 33 minutes for the same oversized diff.
    """
    package = (
        await session.get(WorkPackage, goal.current_package_id) if goal.current_package_id else None
    )
    if (
        task.status is not TaskStatus.BLOCKED
        or package is None
        or package.status is not WorkPackageStatus.PAUSED
        or package.pause_reason is not WorkPackagePauseReason.ITEM_BLOCKED
        or package.last_failure_task_id != task.id
    ):
        return False
    item_id = await session.scalar(
        select(MaterializationLink.work_item_draft_id).where(MaterializationLink.task_id == task.id)
    )
    step = await session.scalar(
        select(Step)
        .join(Run, Run.id == Step.run_id)
        .where(Run.task_id == task.id, Step.status == StepStatus.BLOCKED)
        .order_by(Step.updated_at.desc(), Step.ordinal.desc())
        .limit(1)
    )
    if item_id is None or step is None or not (step.failure_category or step.failure_summary):
        return False
    summary = _VARYING.sub("#", " ".join((step.failure_summary or "").split()))
    reason = hashlib.sha256(
        "\n".join((step.step_type, step.failure_category or "", summary)).encode()
    ).hexdigest()[:16]
    # As below, a new scope or an owner's answer is new information and starts over.
    subject = {
        "item_id": str(item_id),
        "scope_revision": goal.scope_revision,
        "owner_answer_version": (goal.constraints.get("owner_answer") or {}).get("version"),
    }
    previous = goal.constraints.get("item_blocks") or {}
    seen: list[list[str]] = previous["seen"] if previous.get("subject") == subject else []
    # A repeated lead call brings the same block again; only a new one counts.
    occurrence = f"{task.id}:{task.version}"
    if [reason, occurrence] in seen:
        return False
    repeated = any(known == reason for known, _ in seen)
    goal.constraints = {
        **goal.constraints,
        "item_blocks": {
            "subject": subject,
            "seen": [*seen, [reason, occurrence]][-_REMEMBERED_REASONS:],
        },
    }
    if not repeated:
        return False
    await _stop(session, goal, REPEATED_BLOCK)
    return True


async def _stop(session: AsyncSession, goal: ManagedGoal, reason: str) -> None:
    previous = goal.lifecycle
    goal.lifecycle = "waiting"
    goal.waiting_reason = reason
    goal.version += 1
    goal.fence_epoch += 1
    goal.lease_owner = None
    goal.lease_until = None
    await request_owner_recovery(session, goal, reason)
    session.add(
        Event(
            entity_type="managed_goal",
            entity_id=goal.id,
            event_type="managed_goal.continuation_blocked",
            actor_type="system",
            previous_state=previous,
            new_state="waiting",
            payload={"reason": reason, "version": goal.version},
        )
    )


async def continue_if_idle(
    session: AsyncSession, goal: ManagedGoal, *, repeat_limit: int, count_pending: bool = False
) -> None:
    """Caller holds the goal lock; ack and continuation commit or roll back together."""
    if goal.lifecycle != "active" or goal.wakeup_condition is not None:
        return
    if await goal_has_active_run(session, goal.id):
        # Its milestones and its end bring the next turns; none are needed in between.
        return
    package = (
        await session.get(WorkPackage, goal.current_package_id) if goal.current_package_id else None
    )
    if (
        package is not None
        and package.managed_goal_id == goal.id
        and package.status is WorkPackageStatus.RUNNING
    ):
        from vuzol.leadership.tasks import task_turn_ready

        if not await task_turn_ready(session, package):
            return
    from vuzol.leadership.tasks import proof_underway

    if await proof_underway(session, goal):
        # The owner's button and the end of the operation bring the next turn.
        return
    publishing = await session.scalar(
        select(TransactionalOutbox.id)
        .where(
            TransactionalOutbox.destination == GITHUB_PUBLISH_DESTINATION,
            # Push and CI rows link to the remote or request; the goal is in the payload.
            or_(
                TransactionalOutbox.linked_entity_id == goal.id,
                TransactionalOutbox.payload["goal_id"].as_string() == str(goal.id),
            ),
            TransactionalOutbox.status.in_((DeliveryStatus.PENDING, DeliveryStatus.LEASED)),
        )
        .limit(1)
    )
    if publishing is not None:
        return
    outstanding = await session.scalar(
        select(TransactionalOutbox.id)
        .where(
            TransactionalOutbox.destination == "project_lead",
            TransactionalOutbox.linked_entity_id == goal.id,
            TransactionalOutbox.status.in_((DeliveryStatus.PENDING, DeliveryStatus.LEASED)),
        )
        .limit(1)
    )
    if outstanding is not None and not count_pending:
        return
    key = continuation_wakeup_key(goal.id, goal.version)
    existing = await session.scalar(
        select(TransactionalOutbox.id).where(
            TransactionalOutbox.destination == "project_lead",
            TransactionalOutbox.idempotency_key == key,
        )
    )
    answer = goal.constraints.get("owner_answer") or {}
    progress = {
        "scope_revision": goal.scope_revision,
        "package_id": str(package.id) if package else None,
        "running_revision_id": str(package.running_revision_id) if package else None,
        "cursor_ordinal": package.cursor_ordinal if package else None,
        "head": package.integration_head_commit if package else None,
        "owner_answer_version": answer.get("version"),
    }
    previous = goal.constraints.get("continuation") or {}
    count = previous.get("count", 0) + 1 if previous.get("progress") == progress else 1
    goal.constraints = {**goal.constraints, "continuation": {"progress": progress, "count": count}}
    # Changing wording does not buy another unbounded inference loop. Only new
    # result/scope/owner information resets the consecutive no-job-turn budget.
    if existing is not None or count > repeat_limit:
        await _stop(session, goal, "continuation_without_progress")
        return
    if outstanding is not None:
        return
    await enqueue_goal_wakeup(
        session,
        goal_id=goal.id,
        idempotency_key=key,
        package_id=goal.current_package_id,
        kind="continuation",
    )
