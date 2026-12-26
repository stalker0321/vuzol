"""Lead commands for long jobs that run on their own (``vuzol.execution.detached_runs``)."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.config.settings import ComputeSettings, ExecutionNode
from vuzol.discussion.domain import DomainError
from vuzol.execution.detached_runs import (
    ACTIVE_STATES,
    LOCAL_NODE,
    container_name,
    enqueue_card,
    progress_path,
    recent_runs,
    request_cancel,
    resumable,
)
from vuzol.execution.git import GitError
from vuzol.leadership.overrides import resolve_node_selector
from vuzol.leadership.persistence import ManagedGoal
from vuzol.storage.models import DetachedRun, PlanRevision, PlanRevisionItem, WorkPackage
from vuzol.storage.types import PlanRevisionState, TaskStatus

COMMAND_CHARS = 8_000
MAX_DURATION_SECONDS = 7 * 24 * 3600
# Requests to the model, retries included.
DEFAULT_MAX_REQUESTS = 5_000
MAX_REQUESTS = 50_000


class _Payload(BaseModel):
    model_config = ConfigDict(extra="forbid")


class LaunchRequest(_Payload):
    # Shown to the owner on the run's card.
    title: str = Field(min_length=1, max_length=120)
    # Arguments, not a shell line: nothing here is interpreted before the program sees it.
    command: list[str] = Field(min_length=1, max_length=64)

    @field_validator("title")
    @classmethod
    def one_line(cls, value: str) -> str:
        value = " ".join(value.replace("\0", "").split())
        if not value:
            raise ValueError("title is empty")
        return value

    @field_validator("command")
    @classmethod
    def runnable(cls, value: list[str]) -> list[str]:
        if not value[0].strip() or value[0].startswith("-"):
            raise ValueError("command names no program")
        if any("\0" in part for part in value) or sum(map(len, value)) > COMMAND_CHARS:
            raise ValueError("command is not executable")
        return value


class StartDetachedRunPayload(LaunchRequest):
    node: str = Field(default=LOCAL_NODE, min_length=1, max_length=60)
    # Longer than the slowest single step between two progress writes.
    stall_timeout_seconds: int = Field(default=1800, ge=60, le=24 * 3600)
    max_duration_seconds: int = Field(default=24 * 3600, ge=60, le=MAX_DURATION_SECONDS)
    # Model access through the run's own proxy: the profile an approved plan item names.
    batch_profile: str | None = Field(default=None, min_length=1, max_length=100)
    max_requests: int | None = Field(default=None, ge=1, le=MAX_REQUESTS)

    @model_validator(mode="after")
    def requests_need_a_model(self) -> StartDetachedRunPayload:
        if self.max_requests is not None and self.batch_profile is None:
            raise ValueError("max_requests needs batch_profile")
        return self


class DetachedRunPayload(_Payload):
    run_id: str = Field(pattern=r"^[0-9a-f-]{36}$")


async def start_run(
    session: AsyncSession,
    goal: ManagedGoal,
    payload: dict[str, Any],
    *,
    repository: Path | None,
    nodes: Sequence[ExecutionNode],
) -> DetachedRun:
    """Queue a new run of the integration branch's current code. The poller starts it."""
    try:
        request = StartDetachedRunPayload.model_validate(payload)
    except ValidationError as error:
        raise DomainError("detached_run_invalid") from error
    try:
        node = resolve_node_selector(request.node, nodes) or LOCAL_NODE
    except ValueError as error:
        raise DomainError("detached_run_node_unknown") from error
    await _require_approved_batch(session, goal, request.batch_profile)
    run = new_run(
        goal,
        title=request.title,
        command=request.command,
        node=node,
        commit=await _commit(repository, goal),
        stall_timeout_seconds=request.stall_timeout_seconds,
        max_duration_seconds=request.max_duration_seconds,
    )
    if request.batch_profile is not None:
        run.batch_profile = request.batch_profile
        run.max_requests = request.max_requests or DEFAULT_MAX_REQUESTS
    return await _queue(session, run)


async def resume_run(
    session: AsyncSession,
    goal: ManagedGoal,
    payload: dict[str, Any],
    *,
    repository: Path | None,
    nodes: Sequence[ExecutionNode],
) -> DetachedRun:
    """Queue a continuation from the checkpoint the ended run declared itself.

    It runs the current code: a run that failed on a bug continues with the fix.
    """
    previous = await scoped_run(session, goal, payload)
    if previous.compute_target is not None:
        # A continuation would be billed without the owner's word.
        raise DomainError("detached_run_not_resumable")
    if previous.state in ACTIVE_STATES:
        raise DomainError("detached_run_active")
    if not resumable(previous):
        raise DomainError("detached_run_not_resumable")
    if previous.node != LOCAL_NODE and previous.node not in {node.id for node in nodes}:
        raise DomainError("detached_run_node_unknown")
    # The plan may have changed since; the continuation gets a request cap of its own.
    await _require_approved_batch(session, goal, previous.batch_profile)
    run = new_run(
        goal,
        title=previous.title,
        command=previous.command,
        node=previous.node,
        commit=await _commit(repository, goal),
        stall_timeout_seconds=previous.stall_timeout_seconds,
        max_duration_seconds=previous.max_duration_seconds,
    )
    run.resumed_from_id = previous.id
    run.batch_profile, run.max_requests = previous.batch_profile, previous.max_requests
    run.checkpoint_path = previous.checkpoint_path
    run.done_count = run.base_count = run.error_base_done = previous.done_count
    run.total_count = previous.total_count
    run.error_count = run.error_base_count = previous.error_count
    run.last_milestone_percent = previous.last_milestone_percent
    return await _queue(session, run)


async def cancel_run(
    session: AsyncSession, goal: ManagedGoal, payload: dict[str, Any], *, actor: str
) -> DetachedRun:
    run = await scoped_run(session, goal, payload)
    if run.state not in ACTIVE_STATES:
        raise DomainError("detached_run_finished")
    # Already being stopped is what the caller wants, not an error.
    await request_cancel(session, run, actor=actor)
    return run


async def runs_context(
    session: AsyncSession,
    project_id: str,
    nodes: Sequence[ExecutionNode],
    compute: ComputeSettings | None = None,
    goal: ManagedGoal | None = None,
) -> dict[str, Any]:
    """The project's runs for a lead turn, including those another goal left behind."""
    from vuzol.leadership.compute_jobs import compute_context

    external = compute_context(compute)
    batch = await approved_batch_profiles(session, goal) if goal is not None else set()
    return {
        "nodes": [LOCAL_NODE, *(node.id for node in nodes)],
        **({"compute": external} if external is not None else {}),
        **({"batch_profiles": sorted(batch)} if batch else {}),
        "runs": await recent_runs(session, project_id, limit=4),
    }


def new_run(
    goal: ManagedGoal,
    *,
    title: str,
    command: list[str],
    node: str,
    commit: str | None,
    stall_timeout_seconds: int,
    max_duration_seconds: int,
) -> DetachedRun:
    if goal.source_chat_id is None or goal.source_thread_id is None:
        # Without a topic there is no card, and so no way for the owner to stop it.
        raise DomainError("detached_run_topic_missing")
    run_id = uuid.uuid4()
    return DetachedRun(
        id=run_id,
        project_id=goal.project_id,
        goal_id=goal.id,
        owner_user_id=goal.owner_user_id,
        chat_id=goal.source_chat_id,
        thread_id=goal.source_thread_id,
        title=title,
        command=list(command),
        node=node,
        container_name=container_name(run_id),
        progress_path=progress_path(run_id),
        code_commit=commit,
        state="queued",
        stall_timeout_seconds=stall_timeout_seconds,
        max_duration_seconds=max_duration_seconds,
        done_count=0,
        base_count=0,
        error_count=0,
        error_base_done=0,
        error_base_count=0,
        last_milestone_percent=0,
        batch_requests=0,
        batch_input_tokens=0,
        batch_output_tokens=0,
        batch_unmetered=0,
        card_revision=0,
    )


async def approved_batch_profiles(session: AsyncSession, goal: ManagedGoal) -> set[str]:
    """Batch profiles of the unfinished items of the plan as the owner approved it."""
    from vuzol.telegram.work_package_projections import item_statuses

    if goal.current_package_id is None:
        return set()
    revision = await session.scalar(
        select(PlanRevision)
        .join(WorkPackage, WorkPackage.approved_revision_id == PlanRevision.id)
        .where(
            WorkPackage.id == goal.current_package_id,
            WorkPackage.head_revision_id == PlanRevision.id,
            PlanRevision.state == PlanRevisionState.APPROVED,
        )
    )
    if revision is None:
        return set()
    named = {
        item.get("ordinal"): item["batch_profile"]
        for item in revision.immutable_body.get("items", [])
        if isinstance(item, dict) and isinstance(item.get("batch_profile"), str)
    }
    if not named:
        return set()
    statuses = await item_statuses(session, goal.current_package_id)
    rows = await session.execute(
        select(PlanRevisionItem.ordinal, PlanRevisionItem.item_id).where(
            PlanRevisionItem.plan_revision_id == revision.id
        )
    )
    return {
        named[ordinal]
        for ordinal, item_id in rows
        if ordinal in named
        and statuses.get(item_id) not in {TaskStatus.COMPLETED, TaskStatus.CANCELLED}
    }


async def _require_approved_batch(
    session: AsyncSession, goal: ManagedGoal, profile: str | None
) -> None:
    """Paid model calls need the owner's word: the plan they approved names this profile."""
    if profile is not None and profile not in await approved_batch_profiles(session, goal):
        raise DomainError("detached_run_batch_not_approved")


async def _commit(repository: Path | None, goal: ManagedGoal) -> str:
    # The response contract imports this module's payloads, and planning imports the contract.
    from vuzol.leadership.planning import source_commit

    try:
        return await source_commit(repository, goal)
    except (GitError, OSError) as error:
        raise DomainError("source_repository_unavailable") from error


async def _queue(session: AsyncSession, run: DetachedRun) -> DetachedRun:
    """The partial unique index is the guard: one active writer per project."""
    try:
        async with session.begin_nested():
            session.add(run)
            await session.flush()
    except IntegrityError as error:
        raise DomainError("detached_run_active") from error
    await enqueue_card(session, run)
    return run


async def scoped_run(
    session: AsyncSession, goal: ManagedGoal, payload: dict[str, Any]
) -> DetachedRun:
    """A run of this project and owner; another goal of the project may have started it."""
    try:
        run_id = uuid.UUID(DetachedRunPayload.model_validate(payload).run_id)
    except (ValidationError, ValueError) as error:
        raise DomainError("detached_run_invalid") from error
    run = await session.scalar(
        select(DetachedRun)
        .where(
            DetachedRun.id == run_id,
            DetachedRun.project_id == goal.project_id,
            DetachedRun.owner_user_id == goal.owner_user_id,
        )
        .with_for_update()
    )
    if run is None:
        raise DomainError("detached_run_not_found")
    return run
