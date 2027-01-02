"""Deterministic approved-plan to canonical-Task sequencing."""

from __future__ import annotations

import hashlib
import uuid
from dataclasses import dataclass

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config import Capability, Settings
from vuzol.discussion.domain import (
    DomainError,
    PackageControlAction,
    WorkPackageEvent,
    control_transition_target,
    require_generation,
)
from vuzol.interpretation.domain import (
    TASK_DRAFT_SCHEMA_VERSION,
    SuggestedComplexity,
    TaskAction,
    TaskDraft,
    TaskOperation,
    TaskType,
)
from vuzol.leadership.persistence import GoalDelegation
from vuzol.leadership.rules import delegation_is_expired
from vuzol.storage.leasing import (
    claim_outbox_item,
    complete_outbox_item,
    dead_letter_outbox_item,
)
from vuzol.storage.models import (
    Interpretation,
    MaterializationLink,
    PlanRevision,
    PlanRevisionItem,
    ProjectDiscussionSession,
    Run,
    Step,
    Task,
    TransactionalOutbox,
    WorkItemDraft,
    WorkPackage,
)
from vuzol.storage.types import (
    EstimatedComplexity,
    PlanRevisionState,
    StepStatus,
    TaskStatus,
    WorkKind,
    WorkPackageStatus,
)
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.workflows.compiler import EXECUTION_CONTRACT_VERSION

MATERIALIZER_PROFILE = "work_package_materializer"
MATERIALIZER_MODEL = "deterministic"
MATERIALIZER_PROMPT_VERSION = "work-package-materializer-v1"
# Fresh attempts the lead may give one failed item of one plan revision.
MAX_LEAD_ITEM_RETRIES = 2


@dataclass(frozen=True, slots=True)
class SequenceResult:
    package_id: uuid.UUID
    status_generation: int
    task_id: uuid.UUID | None
    ordinal: int | None
    completed: bool = False
    terminal_kind: str | None = None


def _same_plan_item(left: PlanRevisionItem, right: PlanRevisionItem) -> bool:
    """Carry-forward equality via the unified D1 item contract hash."""

    from vuzol.discussion.domain import item_contract_hash_of

    return item_contract_hash_of(left) == item_contract_hash_of(right)


async def first_unfinished_ordinal(
    session: AsyncSession, package_id: uuid.UUID, revision: PlanRevision
) -> int:
    """Carry an unchanged, completed prefix across plan revisions."""

    current_items = tuple(
        (
            await session.scalars(
                select(PlanRevisionItem)
                .where(
                    PlanRevisionItem.work_package_id == package_id,
                    PlanRevisionItem.plan_revision_id == revision.id,
                )
                .order_by(PlanRevisionItem.ordinal)
            )
        ).all()
    )
    for item in current_items:
        completed_predecessors = tuple(
            (
                await session.scalars(
                    select(PlanRevisionItem)
                    .join(
                        MaterializationLink,
                        MaterializationLink.plan_revision_item_id == PlanRevisionItem.id,
                    )
                    .join(Task, Task.id == MaterializationLink.task_id)
                    .where(
                        MaterializationLink.work_package_id == package_id,
                        MaterializationLink.plan_revision_id != revision.id,
                        MaterializationLink.work_item_draft_id == item.item_id,
                        Task.status == TaskStatus.COMPLETED,
                    )
                )
            ).all()
        )
        if not any(_same_plan_item(item, previous) for previous in completed_predecessors):
            return item.ordinal
    return len(current_items) + 1


async def check_item_dependencies(
    session: AsyncSession, package_id: uuid.UUID, item: PlanRevisionItem
) -> None:
    for local_id in item.dependencies:
        dependency = await session.scalar(
            select(PlanRevisionItem)
            .join(WorkItemDraft, WorkItemDraft.id == PlanRevisionItem.item_id)
            .where(
                PlanRevisionItem.plan_revision_id == item.plan_revision_id,
                WorkItemDraft.local_id == local_id,
            )
        )
        if dependency is None:
            raise DomainError("dependencies_unfinished")
        completed = await session.scalars(
            select(PlanRevisionItem)
            .join(
                MaterializationLink,
                MaterializationLink.plan_revision_item_id == PlanRevisionItem.id,
            )
            .join(Task, Task.id == MaterializationLink.task_id)
            .where(
                MaterializationLink.work_package_id == package_id,
                MaterializationLink.work_item_draft_id == dependency.item_id,
                Task.status == TaskStatus.COMPLETED,
            )
        )
        if not any(
            _same_plan_item(dependency, previous) for previous in completed
        ) and not await item_was_skipped(session, package_id, dependency.item_id):
            raise DomainError("dependencies_unfinished")


async def item_was_skipped(
    session: AsyncSession, package_id: uuid.UUID, work_item_draft_id: uuid.UUID
) -> bool:
    """The owner skipped this item: work depending on it may go ahead."""
    from vuzol.storage.models import Event

    skipped = await session.scalar(
        select(Event.id)
        .where(
            Event.entity_type == "work_package",
            Event.entity_id == package_id,
            Event.event_type == WorkPackageEvent.PACKAGE_ITEM_SKIPPED.value,
            Event.payload["work_item_draft_id"].as_string() == str(work_item_draft_id),
        )
        .limit(1)
    )
    return skipped is not None


async def lead_retryable_task(session: AsyncSession, package: object) -> Task | None:
    """The failed task the lead may replace with a fresh attempt at the same approved item.

    Live: a task failed in seconds, the paused package refused start_task as
    package_still_live, and the goal waited on a package that would never move.
    """
    from vuzol.storage.models import Event, WorkPackage
    from vuzol.storage.types import WorkPackagePauseReason

    assert isinstance(package, WorkPackage)
    if (
        package.status is not WorkPackageStatus.PAUSED
        or package.pause_reason is not WorkPackagePauseReason.ITEM_FAILED
        or package.last_failure_task_id is None
        or package.cursor_ordinal is None
        or package.running_revision_id is None
        or package.running_revision_id != package.head_revision_id
        or package.running_revision_id != package.approved_revision_id
    ):
        return None
    link = await session.scalar(
        select(MaterializationLink.id).where(
            MaterializationLink.work_package_id == package.id,
            MaterializationLink.plan_revision_id == package.running_revision_id,
            MaterializationLink.ordinal == package.cursor_ordinal,
            MaterializationLink.task_id == package.last_failure_task_id,
        )
    )
    task = await session.get(Task, package.last_failure_task_id)
    # A cancelled task also pauses as ITEM_FAILED; stopping it was somebody's decision.
    if link is None or task is None or task.status is not TaskStatus.FAILED:
        return None
    retries = await session.scalar(
        select(func.count())
        .select_from(Event)
        .where(
            Event.entity_type == "work_package",
            Event.entity_id == package.id,
            Event.event_type == WorkPackageEvent.PACKAGE_RETRIED.value,
            Event.actor_type == "agent",
            Event.payload["revision_id"].as_string() == str(package.running_revision_id),
            Event.payload["ordinal"].as_integer() == package.cursor_ordinal,
        )
    )
    return task if (retries or 0) < MAX_LEAD_ITEM_RETRIES else None


class WorkPackageSequencer:
    """Transaction-owned, one-ahead sequencer; it never invokes a model."""

    def __init__(self, uow: UnitOfWork) -> None:
        self._uow = uow

    async def _lock_managed_goal(self, package_id: uuid.UUID) -> None:
        from vuzol.leadership.persistence import ManagedGoal
        from vuzol.storage.models import WorkPackage

        assert self._uow.session is not None
        goal_id = await self._uow.session.scalar(
            select(WorkPackage.managed_goal_id).where(WorkPackage.id == package_id)
        )
        if goal_id is not None:
            await self._uow.session.get(ManagedGoal, goal_id, with_for_update=True)

    async def start(
        self,
        *,
        package_id: uuid.UUID,
        revision_number: int,
        h8: str,
        expected_status_generation: int,
        user_id: int,
        actor_type: str = "user",
        actor_id: str | None = None,
        delegation_id: uuid.UUID | None = None,
        accountable_owner_user_id: int | None = None,
    ) -> SequenceResult:
        await self._lock_managed_goal(package_id)
        package = await self._uow.work_packages.get_package(package_id, for_update=True)
        require_generation(package.version, expected_status_generation)
        control_transition_target(package.status, PackageControlAction.START)
        revision = await self._fenced_approved_revision(
            package_id, revision_number=revision_number, h8=h8
        )
        if package.approved_revision_id != revision.id or package.head_revision_id != revision.id:
            raise DomainError("approval_binding_mismatch")

        assert self._uow.session is not None
        if package.managed_goal_id is not None:
            from vuzol.discussion.service import WorkPackageService
            from vuzol.leadership.persistence import ManagedGoal

            goal = await self._uow.session.get(ManagedGoal, package.managed_goal_id)
            assert goal is not None
            WorkPackageService._require_managed_revision(goal, package, revision)
            if actor_type != "agent" or goal.lifecycle != "active":
                raise DomainError("lead_dispatch_required")
        previous = package.status
        package.status = WorkPackageStatus.RUNNING
        package.running_revision_id = revision.id
        package.cursor_ordinal = await first_unfinished_ordinal(
            self._uow.session, package.id, revision
        )
        package.pause_reason = None
        package.last_failure_task_id = None
        package.version += 1
        package.start_generation = package.version
        # D0 admission: pin the executable contract on first start only.
        # Restart/resume of an already pinned package must never silently
        # re-pin (no downgrade of active workflows to legacy).
        if getattr(package, "execution_contract_version", None) is None:
            package.execution_contract_version = EXECUTION_CONTRACT_VERSION
        if actor_type == "user":
            start_payload: dict[str, object] = {
                "revision_id": str(revision.id),
                "start_generation": package.start_generation,
                "started_by_user_id": user_id,
            }
        else:
            start_payload = {
                "revision_id": str(revision.id),
                "start_generation": package.start_generation,
                "started_by_actor_type": actor_type,
                "started_by_actor_id": actor_id,
                "accountable_owner_user_id": accountable_owner_user_id,
                "delegation_id": None if delegation_id is None else str(delegation_id),
            }
        await self._uow.events.append(
            entity_type="work_package",
            entity_id=package.id,
            event_type=WorkPackageEvent.PACKAGE_STARTED.value,
            actor_type=actor_type,
            previous_state=previous.value,
            new_state=package.status.value,
            payload=start_payload,
        )
        return await self._materialize_current(package, revision)

    async def observe_terminal(self, *, task_id: uuid.UUID) -> SequenceResult | None:
        """Consume terminal evidence once; duplicate observations are harmless."""

        assert self._uow.session is not None
        package_id = await self._uow.session.scalar(
            select(MaterializationLink.work_package_id).where(
                MaterializationLink.task_id == task_id
            )
        )
        if package_id is not None:
            await self._lock_managed_goal(package_id)
        link = await self._uow.session.scalar(
            select(MaterializationLink)
            .where(MaterializationLink.task_id == task_id)
            .with_for_update()
        )
        if link is None:
            return None
        package = await self._uow.work_packages.get_package(link.work_package_id, for_update=True)
        task = await self._uow.session.get(Task, task_id)
        if task is None:
            raise DomainError("materialized_task_missing")
        if task.status not in {
            TaskStatus.COMPLETED,
            TaskStatus.FAILED,
            TaskStatus.BLOCKED,
            TaskStatus.QUOTA_EXHAUSTED,
            TaskStatus.CANCELLED,
        }:
            raise DomainError("task_not_terminal")
        if (
            package.status is not WorkPackageStatus.RUNNING
            or package.running_revision_id != link.plan_revision_id
            or package.cursor_ordinal != link.ordinal
        ):
            return SequenceResult(
                package.id,
                package.version,
                task.id,
                link.ordinal,
                package.status is WorkPackageStatus.COMPLETED,
            )
        revision = await self._uow.work_packages.get_revision(link.plan_revision_id)
        if task.status in {
            TaskStatus.FAILED,
            TaskStatus.BLOCKED,
            TaskStatus.QUOTA_EXHAUSTED,
            TaskStatus.CANCELLED,
        }:
            package.status = WorkPackageStatus.PAUSED
            from vuzol.storage.types import WorkPackagePauseReason

            package.pause_reason = (
                WorkPackagePauseReason.ITEM_BLOCKED
                if task.status in {TaskStatus.BLOCKED, TaskStatus.QUOTA_EXHAUSTED}
                else WorkPackagePauseReason.ITEM_FAILED
            )
            package.last_failure_task_id = task.id
            package.version += 1
            await self._uow.events.append(
                entity_type="work_package",
                entity_id=package.id,
                event_type=WorkPackageEvent.PACKAGE_PAUSED.value,
                actor_type="system",
                previous_state=WorkPackageStatus.RUNNING.value,
                new_state=WorkPackageStatus.PAUSED.value,
                payload={
                    "ordinal": link.ordinal,
                    "failure_task_id": str(task.id),
                    "reason": package.pause_reason.value,
                },
            )
            await self._projection(package.id, package.version, "terminal_pause")
            await self._task_projection(task, package.version, "terminal_pause")
            kind = (
                "blocked"
                if task.status in {TaskStatus.BLOCKED, TaskStatus.QUOTA_EXHAUSTED}
                else "failed"
            )
            return SequenceResult(
                package.id, package.version, task.id, link.ordinal, terminal_kind=kind
            )

        package.cursor_ordinal = link.ordinal + 1
        package.version += 1
        if package.managed_goal_id is not None:
            remaining = await self._uow.session.scalar(
                select(PlanRevisionItem.id).where(
                    PlanRevisionItem.plan_revision_id == revision.id,
                    PlanRevisionItem.ordinal == package.cursor_ordinal,
                )
            )
            if remaining is not None:
                await self._projection(package.id, package.version, "item_finished")
                return SequenceResult(package.id, package.version, None, package.cursor_ordinal)
        return await self._materialize_current(package, revision)

    async def skip_current(
        self, *, package_id: uuid.UUID, actor_type: str, actor_id: str | None
    ) -> SequenceResult:
        """Owner decision: leave the current item undone and move the cursor past it.

        A still-live task of that item is cancelled first. The lead starts the next
        item itself; skipping the last one completes the package.
        """
        from vuzol.storage.types import USER_TERMINAL_TASK_STATUSES
        from vuzol.workflows.controls import cancel_task

        assert self._uow.session is not None
        await self._lock_managed_goal(package_id)
        package = await self._uow.work_packages.get_package(package_id, for_update=True)
        if (
            package.status not in {WorkPackageStatus.RUNNING, WorkPackageStatus.PAUSED}
            or package.cursor_ordinal is None
            or package.running_revision_id is None
        ):
            raise DomainError("nothing_to_skip")
        revision = await self._uow.work_packages.get_revision(package.running_revision_id)
        ordinal = package.cursor_ordinal
        item = await self._uow.session.scalar(
            select(PlanRevisionItem).where(
                PlanRevisionItem.plan_revision_id == revision.id,
                PlanRevisionItem.ordinal == ordinal,
            )
        )
        if item is None:
            raise DomainError("nothing_to_skip")
        link = await self._uow.session.scalar(
            select(MaterializationLink).where(
                MaterializationLink.work_package_id == package.id,
                MaterializationLink.plan_revision_id == revision.id,
                MaterializationLink.ordinal == ordinal,
            )
        )
        task = await self._uow.session.get(Task, link.task_id) if link is not None else None
        if task is not None and task.status not in USER_TERMINAL_TASK_STATUSES:
            await cancel_task(self._uow.session, task.id, actor_id=actor_id)
        previous = package.status
        package.cursor_ordinal = ordinal + 1
        package.status = WorkPackageStatus.RUNNING
        package.pause_reason = None
        package.last_failure_task_id = None
        package.version += 1
        await self._uow.events.append(
            entity_type="work_package",
            entity_id=package.id,
            event_type=WorkPackageEvent.PACKAGE_ITEM_SKIPPED.value,
            actor_type=actor_type,
            previous_state=previous.value,
            new_state=WorkPackageStatus.RUNNING.value,
            payload={
                "revision_id": str(revision.id),
                "ordinal": ordinal,
                "work_item_draft_id": str(item.item_id),
                "task_id": None if task is None else str(task.id),
                "requested_by": actor_id,
            },
        )
        following = await self._uow.session.scalar(
            select(PlanRevisionItem.id).where(
                PlanRevisionItem.plan_revision_id == revision.id,
                PlanRevisionItem.ordinal == package.cursor_ordinal,
            )
        )
        if following is not None:
            await self._projection(package.id, package.version, "item_skipped")
            return SequenceResult(package.id, package.version, None, package.cursor_ordinal)
        return await self._materialize_current(package, revision)

    async def materialize_running(self, *, package_id: uuid.UUID) -> SequenceResult:
        """Materialize the fenced cursor after an explicit skip/recovery transition."""

        await self._lock_managed_goal(package_id)
        package = await self._uow.work_packages.get_package(package_id, for_update=True)
        if package.status is not WorkPackageStatus.RUNNING:
            raise DomainError("invalid_transition")
        if package.running_revision_id is None:
            raise DomainError("running_revision_missing")
        revision = await self._uow.work_packages.get_revision(package.running_revision_id)
        if revision.id != package.head_revision_id or revision.id != package.approved_revision_id:
            raise DomainError("stale_revision")
        return await self._materialize_current(package, revision)

    async def retry_failed_item(
        self,
        *,
        package_id: uuid.UUID,
        revision_number: int,
        h8: str,
        expected_status_generation: int,
        user_id: int,
    ) -> SequenceResult:
        """Materialize a fresh Task while retaining the failed attempt as evidence."""

        from vuzol.storage.types import WorkPackagePauseReason
        from vuzol.workflows.retry_policy import failed_item_is_rematerializable

        assert self._uow.session is not None
        await self._lock_managed_goal(package_id)
        package = await self._uow.work_packages.get_package(package_id, for_update=True)
        require_generation(package.version, expected_status_generation)
        revision = await self._fenced_approved_revision(
            package_id, revision_number=revision_number, h8=h8
        )
        if (
            package.status is not WorkPackageStatus.PAUSED
            or package.pause_reason is not WorkPackagePauseReason.ITEM_FAILED
            or package.cursor_ordinal is None
            or package.last_failure_task_id is None
            or package.running_revision_id != revision.id
        ):
            raise DomainError("item_not_safely_retryable")
        fixed_run = await self._uow.session.scalar(
            select(Run.id).where(
                Run.task_id == package.last_failure_task_id,
                Run.execution_contract_version == "execution-contract.v2",
            )
        )
        if fixed_run is not None:
            raise DomainError("lead_revision_required")
        failed_step = await self._uow.session.scalar(
            select(Step)
            .join(Run, Run.id == Step.run_id)
            .where(
                Run.task_id == package.last_failure_task_id,
                Step.status == StepStatus.FAILED,
            )
            .order_by(Step.ordinal.desc())
            .limit(1)
        )
        if failed_step is None or not failed_item_is_rematerializable(failed_step):
            raise DomainError("item_not_safely_retryable")
        return await self._rematerialize_failed(
            package, revision, user_id=user_id, actor_type="user"
        )

    async def restart_failed_item(
        self, *, package_id: uuid.UUID, user_id: int, actor_id: str
    ) -> SequenceResult:
        """The lead's start_task on a failed item: a fresh Task under the same approval.

        The caller has already refused blocking unknown effects and a busy project.
        """
        assert self._uow.session is not None
        await self._lock_managed_goal(package_id)
        package = await self._uow.work_packages.get_package(package_id, for_update=True)
        if await lead_retryable_task(self._uow.session, package) is None:
            raise DomainError("item_not_safely_retryable")
        assert package.running_revision_id is not None
        revision = await self._uow.work_packages.get_revision(package.running_revision_id)
        return await self._rematerialize_failed(
            package, revision, user_id=user_id, actor_type="agent", actor_id=actor_id
        )

    async def _rematerialize_failed(
        self,
        package: object,
        revision: PlanRevision,
        *,
        user_id: int,
        actor_type: str,
        actor_id: str | None = None,
    ) -> SequenceResult:
        from vuzol.storage.models import WorkPackage

        assert isinstance(package, WorkPackage)
        assert self._uow.session is not None
        link = await self._uow.session.scalar(
            select(MaterializationLink)
            .where(
                MaterializationLink.work_package_id == package.id,
                MaterializationLink.plan_revision_id == revision.id,
                MaterializationLink.ordinal == package.cursor_ordinal,
                MaterializationLink.task_id == package.last_failure_task_id,
            )
            .with_for_update()
        )
        if link is None:
            raise DomainError("failure_context_missing")
        item = await self._uow.session.scalar(
            select(PlanRevisionItem).where(PlanRevisionItem.id == link.plan_revision_item_id)
        )
        discussion = await self._uow.session.get(ProjectDiscussionSession, package.session_id)
        if item is None or discussion is None:
            raise DomainError("failure_context_missing")
        draft = _task_draft(package.project_id, item)
        original = _original_text(item)
        assert self._uow.session is not None
        source_turn_id = await _resolve_materialization_source_turn(
            self._uow.session,
            session_id=package.session_id,
            revision_body=getattr(revision, "immutable_body", {}),
            ordinal=link.ordinal,
        )
        task_record = await self._uow.tasks.create(
            user_id=user_id,
            chat_id=discussion.chat_id,
            thread_id=discussion.message_thread_id,
            project_id=package.project_id,
            original_text=original,
            task_type=draft.task_type.value,
            task_draft=draft.model_dump(mode="json"),
            source_turn_id=source_turn_id,
        )
        task = await self._uow.session.get(Task, task_record.id, with_for_update=True)
        assert task is not None
        if package.managed_goal_id is not None:
            from vuzol.leadership.tasks import spec_digest

            task.spec_revision = spec_digest(task.task_draft)
        task.status = TaskStatus.INTERPRETED
        task.interpreter_profile = MATERIALIZER_PROFILE
        task.prompt_version = MATERIALIZER_PROMPT_VERSION
        task.draft_schema_version = TASK_DRAFT_SCHEMA_VERSION
        task.version += 1
        interpretation = Interpretation(
            task_id=task.id,
            original_input_hash=hashlib.sha256(original.encode()).hexdigest(),
            transcript=None,
            task_draft=draft.model_dump(mode="json"),
            profile_id=MATERIALIZER_PROFILE,
            model=MATERIALIZER_MODEL,
            prompt_version=MATERIALIZER_PROMPT_VERSION,
            schema_version=TASK_DRAFT_SCHEMA_VERSION,
        )
        self._uow.session.add(interpretation)
        await self._uow.session.flush()
        previous_task_id = link.task_id
        link.task_id = task.id
        link.materialized_at = func.now()
        package.status = WorkPackageStatus.RUNNING
        package.pause_reason = None
        package.last_failure_task_id = None
        package.version += 1
        await self._uow.outbox.enqueue(
            destination="workflow_dispatch",
            operation_type="dispatch_interpretation",
            entity_type="interpretation",
            entity_id=interpretation.id,
            idempotency_key=f"workflow:dispatch:{interpretation.id}",
            payload={
                "task_id": str(task.id),
                "work_package_id": str(package.id),
                "ordinal": link.ordinal,
            },
        )
        await self._uow.events.append(
            entity_type="work_package",
            entity_id=package.id,
            event_type=WorkPackageEvent.PACKAGE_RETRIED.value,
            actor_type=actor_type,
            previous_state=WorkPackageStatus.PAUSED.value,
            new_state=WorkPackageStatus.RUNNING.value,
            payload={
                "revision_id": str(revision.id),
                **({} if actor_id is None else {"requested_by": actor_id}),
                "ordinal": link.ordinal,
                "previous_task_id": str(previous_task_id),
                "task_id": str(task.id),
                "requested_by_user_id": user_id,
            },
        )
        await self._projection(package.id, package.version, "failed_item_retry")
        return SequenceResult(package.id, package.version, task.id, link.ordinal)

    async def _materialize_current(self, package: object, revision: PlanRevision) -> SequenceResult:
        from vuzol.storage.models import WorkPackage

        assert isinstance(package, WorkPackage)
        assert self._uow.session is not None
        if package.managed_goal_id is not None:
            from vuzol.leadership.persistence import ManagedGoal

            goal = await self._uow.session.get(ManagedGoal, package.managed_goal_id)
            if goal is not None and goal.constraints.get("pending_amendment"):
                return SequenceResult(
                    package.id,
                    package.version,
                    None,
                    package.cursor_ordinal,
                    terminal_kind="blocked",
                )
        ordinal = package.cursor_ordinal
        if ordinal is None:
            raise DomainError("cursor_missing")
        item = await self._uow.session.scalar(
            select(PlanRevisionItem).where(
                PlanRevisionItem.plan_revision_id == revision.id,
                PlanRevisionItem.work_package_id == package.id,
                PlanRevisionItem.ordinal == ordinal,
            )
        )
        if item is None:
            package.status = WorkPackageStatus.COMPLETED
            package.cursor_ordinal = None
            package.pause_reason = None
            package.last_failure_task_id = None
            package.version += 1
            discussion = await self._uow.session.get(
                ProjectDiscussionSession, package.session_id, with_for_update=True
            )
            if discussion is not None and discussion.active_work_package_id == package.id:
                discussion.active_work_package_id = None
            await self._uow.events.append(
                entity_type="work_package",
                entity_id=package.id,
                event_type=WorkPackageEvent.PACKAGE_COMPLETED.value,
                actor_type="system",
                previous_state=WorkPackageStatus.RUNNING.value,
                new_state=WorkPackageStatus.COMPLETED.value,
                payload={"revision_id": str(revision.id)},
            )
            await self._projection(package.id, package.version, "completed")
            return SequenceResult(
                package.id,
                package.version,
                None,
                None,
                completed=True,
                terminal_kind="completed",
            )

        existing = await self._uow.session.scalar(
            select(MaterializationLink).where(
                MaterializationLink.work_package_id == package.id,
                MaterializationLink.plan_revision_id == revision.id,
                MaterializationLink.ordinal == ordinal,
            )
        )
        if existing is not None:
            return SequenceResult(package.id, package.version, existing.task_id, ordinal)

        await check_item_dependencies(self._uow.session, package.id, item)

        discussion = await self._uow.session.get(ProjectDiscussionSession, package.session_id)
        if discussion is None:
            raise DomainError("discussion_session_missing")
        accountable_user_id = revision.approved_by_user_id
        if accountable_user_id is None:
            from datetime import UTC, datetime

            if revision.approved_by_delegation_id is None:
                raise DomainError("approval_provenance_missing")
            delegation = await self._uow.session.get(
                GoalDelegation, revision.approved_by_delegation_id
            )
            if (
                delegation is None
                or delegation.revoked_at is not None
                or delegation_is_expired(delegation.expires_at, now=datetime.now(UTC))
            ):
                raise DomainError("approval_provenance_missing")
            accountable_user_id = delegation.owner_user_id
        draft = _task_draft(package.project_id, item)
        original = _original_text(item)
        assert self._uow.session is not None
        if ordinal is None:
            source_turn_id = None
        else:
            source_turn_id = await _resolve_materialization_source_turn(
                self._uow.session,
                session_id=package.session_id,
                revision_body=getattr(revision, "immutable_body", {}),
                ordinal=ordinal,
            )
        task_record = await self._uow.tasks.create(
            user_id=accountable_user_id,
            chat_id=discussion.chat_id,
            thread_id=discussion.message_thread_id,
            project_id=package.project_id,
            original_text=original,
            task_type=draft.task_type.value,
            task_draft=draft.model_dump(mode="json"),
            source_turn_id=source_turn_id,
        )
        task = await self._uow.session.get(Task, task_record.id, with_for_update=True)
        assert task is not None
        if package.managed_goal_id is not None:
            from vuzol.leadership.tasks import spec_digest

            task.spec_revision = spec_digest(task.task_draft)
        task.status = TaskStatus.INTERPRETED
        task.interpreter_profile = MATERIALIZER_PROFILE
        task.prompt_version = MATERIALIZER_PROMPT_VERSION
        task.draft_schema_version = TASK_DRAFT_SCHEMA_VERSION
        task.version += 1
        interpretation = Interpretation(
            task_id=task.id,
            original_input_hash=hashlib.sha256(original.encode()).hexdigest(),
            transcript=None,
            task_draft=draft.model_dump(mode="json"),
            profile_id=MATERIALIZER_PROFILE,
            model=MATERIALIZER_MODEL,
            prompt_version=MATERIALIZER_PROMPT_VERSION,
            schema_version=TASK_DRAFT_SCHEMA_VERSION,
        )
        self._uow.session.add(interpretation)
        await self._uow.session.flush()
        await self._uow.work_packages.add_materialization(
            MaterializationLink(
                work_package_id=package.id,
                plan_revision_id=revision.id,
                work_item_draft_id=item.item_id,
                plan_revision_item_id=item.id,
                task_id=task.id,
                ordinal=ordinal,
            )
        )
        await self._uow.outbox.enqueue(
            destination="workflow_dispatch",
            operation_type="dispatch_interpretation",
            entity_type="interpretation",
            entity_id=interpretation.id,
            idempotency_key=f"workflow:dispatch:{interpretation.id}",
            payload={
                "task_id": str(task.id),
                "work_package_id": str(package.id),
                "ordinal": ordinal,
            },
        )
        await self._uow.events.append(
            entity_type="work_package",
            entity_id=package.id,
            event_type=WorkPackageEvent.PACKAGE_ITEM_MATERIALIZED.value,
            actor_type="system",
            payload={"revision_id": str(revision.id), "ordinal": ordinal, "task_id": str(task.id)},
        )
        await self._projection(package.id, package.version, "materialized")
        return SequenceResult(package.id, package.version, task.id, ordinal)

    async def _fenced_approved_revision(
        self, package_id: uuid.UUID, *, revision_number: int, h8: str
    ) -> PlanRevision:
        try:
            revision = await self._uow.work_packages.get_fenced_revision(
                package_id=package_id, revision_number=revision_number, h8=h8
            )
        except LookupError as exc:
            raise DomainError("stale_revision") from exc
        if revision.state is not PlanRevisionState.APPROVED:
            raise DomainError("approval_binding_mismatch")
        return revision

    async def _projection(self, package_id: uuid.UUID, generation: int, reason: str) -> None:
        assert self._uow.session is not None
        package = await self._uow.session.get(WorkPackage, package_id)
        led = package is not None and package.managed_goal_id is not None
        if reason == "terminal_pause" or (reason == "completed" and not led):
            # Both need the owner: the card with its buttons moves where they look.
            # A lead's goal ends with its own card, so its finished plan is only edited.
            await self._uow.outbox.enqueue(
                destination="work_package_projection",
                operation_type="repost_plan",
                entity_type="work_package",
                entity_id=package_id,
                idempotency_key=f"wp:repost:{package_id}:{generation}:{reason}",
                payload={"package_id": str(package_id)},
            )
        await self._uow.outbox.enqueue(
            destination="work_package_projection",
            operation_type="render_status",
            entity_type="work_package",
            entity_id=package_id,
            idempotency_key=f"wp:projection:sequence:{package_id}:{generation}:{reason}",
            payload={"package_id": str(package_id)},
        )
        await self._uow.outbox.enqueue(
            destination="work_package_projection",
            operation_type="render_action" if reason == "completed" else "clear_action",
            entity_type="work_package",
            entity_id=package_id,
            idempotency_key=f"wp:action:{package_id}:{generation}:{reason}",
            payload={"package_id": str(package_id)},
        )

    async def _task_projection(self, task: Task, generation: int, reason: str) -> None:
        if task.source_chat_id is None or task.source_thread_id is None:
            return
        await self._uow.outbox.enqueue(
            destination="telegram",
            operation_type="send_message",
            entity_type="task",
            entity_id=task.id,
            idempotency_key=f"telegram:task-status:package:{task.id}:{generation}:{reason}",
            payload={
                "chat_id": task.source_chat_id,
                "message_thread_id": task.source_thread_id,
                "role": "intake_ack",
                "task_id": str(task.id),
            },
        )


async def _resolve_materialization_source_turn(
    session: AsyncSession,
    *,
    session_id: uuid.UUID,
    revision_body: object,
    ordinal: int,
) -> uuid.UUID | None:
    """System-stamped turn for a materialized task (D4 REDO).

    Reads the plan revision's ``immutable_body`` markers written at plan
    application. Legacy bodies without markers, malformed refs, and turns
    outside this discussion session fail closed to None — materialization
    never breaks on provenance. This closes the D1 follow-up on turn
    propagation for the package materialization path.
    """

    from vuzol.interpretation.provenance import extract_plan_item_source
    from vuzol.storage.attempts import validate_source_turn

    body = revision_body if isinstance(revision_body, dict) else {}
    turn_id, _ = extract_plan_item_source(body, ordinal)
    if turn_id is None:
        return None
    try:
        await validate_source_turn(session, turn_id, session_id=session_id)
    except ValueError:
        return None
    return turn_id


_MAX_CONSTRAINTS = 20  # TaskDraft.constraints


def _task_draft(project_id: str, item: PlanRevisionItem) -> TaskDraft:
    complexity = {
        EstimatedComplexity.SMALL: SuggestedComplexity.SMALL,
        EstimatedComplexity.MEDIUM: SuggestedComplexity.MEDIUM,
        EstimatedComplexity.LARGE: SuggestedComplexity.LARGE,
    }[item.estimated_complexity]
    work_kind = getattr(item, "work_kind", None)
    if work_kind is None or work_kind == "coding":
        return _coding_task_draft(project_id, item, complexity, WorkKind.CODE)
    if work_kind in set(WorkKind):
        return _coding_task_draft(project_id, item, complexity, WorkKind(work_kind))
    if work_kind in {"research", "scout"}:
        return _readonly_task_draft(project_id, item, complexity, work_kind=work_kind)
    raise DomainError("unsupported_work_kind")


def _coding_task_draft(
    project_id: str, item: PlanRevisionItem, complexity: SuggestedComplexity, kind: WorkKind
) -> TaskDraft:
    constraints: tuple[str, ...] = (
        f"Allowed scope: {item.allowed_scope}",
        *(f"Out of scope: {value}" for value in item.out_of_scope),
        *(f"Dependency: {value}" for value in item.dependencies),
        *(f"Trusted check: {value}" for value in item.trusted_checks),
    )
    if kind is not WorkKind.CODE and len(constraints) < _MAX_CONSTRAINTS:
        constraints = (*constraints, f"Work kind: {kind.value}")
    # The host already ran a server operation: its task only checks the record of it.
    capabilities = {Capability.REPOSITORY_READ}
    if kind is not WorkKind.OPS:
        capabilities |= {Capability.FILESYSTEM_WRITE, Capability.CODE_EDIT}
    return TaskDraft(
        action=TaskAction.CREATE_TASK,
        task_type=TaskType.CODING,
        operation=TaskOperation.MODIFY,
        project_id=project_id,
        goal=item.goal,
        task_summary=item.summary,
        requested_outcomes=(item.expected_outcome, *tuple(item.completion_criteria)),
        constraints=constraints,
        required_capabilities=frozenset(capabilities),
        suggested_complexity=complexity,
        suggested_risk=item.suggested_risk,
        needs_planning=False,
        needs_clarification=False,
        normalized_title=item.summary[:120],
    )


def _readonly_task_draft(
    project_id: str, item: PlanRevisionItem, complexity: SuggestedComplexity, *, work_kind: str
) -> TaskDraft:
    """Read-only draft for research/scout items (D3 W2, lead Q5).

    Never grants write caps: a research/scout item with a write effect
    intent is an explicit refusal, not a silent downgrade to read-only.
    Unknown capability names are refused the same way.
    """

    if item.effect_intent is not None and item.effect_intent != "read_only":
        raise DomainError("work_kind_effect_mismatch")
    capabilities = {Capability.REPOSITORY_READ}
    if item.capability is not None:
        try:
            capability = Capability(item.capability)
        except ValueError as error:
            raise DomainError("unknown_capability") from error
        if capability not in {Capability.REPOSITORY_READ, Capability.WEB_RESEARCH}:
            raise DomainError("work_kind_capability_mismatch")
        capabilities.add(capability)
    constraints = (
        f"Allowed scope: {item.allowed_scope}",
        *(f"Out of scope: {value}" for value in item.out_of_scope),
        *(f"Dependency: {value}" for value in item.dependencies),
        *(f"Trusted check: {value}" for value in item.trusted_checks),
        f"Work kind: {work_kind} (read-only)",
    )
    return TaskDraft(
        action=TaskAction.CREATE_TASK,
        task_type=TaskType.RESEARCH,
        operation=TaskOperation.INSPECT,
        project_id=project_id,
        goal=item.goal,
        task_summary=item.summary,
        requested_outcomes=(item.expected_outcome, *tuple(item.completion_criteria)),
        constraints=constraints,
        required_capabilities=frozenset(capabilities),
        suggested_complexity=complexity,
        suggested_risk=item.suggested_risk,
        needs_planning=False,
        needs_clarification=False,
        normalized_title=item.summary[:120],
    )


def _original_text(item: PlanRevisionItem) -> str:
    criteria = "\n".join(f"- {value}" for value in item.completion_criteria)
    return f"{item.summary}\n\n{item.goal}\n\nCompletion criteria:\n{criteria}"


class WorkPackageSequenceConsumer:
    """Durably consumes canonical Task terminal evidence."""

    def __init__(
        self,
        settings: Settings,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        owner: str,
        enabled: bool,
    ) -> None:
        self._settings = settings
        self._factory = session_factory
        self._owner = owner
        self._enabled = enabled

    async def process_one(self) -> bool:
        if not self._enabled:
            return False
        async with self._factory.begin() as session:
            token = await claim_outbox_item(
                session,
                owner=self._owner,
                lease_seconds=self._settings.workflow.lease_seconds,
                allowed_destinations=frozenset({"work_package_sequence"}),
            )
        if token is None:
            return False
        try:
            async with UnitOfWork(self._factory) as uow:
                assert uow.session is not None
                item = await uow.session.get(TransactionalOutbox, token.item_id)
                if (
                    item is None
                    or item.operation_type != "observe_task_terminal"
                    or item.linked_entity_type != "task"
                ):
                    raise ValueError("invalid_sequence_item")
                await WorkPackageSequencer(uow).observe_terminal(
                    task_id=item.linked_entity_id,
                )
                await complete_outbox_item(uow.session, token)
        except (DomainError, ValueError) as error:
            category = str(error)
            if category not in {
                "invalid_sequence_item",
                "materialized_task_missing",
                "task_not_terminal",
            }:
                raise
            async with self._factory.begin() as session:
                await dead_letter_outbox_item(
                    session,
                    token,
                    error_category=f"work_package_sequence_{category}",
                )
        return True
