"""Transactional workflow materialization, activation, and fenced outcome commits."""

import uuid
from collections.abc import Mapping
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.config.registries import ProfileRegistry
from vuzol.project_environment import current_environment, environment_hash
from vuzol.projects.model_matrix import (
    LEGACY_EXECUTOR_KEY,
    MATRIX_KEY,
    assignment_snapshot,
    live_assignments,
)
from vuzol.storage.errors import EntityNotFound, LeaseLost
from vuzol.storage.models import (
    Event,
    ProjectExecutorPreference,
    Run,
    Step,
    Task,
    Worktree,
)
from vuzol.storage.records import LeaseToken
from vuzol.storage.types import (
    IdempotencyClass,
    QueueClass,
    RetryClass,
    RunStatus,
    StepStatus,
    TaskStatus,
)
from vuzol.telegram.projections import (
    enqueue_task_status_projection,
    enqueue_terminal_task_projections,
)
from vuzol.workflows.domain import MaterializedWorkflow, OutcomeKind, StepOutcome
from vuzol.workflows.locking import lock_task_run_step
from vuzol.workflows.recovery_policy import (
    DEFAULT_RECOVERY_POLICY,
    FINGERPRINT_SCHEMA,
    QUOTA_CATEGORY,
    RecoveryAction,
    RecoveryPolicy,
    RecoveryState,
    append_fingerprint_history,
    decide_recovery,
    failure_fingerprint,
    fingerprint_components,
    quota_wait_count,
    recovery_attempt_summary,
)
from vuzol.workflows.result_approval import envelope_hash
from vuzol.workflows.transitions import transition_run, transition_step, transition_task


async def materialize_run(
    session: AsyncSession,
    *,
    task_id: uuid.UUID,
    workflow: MaterializedWorkflow,
    configuration_revision: str,
    policy_revision: str,
    prompt_revision: str | None,
    automatic_start: bool,
    budget_mode: str = "balanced",
    recovery_policy: RecoveryPolicy = DEFAULT_RECOVERY_POLICY,
    profiles: ProfileRegistry | None = None,
) -> Run:
    existing = await session.scalar(
        select(Run).where(Run.source_interpretation_id == workflow.interpretation_id)
    )
    if existing is not None:
        return existing
    task = await session.scalar(select(Task).where(Task.id == task_id).with_for_update())
    if task is None:
        raise EntityNotFound(f"task not found: {task_id}")
    if task.status is not TaskStatus.INTERPRETED:
        raise ValueError(f"task is not ready for a run: {task.status.value}")

    preference = (
        await session.get(ProjectExecutorPreference, task.project_id) if task.project_id else None
    )
    assignments = assignment_snapshot(preference.model_assignments or {}) if preference else {}
    if profiles is not None:
        assignments = live_assignments(assignments, profiles)
    selected_route: dict[str, Any] = {MATRIX_KEY: assignments}
    if preference is not None and preference.mode == "pin" and "executor" not in assignments:
        selected_route[LEGACY_EXECUTOR_KEY] = {
            "project_id": preference.project_id,
            "mode": preference.mode,
            "worker_key": preference.worker_key,
            "profile_id": preference.profile_id,
            "reasoning_effort": preference.reasoning_effort,
            "revision": preference.revision,
        }
    from vuzol.leadership.tasks import execution_binding

    binding = await execution_binding(session, task)
    if binding is not None:
        selected_route["managed_task"] = binding
        if isinstance(binding.get("step_override"), dict) and binding["step_override"]:
            selected_route["step_override"] = dict(binding["step_override"])
    from vuzol.workflows.compiler import EXECUTION_CONTRACT_VERSION

    fixed = workflow.workflow_type == "fixed_executor"
    if fixed:
        previous = await session.scalar(
            select(Run)
            .where(
                Run.task_id == task.id,
                Run.execution_contract_version == EXECUTION_CONTRACT_VERSION,
            )
            .order_by(Run.created_at)
            .limit(1)
        )
        selected_route["recovery_policy"] = (
            previous.selected_route["recovery_policy"] if previous else asdict(recovery_policy)
        )
    run = Run(
        task_id=task.id,
        source_interpretation_id=workflow.interpretation_id,
        workflow_type=workflow.workflow_type,
        workflow_version=workflow.version,
        status=RunStatus.CREATED,
        selected_route=selected_route,
        budget_mode=budget_mode,
        configuration_revision=configuration_revision,
        policy_revision=policy_revision,
        prompt_revision=prompt_revision,
        execution_contract_version=EXECUTION_CONTRACT_VERSION if fixed else "execution-contract.v1",
    )
    session.add(run)
    await session.flush()
    session.add(
        Event(
            entity_type="run",
            entity_id=run.id,
            event_type="run.created",
            actor_type="workflow_manager",
            new_state=RunStatus.CREATED.value,
            payload={
                "workflow_type": workflow.workflow_type,
                "workflow_version": workflow.version,
                "interpretation_id": str(workflow.interpretation_id),
            },
        )
    )
    for item in workflow.steps:
        step = Step(
            run_id=run.id,
            ordinal=item.ordinal,
            dependency_metadata={
                "template_key": item.key,
                "predecessor_ordinals": list(item.predecessor_ordinals),
            },
            step_type=item.step_type,
            queue_class=item.queue_class,
            status=item.status,
            required_capabilities=sorted(capability.value for capability in item.capabilities),
            payload=dict(item.payload or {}),
            result={"interpretation_id": str(workflow.interpretation_id)}
            if item.step_type == "interpret"
            else None,
            retry_class=item.retry_class,
            idempotency_class=item.idempotency_class,
            max_attempts=item.max_attempts,
            priority=item.priority,
            timeout_seconds=item.timeout_seconds,
        )
        session.add(step)
        await session.flush()
        session.add(
            Event(
                entity_type="step",
                entity_id=step.id,
                event_type="step.created",
                actor_type="workflow_manager",
                new_state=step.status.value,
                payload={"ordinal": step.ordinal, "step_type": step.step_type},
            )
        )
    task.version += 1
    session.add(
        Event(
            entity_type="task",
            entity_id=task.id,
            event_type="task.workflow_materialized",
            actor_type="workflow_manager",
            payload={"run_id": str(run.id), "workflow_type": workflow.workflow_type},
        )
    )
    if automatic_start:
        await start_run(session, run, task=task, actor_type="workflow_manager")
    await session.flush()
    return run


async def start_run(
    session: AsyncSession,
    run: Run,
    *,
    task: Task | None = None,
    actor_type: str,
    actor_id: str | None = None,
) -> None:
    if run.status is RunStatus.RUNNING:
        await _record_noop(session, run.id, "start", actor_type, actor_id)
        return
    if run.status is not RunStatus.CREATED:
        raise ValueError(f"run cannot start from {run.status.value}")
    if task is None:
        task = await session.scalar(select(Task).where(Task.id == run.task_id).with_for_update())
        assert task is not None
    await transition_run(session, run, RunStatus.RUNNING, actor_type=actor_type, actor_id=actor_id)
    run.started_at = func.now()
    await activate_ready_steps(session, run)
    target = derive_task_status(await _steps_for_run(session, run.id), run.status)
    if target is not task.status:
        await transition_task(session, task, target, actor_type=actor_type, actor_id=actor_id)


async def activate_ready_steps(session: AsyncSession, run: Run) -> tuple[Step, ...]:
    if run.status is not RunStatus.RUNNING:
        return ()
    steps = list(await _steps_for_run(session, run.id, for_update=True))
    by_ordinal = {step.ordinal: step for step in steps}
    activated: list[Step] = []
    for step in steps:
        if step.status is not StepStatus.PENDING:
            continue
        predecessors = _predecessors(step.dependency_metadata)
        if not all(by_ordinal[value].status is StepStatus.COMPLETED for value in predecessors):
            continue
        target = StepStatus.WAITING_APPROVAL if step.step_type == "approval" else StepStatus.QUEUED
        await transition_step(session, step, target, actor_type="workflow_manager")
        if target is StepStatus.WAITING_APPROVAL:
            from vuzol.workflows.result_approval import ensure_result_approval

            await ensure_result_approval(
                session,
                run=run,
                approval_step=step,
                steps_by_ordinal=by_ordinal,
            )
        activated.append(step)
    return tuple(activated)


async def commit_step_outcome(
    session: AsyncSession,
    token: LeaseToken,
    outcome: StepOutcome,
    *,
    retry_delay_seconds: float = 0,
    recovery_policy: RecoveryPolicy | None = None,
) -> None:
    policy = recovery_policy or DEFAULT_RECOVERY_POLICY
    locked = await lock_task_run_step(session, token.step.id)
    if locked is None:
        raise LeaseLost(f"step lease lost: {token.step.id}")
    _locked_task, run, step = locked
    if run.execution_contract_version == "execution-contract.v2":
        policy = RecoveryPolicy(**run.selected_route["recovery_policy"])
    if (
        step.lease_owner != token.owner
        or step.lease_generation != token.generation
        or step.status not in {StepStatus.LEASED, StepStatus.RUNNING}
    ):
        raise LeaseLost(f"step lease lost: {token.step.id}")
    if run.status in {RunStatus.CANCELLED, RunStatus.FAILED, RunStatus.COMPLETED}:
        raise LeaseLost(f"parent run is terminal: {run.id}")
    if run.status is RunStatus.PAUSED:
        # A paused run cannot authorize a late outcome, even for old persisted leases.
        raise LeaseLost(f"parent run is paused: {run.id}")
    if outcome.kind is not OutcomeKind.SUCCEEDED and outcome.result:
        partial = outcome.result.get("outputs_receipt")
        if partial is not None:
            # Files a failed attempt already delivered stay part of this step's work.
            step.payload = {**step.payload, "outputs_receipt": partial}
    if outcome.kind is OutcomeKind.SUCCEEDED:
        await transition_step(session, step, StepStatus.COMPLETED, actor_type="worker")
        step.result = outcome.result
        # A passing review used to live only on the mutable step result. The
        # acceptor reads durable history, so the same retention used for a
        # blocked verdict also keeps a passing criterion measurement.
        if (
            step.step_type == "review"
            and isinstance(outcome.result, dict)
            and outcome.result.get("verdict")
        ):
            from vuzol.storage.attempts import record_review_outcome

            await record_review_outcome(
                session,
                task_id=run.task_id,
                run_id=run.id,
                step_id=step.id,
                verdict=outcome.result,
            )
    elif outcome.kind is OutcomeKind.TRANSIENT_FAILURE:
        state, _components = await _build_recovery_state(session, run, step, outcome, policy)
        action = decide_recovery(state, policy)
        _emit_recovery_event(session, run, step, state, action)
        if action is RecoveryAction.WAIT:
            # Host/provider backpressure: retry later without burning an LLM
            # attempt, bounded by the backpressure wait cap (aging).
            await transition_step(session, step, StepStatus.QUEUED, actor_type="worker")
            step.available_at = func.now() + timedelta(seconds=retry_delay_seconds)
            if step.attempt_count > 0:
                step.attempt_count -= 1
            step.payload = {
                **step.payload,
                **(
                    {
                        "quota_waits": {
                            "epoch": _locked_task.budget_epoch,
                            "count": state.quota_wait_count + 1,
                        }
                    }
                    if outcome.category == QUOTA_CATEGORY
                    else {"backpressure_count": state.backpressure_count + 1}
                ),
            }
        elif action is RecoveryAction.RETRY:
            await transition_step(session, step, StepStatus.QUEUED, actor_type="worker")
            step.available_at = func.now() + timedelta(seconds=retry_delay_seconds)
        else:
            await _block_for_attention(session, run, step)
    elif outcome.kind is OutcomeKind.NEEDS_USER_INPUT:
        await transition_step(session, step, StepStatus.AWAITING_USER, actor_type="worker")
        await transition_run(session, run, RunStatus.AWAITING_USER, actor_type="worker")
    elif outcome.kind is OutcomeKind.NEEDS_APPROVAL:
        # Shared installation can settle between handler return and outcome
        # commit. Serialize with consumption so a waiter cannot miss its wakeup.
        shared_id = step.payload.get("capability_wait_approval_id")
        settled = False
        if isinstance(shared_id, str):
            from vuzol.storage.models import Approval
            from vuzol.storage.types import ApprovalStatus

            shared = await session.scalar(
                select(Approval).where(Approval.id == uuid.UUID(shared_id)).with_for_update()
            )
            settled = shared is not None and shared.status not in {
                ApprovalStatus.PENDING,
                ApprovalStatus.APPROVED,
            }
        if settled:
            await transition_step(session, step, StepStatus.QUEUED, actor_type="worker")
            if step.attempt_count > 0:
                step.attempt_count -= 1
        else:
            await transition_step(session, step, StepStatus.WAITING_APPROVAL, actor_type="worker")
    elif (
        outcome.kind is OutcomeKind.BLOCKED
        and outcome.category == "capability_preflight_required"
        and step.step_type == "ensure_dependencies"
        and not outcome.unknown_effects
    ):
        if await _schedule_capability_preflight(session, run, step, outcome):
            await transition_step(
                session, step, StepStatus.BLOCKED, actor_type="capability_inventory"
            )
            await activate_ready_steps(session, run)
        else:
            await _block_for_attention(session, run, step)
    elif outcome.kind is OutcomeKind.BLOCKED or outcome.unknown_effects:
        # D1 L3: a BLOCKED verdict is retained in review/outcome history
        # (separate from the mutable Step.result, which this branch
        # deliberately does not write). History is evidence retention only.
        if isinstance(outcome.result, dict) and outcome.result.get("verdict"):
            from vuzol.storage.attempts import record_review_outcome

            await record_review_outcome(
                session,
                task_id=run.task_id,
                run_id=run.id,
                step_id=step.id,
                verdict=outcome.result,
            )
        if not await _schedule_bounded_repair(session, run, step, outcome, policy):
            await _block_for_attention(session, run, step)
            step.unknown_effects = outcome.unknown_effects
    elif outcome.kind is OutcomeKind.CANCELLED:
        await transition_step(session, step, StepStatus.CANCELLED, actor_type="worker")
    else:
        await transition_step(session, step, StepStatus.FAILED, actor_type="worker")
        await transition_run(session, run, RunStatus.FAILED, actor_type="worker")
    if outcome.kind is not OutcomeKind.SUCCEEDED:
        step.failure_category = outcome.category
        step.failure_summary = outcome.summary
        if run.status in {RunStatus.BLOCKED, RunStatus.FAILED, RunStatus.CANCELLED}:
            run.failure_category = outcome.category
            run.failure_summary = outcome.summary
            if step.step_type == "ensure_capabilities":
                from vuzol.projects.capability_provisioning import abandon_capability_installation

                await abandon_capability_installation(session, step.id, reason="leader_unavailable")
    step.lease_owner = None
    step.lease_expires_at = None
    if step.status is StepStatus.COMPLETED:
        await _resume_after_validation_environment(session, run, step)
        await _resume_after_capability_preflight(session, run, step)
        await _resume_repaired_step(session, run, step)
        await _resume_review_after_validation(session, run, step)
        await activate_ready_steps(session, run)
        await finalize_if_complete(session, run)
    task = await session.scalar(select(Task).where(Task.id == run.task_id).with_for_update())
    assert task is not None
    if step.step_type == "review":
        from vuzol.workflows.lead_events import publish_review_event

        await publish_review_event(session, task, step)
    target = derive_task_status(await _steps_for_run(session, run.id), run.status)
    if target is not task.status:
        await transition_task(session, task, target, actor_type="workflow_manager")
        if task.task_type == "discussion_agent_internal":
            if target in {TaskStatus.FAILED, TaskStatus.BLOCKED, TaskStatus.QUOTA_EXHAUSTED}:
                await enqueue_terminal_task_projections(session, task, run)
        elif target is TaskStatus.WAITING_APPROVAL:
            # The project-topic card is the canonical decision surface. The global
            # project dashboard remains the cross-project attention inbox.
            await _enqueue_telegram_projection(session, task, run, role="intake_ack")
        elif target in {TaskStatus.COMPLETED, TaskStatus.FAILED, TaskStatus.BLOCKED}:
            await enqueue_terminal_task_projections(session, task, run)
        else:
            await _enqueue_telegram_projection(session, task, run)
    elif outcome.kind is OutcomeKind.SUCCEEDED:
        # A stage change is visible progress even when several consecutive
        # steps derive EXECUTING (or CONTEXT_PREPARED). Use the existing task
        # revision fence so stale delivery cannot replace a newer card.
        await record_task_progress(session, task, run, step, phase="completed")


async def record_task_progress(
    session: AsyncSession, task: Task, run: Run, step: Step, *, phase: str
) -> None:
    if task.task_type == "discussion_agent_internal":
        return
    task.version += 1
    session.add(
        Event(
            entity_type="task",
            entity_id=task.id,
            event_type="task.progress_updated",
            actor_type="workflow_manager",
            payload={"run_id": str(run.id), "step_id": str(step.id), "phase": phase},
        )
    )
    await _enqueue_telegram_projection(session, task, run)


async def _resume_after_capability_preflight(
    session: AsyncSession, run: Run, preflight: Step
) -> None:
    raw_target = preflight.payload.get("capability_for_step_id")
    if preflight.step_type != "ensure_capabilities" or not isinstance(raw_target, str):
        return
    target = await session.scalar(
        select(Step)
        .where(
            Step.id == uuid.UUID(raw_target),
            Step.run_id == run.id,
            Step.step_type == "ensure_dependencies",
            Step.status == StepStatus.BLOCKED,
        )
        .with_for_update()
    )
    if (
        target is None
        or target.failure_category != "capability_preflight_required"
        or target.payload.get("capability_preflight_step_id") != str(preflight.id)
    ):
        raise ValueError("completed capability preflight has no bound dependency waiter")
    await transition_step(session, target, StepStatus.QUEUED, actor_type="capability_inventory")
    if target.attempt_count > 0:
        target.attempt_count -= 1
    target.failure_category = None
    target.failure_summary = None


async def _resume_after_validation_environment(
    session: AsyncSession, run: Run, preparation: Step
) -> None:
    raw_target = preparation.payload.get("validation_environment_for_step_id")
    if preparation.step_type != "ensure_dependencies" or not isinstance(raw_target, str):
        return
    target = await session.scalar(
        select(Step)
        .where(
            Step.id == uuid.UUID(raw_target),
            Step.run_id == run.id,
            Step.step_type == "validate",
            Step.status == StepStatus.BLOCKED,
        )
        .with_for_update()
    )
    if target is None or target.payload.get("environment_recovery_step_id") != str(preparation.id):
        raise ValueError("environment preparation has no mutually bound validation waiter")
    await transition_step(session, target, StepStatus.QUEUED, actor_type="workflow_manager")
    if target.attempt_count >= target.max_attempts:
        target.max_attempts += 1
    # Original failure/evidence remain in history; the new independent attempt
    # must not carry the stale code-repair instruction into the reviewer.
    target.failure_category = None
    target.failure_summary = None


async def _schedule_capability_preflight(
    session: AsyncSession, run: Run, target: Step, outcome: StepOutcome
) -> bool:
    """Create the existing applier step atomically with the fenced outcome.

    A crash/cancellation cannot leave a separate privileged child orphaned.
    Nothing here grants install permission or runs a model/tool.
    """

    task = await session.get(Task, run.task_id)
    if task is None or task.project_id is None:
        return False
    environment = await current_environment(session, task.project_id)
    if (
        environment is None
        or outcome.result.get("environment_revision_id") != str(environment.id)
        or outcome.result.get("environment_hash") != environment.content_hash
    ):
        return False
    existing = await session.scalar(
        select(Step).where(
            Step.run_id == run.id,
            Step.step_type == "ensure_capabilities",
            Step.payload["capability_for_step_id"].astext == str(target.id),
        )
    )
    if existing is not None:
        return False
    ordinal = (
        int(
            await session.scalar(
                select(func.coalesce(func.max(Step.ordinal), 0)).where(Step.run_id == run.id)
            )
            or 0
        )
        + 1
    )
    preflight = Step(
        run_id=run.id,
        ordinal=ordinal,
        step_type="ensure_capabilities",
        queue_class=QueueClass.PRIVILEGED,
        status=StepStatus.PENDING,
        required_capabilities=["host_admin"],
        dependency_metadata={
            "template_key": "ensure_capabilities_after_code",
            "predecessor_ordinals": [],
        },
        payload={
            "capability_for_step_id": str(target.id),
            "environment_revision_id": str(environment.id),
        },
        retry_class=RetryClass.NEVER,
        idempotency_class=IdempotencyClass.UNKNOWN_EFFECTS_POSSIBLE,
        max_attempts=1,
        timeout_seconds=1800,
    )
    session.add(preflight)
    await session.flush()
    target.payload = {**target.payload, "capability_preflight_step_id": str(preflight.id)}
    session.add(
        Event(
            entity_type="run",
            entity_id=run.id,
            event_type="workflow.capability_preflight_scheduled",
            actor_type="capability_inventory",
            payload={
                "step_id": str(target.id),
                "preflight_step_id": str(preflight.id),
                "capabilities": outcome.result.get("capabilities", []),
            },
        )
    )
    return True


async def publish_step_started(session: AsyncSession, token: LeaseToken) -> None:
    """Project a fenced claim without fabricating a task-status transition."""
    step = await session.get(Step, token.step.id)
    if step is None:
        raise LeaseLost("started step is missing")
    run = await session.get(Run, step.run_id)
    if run is None:
        raise LeaseLost("started run is missing")
    task = await session.scalar(select(Task).where(Task.id == run.task_id).with_for_update())
    if task is None:
        raise LeaseLost("started task is missing")
    await record_task_progress(session, task, run, step, phase="started")


async def _schedule_bounded_repair(
    session: AsyncSession,
    run: Run,
    failed_step: Step,
    outcome: StepOutcome,
    policy: RecoveryPolicy = DEFAULT_RECOVERY_POLICY,
) -> bool:
    """Schedule a worker repair under the shared, fingerprinted recovery bounds."""

    if failed_step.step_type == "review" and failed_step.payload.get("review_only_recovery"):
        # This explicit operator recovery grants review, not source regeneration.
        return False
    task = await session.get(Task, run.task_id)
    if task is None:
        return False
    state, components = await _build_recovery_state(session, run, failed_step, outcome, policy)
    action = decide_recovery(state, policy)
    _emit_recovery_event(session, run, failed_step, state, action)
    if action is not RecoveryAction.REPAIR:
        return False
    repair_epoch = task.budget_epoch
    repair_count = state.repair_count
    worker = await session.scalar(
        select(Step)
        .where(
            Step.run_id == run.id,
            Step.step_type.in_(("execute_code", "execute_agent")),
            Step.status == StepStatus.COMPLETED,
        )
        .order_by(Step.ordinal.desc())
        .limit(1)
    )
    if worker is None:
        return False
    ordinal = (
        int(
            await session.scalar(
                select(func.coalesce(func.max(Step.ordinal), 0)).where(Step.run_id == run.id)
            )
            or 0
        )
        + 1
    )
    repair = Step(
        run_id=run.id,
        ordinal=ordinal,
        dependency_metadata={
            "template_key": "repair_code",
            "predecessor_ordinals": [],
            "repair_for_ordinal": failed_step.ordinal,
        },
        step_type=worker.step_type,
        queue_class=worker.queue_class,
        status=StepStatus.QUEUED,
        required_capabilities=list(worker.required_capabilities),
        payload={
            **(
                {"result_kind": worker.payload["result_kind"]}
                if "result_kind" in worker.payload
                else {}
            ),
            "repair_for_step_id": str(failed_step.id),
            "repair_attempt": repair_count + 1,
            "repair_epoch": repair_epoch,
            "repair_context": {
                "source": failed_step.step_type,
                "category": outcome.category,
                "summary": (outcome.summary or "")[:2_000],
                **await _pending_review_findings(session, run, failed_step),
                "validation_result": outcome.result,
                "failure_fingerprint": state.fingerprint,
            },
        },
        retry_class=worker.retry_class,
        idempotency_class=worker.idempotency_class,
        max_attempts=1,
        priority=worker.priority,
        timeout_seconds=worker.timeout_seconds,
    )
    session.add(repair)
    await session.flush()
    await transition_step(session, failed_step, StepStatus.BLOCKED, actor_type="workflow_manager")
    failed_step.failure_category = outcome.category
    failed_step.failure_summary = outcome.summary
    failed_step.result = outcome.result
    failed_step.unknown_effects = False
    failed_step.payload = {
        **failed_step.payload,
        "repair_count": repair_count + 1,
        "repair_epoch": repair_epoch,
        "repair_scheduled_step_id": str(repair.id),
        "failure_fingerprint": state.fingerprint,
        "failure_fingerprint_schema": FINGERPRINT_SCHEMA,
        "failure_fingerprint_components": components,
        "failure_fingerprint_history": append_fingerprint_history(
            failed_step.payload.get("failure_fingerprint_history"), state.fingerprint or ""
        ),
        "last_recovery_summary": recovery_attempt_summary(state, action),
    }
    session.add(
        Event(
            entity_type="run",
            entity_id=run.id,
            event_type="workflow.repair_scheduled",
            actor_type="workflow_manager",
            payload={
                "failed_step_id": str(failed_step.id),
                "repair_step_id": str(repair.id),
                "category": outcome.category,
                "repair_count": repair_count + 1,
                "repair_epoch": repair_epoch,
                "task_repair_count": state.task_repair_count + 1,
                "fingerprint": state.fingerprint,
            },
        )
    )
    return True


async def _pending_review_findings(
    session: AsyncSession, run: Run, failed_step: Step
) -> dict[str, Any]:
    """The review a failed re-validation was meant to satisfy.

    Live 2026-12-23: the second repair was told only that nothing changed, not what the
    reviewer had asked for.
    """
    raw = failed_step.payload.get("resume_after_validation_step_id")
    if not isinstance(raw, str):
        return {}
    try:
        review_id = uuid.UUID(raw)
    except ValueError:
        return {}
    review = await session.scalar(
        select(Step).where(Step.id == review_id, Step.run_id == run.id, Step.step_type == "review")
    )
    if review is None or not review.failure_summary:
        return {}
    return {"review_summary": review.failure_summary[:1_000]}


async def _resume_repaired_step(session: AsyncSession, run: Run, repair_step: Step) -> bool:
    raw_target = repair_step.payload.get("repair_for_step_id")
    if not isinstance(raw_target, str):
        return False
    try:
        target_id = uuid.UUID(raw_target)
    except ValueError:
        return False
    target = await session.scalar(
        select(Step).where(Step.id == target_id, Step.run_id == run.id).with_for_update()
    )
    if target is None or target.status is not StepStatus.BLOCKED:
        return False
    if target.step_type == "review":
        validation = await session.scalar(
            select(Step)
            .where(
                Step.run_id == run.id,
                Step.step_type == "validate",
                Step.status == StepStatus.COMPLETED,
            )
            .order_by(Step.ordinal.desc())
            .limit(1)
        )
        if validation is None:
            return False
        ordinal = (
            int(
                await session.scalar(
                    select(func.coalesce(func.max(Step.ordinal), 0)).where(Step.run_id == run.id)
                )
                or 0
            )
            + 1
        )
        revalidation = Step(
            run_id=run.id,
            ordinal=ordinal,
            dependency_metadata={
                "template_key": "repair_validate",
                "predecessor_ordinals": [],
                "repair_for_ordinal": target.ordinal,
            },
            step_type="validate",
            queue_class=validation.queue_class,
            status=StepStatus.QUEUED,
            required_capabilities=list(validation.required_capabilities),
            payload={
                **(
                    {"result_kind": validation.payload["result_kind"]}
                    if "result_kind" in validation.payload
                    else {}
                ),
                "amend_repaired_result": True,
                "resume_after_validation_step_id": str(target.id),
                "repair_step_id": str(repair_step.id),
            },
            retry_class=validation.retry_class,
            idempotency_class=validation.idempotency_class,
            max_attempts=1,
            priority=validation.priority,
            timeout_seconds=validation.timeout_seconds,
        )
        session.add(revalidation)
        await session.flush()
        return True
    await transition_step(session, target, StepStatus.QUEUED, actor_type="workflow_manager")
    # The original validation claim already consumed its configured attempt. A successful
    # repair grants exactly one revalidation, while repair_count still prevents another loop.
    if target.attempt_count >= target.max_attempts:
        target.max_attempts += 1
    target.failure_category = None
    target.failure_summary = None
    target.unknown_effects = False
    target.payload = {**target.payload, "repair_completed_step_id": str(repair_step.id)}
    session.add(
        Event(
            entity_type="run",
            entity_id=run.id,
            event_type="workflow.repair_completed",
            actor_type="workflow_manager",
            payload={"repair_step_id": str(repair_step.id), "resumed_step_id": str(target.id)},
        )
    )
    return True


async def _resume_review_after_validation(
    session: AsyncSession, run: Run, validation_step: Step
) -> bool:
    raw_target = validation_step.payload.get("resume_after_validation_step_id")
    if not isinstance(raw_target, str):
        return False
    try:
        target_id = uuid.UUID(raw_target)
    except ValueError:
        return False
    target = await session.scalar(
        select(Step).where(Step.id == target_id, Step.run_id == run.id).with_for_update()
    )
    if target is None or target.step_type != "review" or target.status is not StepStatus.BLOCKED:
        return False
    await transition_step(session, target, StepStatus.QUEUED, actor_type="workflow_manager")
    if target.attempt_count >= target.max_attempts:
        target.max_attempts += 1
    target.failure_category = None
    target.failure_summary = None
    target.payload = {**target.payload, "repair_validation_step_id": str(validation_step.id)}
    return True


async def _enqueue_telegram_projection(
    session: AsyncSession,
    task: Task,
    run: Run,
    *,
    role: str | None = None,
) -> None:
    await enqueue_task_status_projection(session, task, run, role=role)


async def finalize_if_complete(session: AsyncSession, run: Run) -> bool:
    steps = await _steps_for_run(session, run.id)
    if not steps or any(step.status is not StepStatus.COMPLETED for step in steps):
        return False
    if run.status is not RunStatus.RUNNING:
        return False
    # D2 L5 (verdict vs effect): success is declared only after receipts —
    # an unsettled effect holds completion instead of silently succeeding.
    # Flush first: an intent recorded earlier in this transaction must be
    # visible to the check (sessions may run without autoflush).
    from vuzol.execution.effect import _ACTIVE_STATUSES
    from vuzol.storage.models import Effect

    await session.flush()
    step_ids = [step.id for step in steps if getattr(step, "id", None) is not None]
    if not step_ids:
        await transition_run(session, run, RunStatus.COMPLETED, actor_type="workflow_manager")
        run.ended_at = func.now()
        return True
    unsettled = await session.scalar(
        select(Effect.id).where(
            Effect.step_id.in_(step_ids),
            Effect.status.in_(_ACTIVE_STATUSES),
        )
    )
    if unsettled is not None:
        return False
    await transition_run(session, run, RunStatus.COMPLETED, actor_type="workflow_manager")
    run.ended_at = func.now()
    return True


def derive_task_status(steps: tuple[Step, ...], run_status: RunStatus) -> TaskStatus:
    if run_status is RunStatus.CREATED:
        return TaskStatus.INTERPRETED
    direct = {
        RunStatus.PAUSED: TaskStatus.PAUSED,
        RunStatus.AWAITING_USER: TaskStatus.AWAITING_USER,
        RunStatus.BLOCKED: TaskStatus.BLOCKED,
        RunStatus.FAILED: TaskStatus.FAILED,
        RunStatus.CANCELLED: TaskStatus.CANCELLED,
        RunStatus.COMPLETED: TaskStatus.COMPLETED,
    }
    if run_status in direct:
        return direct[run_status]
    active_repair_targets = {
        value
        for step in steps
        if step.status
        not in {StepStatus.COMPLETED, StepStatus.CANCELLED, StepStatus.FAILED, StepStatus.BLOCKED}
        and isinstance((value := step.payload.get("repair_for_step_id")), str)
    }
    active_repair_targets.update(
        value
        for step in steps
        if step.status
        not in {StepStatus.COMPLETED, StepStatus.CANCELLED, StepStatus.FAILED, StepStatus.BLOCKED}
        and isinstance((value := step.payload.get("resume_after_validation_step_id")), str)
    )
    active_repair_targets.update(
        value
        for step in steps
        if step.status
        not in {StepStatus.COMPLETED, StepStatus.CANCELLED, StepStatus.FAILED, StepStatus.BLOCKED}
        and isinstance((value := step.payload.get("capability_for_step_id")), str)
    )
    active_repair_targets.update(
        value
        for step in steps
        if (
            step.status
            not in {
                StepStatus.COMPLETED,
                StepStatus.CANCELLED,
                StepStatus.FAILED,
                StepStatus.BLOCKED,
            }
            or str(step.id) in active_repair_targets
        )
        and isinstance((value := step.payload.get("validation_environment_for_step_id")), str)
    )
    active = next(
        (
            step
            for step in steps
            if step.status not in {StepStatus.PENDING, StepStatus.COMPLETED, StepStatus.CANCELLED}
            and not (step.status is StepStatus.BLOCKED and str(step.id) in active_repair_targets)
        ),
        None,
    )
    if active is None:
        return TaskStatus.EXECUTING
    if active.status is StepStatus.WAITING_APPROVAL:
        return TaskStatus.WAITING_APPROVAL
    if active.status is StepStatus.AWAITING_USER:
        return TaskStatus.AWAITING_USER
    if active.status is StepStatus.BLOCKED:
        return TaskStatus.BLOCKED
    if active.status is StepStatus.FAILED:
        return TaskStatus.FAILED
    if isinstance(active.payload.get("capability_for_step_id"), str):
        return TaskStatus.EXECUTING
    if isinstance(active.payload.get("repair_for_step_id"), str) or isinstance(
        active.payload.get("resume_after_validation_step_id"), str
    ):
        return TaskStatus.RETRYING
    mapping = {
        "ensure_capabilities": TaskStatus.CONTEXT_PREPARED,
        "prepare_context": TaskStatus.CONTEXT_PREPARED,
        "validate": TaskStatus.VALIDATING,
        "review": TaskStatus.REVIEWING,
    }
    return mapping.get(active.step_type, TaskStatus.EXECUTING)


def _can_retry(step: Step) -> bool:
    from vuzol.storage.types import IdempotencyClass, RetryClass

    return (
        step.retry_class is RetryClass.TRANSIENT
        and step.attempt_count < step.max_attempts
        and step.idempotency_class in {IdempotencyClass.READ_ONLY, IdempotencyClass.IDEMPOTENT}
    )


def _recovery_deadline_exceeded(run: Run, step: Step, policy: RecoveryPolicy) -> bool:
    started = run.started_at or step.created_at
    route = run.selected_route if isinstance(run.selected_route, dict) else {}
    epoch_start = route.get("recovery_epoch_started_at")
    if epoch_start is not None:
        try:
            candidate = datetime.fromisoformat(epoch_start)
            if candidate.tzinfo is None or candidate > datetime.now(UTC):
                return True
            started = candidate
        except (TypeError, ValueError):
            return True
    if started is None:
        return False
    return (datetime.now(UTC) - started).total_seconds() > policy.recovery_deadline_seconds


async def _build_recovery_state(
    session: AsyncSession,
    run: Run,
    step: Step,
    outcome: StepOutcome,
    policy: RecoveryPolicy,
) -> tuple[RecoveryState, dict[str, str]]:
    """Assemble the persisted-fact inputs for the pure decision table."""

    payload = step.payload if isinstance(step.payload, dict) else {}
    evidence_hash = (
        envelope_hash(outcome.result)
        if isinstance(outcome.result, dict) and outcome.result
        else None
    )
    environment_hash_value: str | None = None
    task = await session.get(Task, run.task_id)
    if task is not None and task.project_id is not None:
        revision = await current_environment(session, task.project_id)
        if revision is not None:
            environment_hash_value = environment_hash(revision.contract)
    worktree = await session.scalar(
        select(Worktree)
        .where(Worktree.run_id == run.id)
        .order_by(Worktree.created_at.desc())
        .limit(1)
    )
    result_hash = None
    if worktree is not None:
        result_hash = worktree.diff_hash or worktree.result_commit
    worker = await session.scalar(
        select(Step)
        .where(
            Step.run_id == run.id,
            Step.step_type.in_(("execute_code", "execute_agent")),
            Step.status == StepStatus.COMPLETED,
        )
        .order_by(Step.ordinal.desc())
        .limit(1)
    )
    strategy_hash = envelope_hash(
        {
            "profile": worker.executor_profile_id if worker is not None else None,
            "policy_revision": run.policy_revision,
            "prompt_revision": run.prompt_revision,
        }
    )
    components = fingerprint_components(
        step_type=step.step_type,
        category=outcome.category,
        evidence_hash=evidence_hash,
        environment_hash=environment_hash_value,
        result_hash=result_hash,
        strategy_hash=strategy_hash,
    )
    raw_history = payload.get("failure_fingerprint_history")
    seen = (
        frozenset(str(item) for item in raw_history)
        if isinstance(raw_history, list)
        else frozenset()
    )
    task_repair_count = int(
        await session.scalar(
            select(func.count())
            .select_from(Step)
            .join(Run, Run.id == Step.run_id)
            .where(
                Run.task_id == run.task_id
                if run.execution_contract_version == "execution-contract.v2"
                else Step.run_id == run.id,
                Step.dependency_metadata["template_key"].as_string() == "repair_code",
            )
        )
        or 0
    )
    state = RecoveryState(
        outcome_kind=outcome.kind.value,
        category=outcome.category,
        step_type=step.step_type,
        unknown_effects=outcome.unknown_effects,
        retryable=_can_retry(step),
        fingerprint=failure_fingerprint(components),
        seen_fingerprints=seen,
        repair_count=int(payload.get("repair_count", 0)),
        task_repair_count=task_repair_count,
        backpressure_count=int(payload.get("backpressure_count", 0)),
        quota_wait_count=quota_wait_count(payload, task.budget_epoch if task is not None else 0),
        deadline_exceeded=_recovery_deadline_exceeded(run, step, policy),
    )
    return state, components


def _emit_recovery_event(
    session: AsyncSession,
    run: Run,
    step: Step,
    state: RecoveryState,
    action: RecoveryAction,
) -> None:
    session.add(
        Event(
            entity_type="run",
            entity_id=run.id,
            event_type="workflow.recovery_decision",
            actor_type="workflow_manager",
            payload={
                "failed_step_id": str(step.id),
                **recovery_attempt_summary(state, action),
            },
        )
    )


async def _block_for_attention(session: AsyncSession, run: Run, step: Step) -> None:
    await transition_step(session, step, StepStatus.BLOCKED, actor_type="worker")
    await transition_run(session, run, RunStatus.BLOCKED, actor_type="worker")
    # D2 L6: blocking without a durable corrective trace is forbidden — the
    # Event + projection row below is the job record; bounded repair already
    # ran (or was inapplicable) before this call.
    from vuzol.workflows.corrective import record_corrective_signal

    await record_corrective_signal(
        session,
        scope="blocked_attention",
        reason="blocked_attention",
        task_id=run.task_id,
        run_id=run.id,
        step_id=step.id,
    )


async def _steps_for_run(
    session: AsyncSession, run_id: uuid.UUID, *, for_update: bool = False
) -> tuple[Step, ...]:
    statement = select(Step).where(Step.run_id == run_id).order_by(Step.ordinal)
    if for_update:
        statement = statement.with_for_update()
    return tuple((await session.scalars(statement)).all())


def _predecessors(metadata: Mapping[str, Any]) -> tuple[int, ...]:
    raw = metadata.get("predecessor_ordinals", [])
    return tuple(int(value) for value in raw) if isinstance(raw, list) else ()


async def _record_noop(
    session: AsyncSession,
    run_id: uuid.UUID,
    action: str,
    actor_type: str,
    actor_id: str | None,
) -> None:
    session.add(
        Event(
            entity_type="run",
            entity_id=run_id,
            event_type="workflow.control_noop",
            actor_type=actor_type,
            actor_id=actor_id,
            payload={"action": action},
        )
    )
    await session.flush()
