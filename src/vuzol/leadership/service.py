"""Single command boundary for human and agent project-lead callers."""

from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable, Mapping, Sequence
from contextlib import AsyncExitStack
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from sqlalchemy import func, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config.settings import ComputeSettings, ExecutionNode, GitHubPublisherSettings
from vuzol.discussion.domain import DomainError, PlanDraft
from vuzol.execution.detached_runs import cancel_goal_runs, goal_has_active_run
from vuzol.leadership.actor import Actor, ActorKind, ActorRejected
from vuzol.leadership.commands import (
    DELEGATED_ACTIONS,
    DETACHED_RUN_COMMANDS,
    DRAFT_ACTIONS,
    GITHUB_COMMANDS,
    JOB_COMMANDS,
    MEMORY_COMMANDS,
    QUEUE_COMMANDS,
    READ_COMMANDS,
    VOCABULARY_COMMANDS,
    CommandResult,
    CommandStatus,
    LeadCommand,
    LeadCommandName,
    parse_command_name,
    payload_hash,
)
from vuzol.leadership.evidence import (
    PENDING_CHECKER,
    _current_head,
    assess_completion,
    refresh_outputs_evidence,
)
from vuzol.leadership.fence import lock_project_admission
from vuzol.leadership.fencing import TurnClaim, claim_current
from vuzol.leadership.persistence import (
    CONTRACT_VERSION,
    LIVE_GOAL_LIFECYCLES,
    POLICY_REVISION,
    GoalDelegation,
    LeadershipCommandReceipt,
    ManagedGoal,
    ManagedGoalEvidence,
    current_request,
    has_owner_mandate,
)
from vuzol.leadership.policy import (
    PolicyDecision,
    authorize,
    delegation_is_expired,
    integration_branch_rejection,
)
from vuzol.leadership.wakeups import enabled_wakeup_key, enqueue_goal_wakeup, resume_wakeup_key
from vuzol.storage.models import Event, ProjectDiscussionSession, Step, Task, WorkPackage
from vuzol.storage.types import WorkPackageStatus
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.workflows.application import Principal

_SLUG = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_FORBIDDEN_PAYLOAD_KEYS = frozenset(
    {
        "actor",
        "agent_principal_id",
        "allowed_actions",
        "owner_user_id",
        "policy_revision",
        "user_id",
    }
)
_TERMINAL = frozenset({"completed", "cancelled"})

BatchExecutor = Callable[..., Awaitable[dict[str, Any]]]


@dataclass(frozen=True, slots=True)
class _Outcome:
    status: CommandStatus
    reason: str | None
    result: dict[str, Any]
    goal: ManagedGoal | None


@dataclass(frozen=True, slots=True)
class _CommandContext:
    """One admitted command against a locked goal and its delegation."""

    uow: UnitOfWork
    session: AsyncSession
    actor: Actor
    name: LeadCommandName
    command: LeadCommand
    goal: ManagedGoal
    delegation: GoalDelegation
    claim: TurnClaim | None


_PAUSED_ADMITTED = (
    READ_COMMANDS
    | MEMORY_COMMANDS
    | QUEUE_COMMANDS
    | {
        LeadCommandName.REQUEST_PLAN,
        LeadCommandName.REVISE_PLAN,
        LeadCommandName.AMEND_GOAL,
        LeadCommandName.CANCEL_TASK,
        LeadCommandName.CANCEL_DETACHED_RUN,
        LeadCommandName.SET_WORK_LIMITS,
        LeadCommandName.RESUME_GOAL,
        LeadCommandName.CANCEL_GOAL,
        LeadCommandName.CLOSE_GOAL,
        LeadCommandName.REVOKE_DELEGATION,
        LeadCommandName.ANSWER_PERMISSION,
        LeadCommandName.REQUEST_PERMISSION,
        LeadCommandName.PROPOSE_SERVER_OP,
        LeadCommandName.DELIVER_FILE,
    }
    | GITHUB_COMMANDS
)
_SELF_CONFIRMING_COMMANDS = (
    READ_COMMANDS
    | MEMORY_COMMANDS
    | GITHUB_COMMANDS
    | {LeadCommandName.PROPOSE_SERVER_OP, LeadCommandName.DELIVER_FILE}
)
_WORK_ADMISSION_COMMANDS = frozenset(
    {
        LeadCommandName.START_BATCH,
        LeadCommandName.START_TASK,
        LeadCommandName.REQUEST_PLAN,
        LeadCommandName.REVISE_PLAN,
        LeadCommandName.WAIT_FOR,
    }
)
_OWNER_DECISION_COMMANDS = frozenset(
    {
        LeadCommandName.ACCEPT_CRITERION,
        LeadCommandName.ACCEPT_UNCERTAINTY,
        LeadCommandName.ADMIT_CEILING,
        LeadCommandName.RECONCILE_COST,
    }
)


class LeadershipCommandService:
    """Apply one command atomically with its receipt. No second entry point."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        enabled: bool,
        branch_prefix: str = "vuzol-managed/",
        default_goal_max_cost: float | None = None,
        repeat_limit: int = 2,
        default_branches: Mapping[str, str] | None = None,
        batch_executor: BatchExecutor | None = None,
        repository_paths: Mapping[str, Path] | None = None,
        nodes: Sequence[ExecutionNode] = (),
        compute: ComputeSettings | None = None,
        auto_start_plans: bool = False,
        data_root: Path | None = None,
        artifact_root: Path = Path("/srv/vuzol/artifacts"),
        downloads_root: Path = Path("/srv/vuzol/downloads"),
        downloads_base_url: str = "https://hryshyn.dev/download",
        telegram_file_max_bytes: int = 45 * 1024 * 1024,
        download_file_max_bytes: int = 500 * 1024 * 1024,
        github_publisher: GitHubPublisherSettings | None = None,
    ) -> None:
        self._auto_start_plans = auto_start_plans
        self._data_root = data_root
        self._artifact_root = artifact_root
        self._downloads_root = downloads_root
        self._downloads_base_url = downloads_base_url
        self._telegram_file_max_bytes = telegram_file_max_bytes
        self._download_file_max_bytes = download_file_max_bytes
        self._github_publisher = github_publisher or GitHubPublisherSettings()
        self._factory = session_factory
        self._enabled = enabled
        self._branch_prefix = branch_prefix
        self._default_goal_max_cost = default_goal_max_cost
        self._repeat_limit = repeat_limit
        self._default_branches = dict(default_branches or {})
        self._batch_executor = batch_executor
        self._repository_paths = dict(repository_paths or {})
        self._nodes = tuple(nodes)
        self._compute = compute

    async def apply(
        self,
        actor: Actor,
        command: LeadCommand,
        *,
        claim: TurnClaim | None = None,
        uow: UnitOfWork | None = None,
    ) -> CommandResult:
        async def store(
            session: AsyncSession,
            actor: Actor,
            command: LeadCommand,
            digest: str,
            outcome: _Outcome,
        ) -> CommandResult:
            return await _store(
                session,
                actor,
                command,
                digest,
                outcome,
                source_wakeup_id=claim.wakeup_id if claim else None,
            )

        name = parse_command_name(command.name)
        digest = payload_hash(command)
        async with AsyncExitStack() as stack:
            if uow is None:
                uow = await stack.enter_async_context(UnitOfWork(self._factory))
            assert uow.session is not None
            # An enclosing intake transaction uses this same order before it
            # locks its discussion row. Keep project admission ahead of receipts.
            if name in {
                LeadCommandName.ENABLE_MANAGED_GOAL,
                LeadCommandName.REQUEST_PLAN,
                LeadCommandName.REVISE_PLAN,
                LeadCommandName.START_BATCH,
                LeadCommandName.START_TASK,
                LeadCommandName.CANCEL_GOAL,
            }:
                await lock_project_admission(uow.session, command.project_id)
            receipt_key = (
                f"lead-command:{actor.kind.value}:{actor.subject}:{command.idempotency_key}"
            )
            await uow.session.execute(
                select(func.pg_advisory_xact_lock(func.hashtextextended(receipt_key, 0)))
            )
            existing = await _receipt(uow.session, actor, command.idempotency_key)
            if existing is not None:
                return _duplicate_or_conflict(existing, actor, command, digest)
            if name is None or command.contract_version != CONTRACT_VERSION:
                return await store(
                    uow.session,
                    actor,
                    command,
                    digest,
                    _Outcome(CommandStatus.UNSUPPORTED, "unsupported_command", {}, None),
                )
            if _FORBIDDEN_PAYLOAD_KEYS.intersection(command.payload):
                return await store(
                    uow.session,
                    actor,
                    command,
                    digest,
                    _Outcome(CommandStatus.DENIED, "caller_supplied_identity", {}, None),
                )
            goal = await _lock_goal(uow.session, command)
            # The first receipt read can race a transaction waiting on this goal lock.
            existing = await _receipt(uow.session, actor, command.idempotency_key)
            if existing is not None:
                return _duplicate_or_conflict(existing, actor, command, digest)
            if claim is not None and (
                goal is None or not await claim_current(uow.session, goal, claim)
            ):
                from vuzol.storage.errors import LeaseLost

                raise LeaseLost("project lead command claim expired")
            delegation = (
                None
                if goal is None
                else await uow.session.get(GoalDelegation, goal.delegation_id, with_for_update=True)
            )
            if (
                goal is not None
                and not has_owner_mandate(goal)
                and name.value not in DRAFT_ACTIONS
                and name not in MEMORY_COMMANDS | QUEUE_COMMANDS
                and name
                not in {
                    LeadCommandName.ANSWER_PERMISSION,
                    LeadCommandName.RESUME_GOAL,
                    LeadCommandName.SET_WORK_LIMITS,
                    LeadCommandName.REVOKE_DELEGATION,
                    LeadCommandName.CLOSE_GOAL,
                    LeadCommandName.PROPOSE_SERVER_OP,
                    LeadCommandName.DELIVER_FILE,
                }
                | GITHUB_COMMANDS
            ):
                return await store(
                    uow.session,
                    actor,
                    command,
                    digest,
                    _Outcome(CommandStatus.DENIED, "owner_mandate_required", {}, goal),
                )
            decision = _decision(actor, name, command, goal, delegation, self._enabled)
            if not decision.allowed:
                return await store(
                    uow.session,
                    actor,
                    command,
                    digest,
                    _Outcome(CommandStatus(decision.status), decision.reason, {}, goal),
                )
            version_problem = _version_problem(name, command, goal)
            if version_problem is not None:
                return await store(
                    uow.session,
                    actor,
                    command,
                    digest,
                    _Outcome(CommandStatus.STALE, version_problem, {}, goal),
                )
            try:
                outcome = await self._perform(
                    uow, actor, name, command, goal, delegation, claim=claim
                )
            except DomainError as error:
                if goal is not None:
                    await uow.session.refresh(goal)
                if goal is not None and error.code in {
                    "work_package_limit_reached",
                    "work_item_limit_reached",
                }:
                    question = (
                        "Достигнут заданный владельцем лимит работы. "
                        "Проверьте результат и явно измените лимит, если нужна доработка."
                    )
                    goal.wakeup_condition = {
                        "kind": "owner",
                        "question": question,
                        "scope_revision": goal.scope_revision,
                        "asked_version": goal.version + 1,
                    }
                    outcome = _transition(goal, actor, "waiting", error.code, CommandStatus.WAITING)
                    await _enqueue_owner_question(uow.session, goal, question, goal.version)
                else:
                    outcome = _Outcome(
                        CommandStatus.DENIED,
                        error.code,
                        {"message": str(error)} if name in MEMORY_COMMANDS else {},
                        goal,
                    )
            return await store(uow.session, actor, command, digest, outcome)

    async def apply_human(
        self, principal: Principal, command: LeadCommand, *, uow: UnitOfWork | None = None
    ) -> CommandResult:
        return await self.apply(Actor.from_principal(principal), command, uow=uow)

    async def apply_agent(
        self,
        agent_principal_id: str,
        ingress_source: str,
        command: LeadCommand,
        *,
        claim: TurnClaim | None = None,
    ) -> CommandResult:
        try:
            actor = Actor.agent(agent_principal_id, ingress_source)
        except ActorRejected as error:
            return CommandResult(
                status=CommandStatus.DENIED.value,
                actor_kind=ActorKind.AGENT.value,
                actor_subject=agent_principal_id,
                command_name=command.name,
                project_id=command.project_id,
                receipt_id=None,
                goal_id=command.goal_id,
                version=None,
                reason=str(error),
                result={},
            )
        return await self.apply(actor, command, claim=claim)

    async def _perform(
        self,
        uow: UnitOfWork,
        actor: Actor,
        name: LeadCommandName,
        command: LeadCommand,
        goal: ManagedGoal | None,
        delegation: GoalDelegation | None,
        *,
        claim: TurnClaim | None = None,
    ) -> _Outcome:
        assert uow.session is not None
        if name is LeadCommandName.ENABLE_MANAGED_GOAL:
            return await self._enable(uow, actor, command)
        if goal is None or delegation is None:
            return _Outcome(CommandStatus.DENIED, "goal_not_found", {}, None)
        ctx = _CommandContext(uow, uow.session, actor, name, command, goal, delegation, claim)
        blocked = _lifecycle_gate(ctx)
        if blocked is not None:
            return blocked
        grouped = await self._perform_grouped(ctx)
        if grouped is not None:
            return grouped
        blocked = await _work_admission_gate(ctx)
        if blocked is not None:
            return blocked
        handler = _HANDLERS.get(name)
        if handler is not None:
            return await handler(self, ctx)
        if name in _OWNER_DECISION_COMMANDS:
            return _Outcome(CommandStatus.DENIED, "owner_decision_required", {}, goal)
        return _Outcome(CommandStatus.UNSUPPORTED, "unsupported_command", {}, goal)

    async def _perform_grouped(self, ctx: _CommandContext) -> _Outcome | None:
        """Commands decided before the work admission gate; None falls through."""
        name = ctx.name
        if name in READ_COMMANDS:
            body = await read_projection(ctx.session, name, ctx.goal, ctx.delegation)
            return _Outcome(CommandStatus.APPLIED, None, body, ctx.goal)
        if name in VOCABULARY_COMMANDS:
            return await _apply_vocabulary(ctx)
        if name in MEMORY_COMMANDS:
            return await _apply_memory(ctx)
        if name in QUEUE_COMMANDS:
            return await _apply_queue(ctx)
        if name in JOB_COMMANDS:
            return await self._apply_job(ctx)
        if name in DETACHED_RUN_COMMANDS:
            return await self._apply_detached_run(ctx)
        if name is LeadCommandName.PROPOSE_SERVER_OP:
            return await _propose_server_op(ctx)
        if name in GITHUB_COMMANDS:
            return await self._apply_github(ctx)
        if name is LeadCommandName.DELIVER_FILE:
            return await self._deliver_file(ctx)
        if name is LeadCommandName.PARK_GOAL:
            return await _park_goal(ctx)
        if name is LeadCommandName.CLOSE_GOAL:
            return await _close_goal(ctx)
        if name is LeadCommandName.SKIP_ITEM:
            return await _skip_item(ctx)
        return None

    async def _deliver_file(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.file_delivery import deliver_project_file

        goal = ctx.goal
        body = await deliver_project_file(
            ctx.uow,
            goal,
            ctx.command.payload,
            repository=self._repository_paths.get(goal.project_id),
            data_root=self._data_root,
            artifact_root=self._artifact_root,
            downloads_root=self._downloads_root,
            downloads_base_url=self._downloads_base_url,
            telegram_file_max_bytes=self._telegram_file_max_bytes,
            download_file_max_bytes=self._download_file_max_bytes,
        )
        return _Outcome(CommandStatus.APPLIED, None, body, goal)

    async def _apply_github(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.github import (
            check_github_ci,
            propose_github_repo,
            push_github_repo,
        )

        goal = ctx.goal
        repository = self._repository_paths.get(goal.project_id)
        if ctx.name is LeadCommandName.PROPOSE_GITHUB_REPO:
            req = await propose_github_repo(
                ctx.uow,
                goal,
                ctx.command.payload,
                repository=repository,
                settings=self._github_publisher,
            )
            return _Outcome(
                CommandStatus.APPLIED,
                None,
                {"github_repo_request_id": str(req.id), "state": req.state},
                goal,
            )
        if ctx.name is LeadCommandName.PUSH_GITHUB_REPO:
            body = await push_github_repo(
                ctx.uow,
                goal,
                ctx.command.payload,
                repository=repository,
                settings=self._github_publisher,
            )
            return _Outcome(CommandStatus.APPLIED, None, body, goal)
        body = await check_github_ci(
            ctx.uow,
            goal,
            ctx.command.payload,
            settings=self._github_publisher,
        )
        return _Outcome(CommandStatus.APPLIED, None, body, goal)

    async def _apply_job(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.jobs import cancel_job, enqueue_job

        goal = ctx.goal
        if ctx.name is LeadCommandName.START_JOB:
            job = await enqueue_job(
                ctx.session,
                goal_id=goal.id,
                repository=self._repository_paths.get(goal.project_id),
                payload=ctx.command.payload,
            )
        else:
            job = await cancel_job(
                ctx.session,
                goal_id=goal.id,
                job_id=ctx.command.payload.get("job_id", ""),
            )
        _bump(goal, ctx.actor)
        return _Outcome(
            CommandStatus.APPLIED, None, {"job_id": str(job.id), "state": job.state}, goal
        )

    async def _apply_detached_run(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.compute_jobs import cancel_job, propose_job
        from vuzol.leadership.detached_runs import cancel_run, resume_run, start_run

        goal, payload = ctx.goal, ctx.command.payload
        if ctx.name is LeadCommandName.CANCEL_DETACHED_RUN:
            run = await cancel_run(ctx.session, goal, payload, actor=ctx.actor.subject)
        elif ctx.name is LeadCommandName.CANCEL_COMPUTE_JOB:
            run = await cancel_job(ctx.session, goal, payload, actor=ctx.actor.subject)
        else:
            if goal.constraints.get("pending_amendment"):
                return _Outcome(CommandStatus.DENIED, "amendment_pending", {}, goal)
            if (
                goal.lifecycle == "waiting"
                and (goal.wakeup_condition or {}).get("kind") == "owner"
                and await _owner_request_denied(ctx) is not None
            ):
                # The owner is being asked something; only they may go on past it.
                return _Outcome(CommandStatus.DENIED, "goal_waiting", {}, goal)
            if ctx.name is LeadCommandName.PROPOSE_COMPUTE_JOB:
                run = await propose_job(ctx.session, goal, payload, settings=self._compute)
            else:
                begin = start_run if ctx.name is LeadCommandName.START_DETACHED_RUN else resume_run
                run = await begin(
                    ctx.session,
                    goal,
                    payload,
                    repository=self._repository_paths.get(goal.project_id),
                    nodes=self._nodes,
                )
        _bump(goal, ctx.actor)
        body = {"detached_run_id": str(run.id), "state": run.state}
        return _Outcome(CommandStatus.APPLIED, None, body, goal)

    async def _set_work_limits(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.limits import parse_work_limits

        goal = ctx.goal
        patch = parse_work_limits(ctx.command.payload.get("work_limits")).model_dump(
            exclude_unset=True
        )
        limits = parse_work_limits({**goal.constraints.get("work_limits", {}), **patch})
        goal.constraints = {**goal.constraints, "work_limits": limits.model_dump()}
        # Changing a grant never resumes work or answers an outstanding question.
        _bump(goal, ctx.actor)
        return _Outcome(CommandStatus.APPLIED, None, {"work_limits": limits.model_dump()}, goal)

    async def _pause_goal(self, ctx: _CommandContext) -> _Outcome:
        await _settle_children(ctx.session, ctx.goal, ctx.actor, stop=False)
        # The owner's pause is quiet; a pause the lead decides asks for the owner.
        reason = "owner_pause" if ctx.actor.kind is ActorKind.HUMAN else "lead_pause"
        return _transition(ctx.goal, ctx.actor, "paused", reason, CommandStatus.APPLIED)

    async def _resume_goal(self, ctx: _CommandContext) -> _Outcome:
        goal, delegation = ctx.goal, ctx.delegation
        if goal.lifecycle != "paused":
            return _Outcome(CommandStatus.DENIED, "goal_not_paused", {}, goal)
        if (
            delegation.revoked_at is not None
            or delegation_is_expired(delegation.expires_at, now=datetime.now(UTC))
            or delegation.policy_revision != POLICY_REVISION
        ):
            return _Outcome(CommandStatus.DENIED, "delegation_inactive", {}, goal)
        try:
            async with ctx.session.begin_nested():
                await _resume_children(ctx.session, goal, ctx.actor)
        except (ValueError, DomainError) as error:
            return _Outcome(CommandStatus.DENIED, str(error)[:120], {}, goal)
        goal.wakeup_condition = None
        outcome = _transition(
            goal,
            ctx.actor,
            "active" if has_owner_mandate(goal) else "draft",
            None,
            CommandStatus.APPLIED,
        )
        await enqueue_goal_wakeup(
            ctx.session,
            goal_id=goal.id,
            idempotency_key=resume_wakeup_key(goal.id, goal.fence_epoch),
            package_id=goal.current_package_id,
            kind="resume",
        )
        return outcome

    async def _cancel_goal(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.handoff import confirmed_restart_source, restart_draft
        from vuzol.leadership.retrospective import enqueue_retrospective

        session, goal, actor, command = ctx.session, ctx.goal, ctx.actor, ctx.command
        source_id = command.payload.get("restart_from_event_id")
        source = (
            await confirmed_restart_source(session, goal, source_id)
            if source_id is not None
            else None
        )
        try:
            async with session.begin_nested():
                from vuzol.leadership.jobs import cancel_goal_jobs

                await cancel_goal_jobs(session, goal_id=goal.id)
                await _settle_children(session, goal, actor, stop=True)
                reason = "closed_for_new_task" if source is not None else "cancelled"
                outcome = _transition(goal, actor, "cancelled", reason, CommandStatus.APPLIED)
                await enqueue_retrospective(
                    session, goal, outcome="cancelled", reason=command.reason or reason
                )
                if source is not None:
                    from vuzol.leadership.acceptance import queue_close

                    # «Новая задача, текущую закрыть» keeps the accepted work too.
                    queue_close(session, goal)
                    # Release both partial unique indexes before normal draft admission.
                    await session.flush()
                    outcome.result.update(
                        await restart_draft(
                            session,
                            goal,
                            source,
                            branch_prefix=self._branch_prefix,
                            default_goal_max_cost=self._default_goal_max_cost,
                        )
                    )
        except (SQLAlchemyError, ValueError, PermissionError) as error:
            if source is None:
                raise
            raise DomainError("restart_draft_unavailable") from error
        return outcome

    async def _revoke_delegation(self, ctx: _CommandContext) -> _Outcome:
        ctx.delegation.revoked_at = datetime.now(UTC)
        ctx.delegation.version += 1
        await _settle_children(ctx.session, ctx.goal, ctx.actor, stop=True)
        return _transition(
            ctx.goal, ctx.actor, "paused", "delegation_revoked", CommandStatus.APPLIED
        )

    async def _request_permission(self, ctx: _CommandContext) -> _Outcome:
        goal = ctx.goal
        question = str(ctx.command.payload.get("question") or "").strip()
        if not question:
            return _Outcome(CommandStatus.DENIED, "question_required", {}, goal)
        from vuzol.leadership.telegram_commands import question_options
        from vuzol.leadership.text import is_plan_approval_question

        if goal.waiting_reason == "plan_approval" and is_plan_approval_question(question):
            # The plan card is the only approval decision. Keep its wait/fence intact.
            return _Outcome(CommandStatus.WAITING, "plan_approval", {}, goal)
        asked_version = goal.version + 1
        goal.wakeup_condition = {
            "kind": "owner",
            "question": question,
            "scope_revision": goal.scope_revision,
            "asked_version": asked_version,
            "options": question_options(question, ctx.command.payload.get("options")),
        }
        from vuzol.leadership.handoff import routing_question_source

        source_id = await routing_question_source(
            ctx.session,
            goal,
            goal.wakeup_condition["options"],
            wakeup_id=ctx.claim.wakeup_id if ctx.claim else None,
        )
        if source_id is not None:
            goal.wakeup_condition = {
                **goal.wakeup_condition,
                "restart_from_event_id": source_id,
            }
        outcome = _transition(
            goal,
            ctx.actor,
            "paused" if goal.lifecycle == "paused" else "waiting",
            "owner",
            CommandStatus.WAITING,
        )
        await _enqueue_owner_question(ctx.session, goal, question, asked_version)
        return outcome

    async def _answer(self, ctx: _CommandContext) -> _Outcome:
        return await _answer_permission(ctx.session, ctx.actor, ctx.command, ctx.goal)

    async def _wait_for(self, ctx: _CommandContext) -> _Outcome:
        session, goal, actor = ctx.session, ctx.goal, ctx.actor
        condition = ctx.command.payload.get("condition")
        if not isinstance(condition, dict) or not condition.get("kind"):
            return _Outcome(CommandStatus.DENIED, "wait_condition_required", {}, goal)
        if not _wait_supported(condition):
            return _Outcome(CommandStatus.UNSUPPORTED, "wait_condition_unsupported", {}, goal)
        package = await session.get(WorkPackage, uuid.UUID(str(condition["package_id"])))
        if (
            package is None
            or package.managed_goal_id != goal.id
            or package.id != goal.current_package_id
        ):
            return _Outcome(CommandStatus.DENIED, "wait_package_out_of_scope", {}, goal)
        if await _wait_already_satisfied(session, condition):
            return await _resume_satisfied_wait(ctx, package)
        goal.lease_owner = None
        goal.lease_until = None
        from vuzol.leadership.batches import plan_needs_owner
        from vuzol.storage.models import PlanRevision

        revision = (
            await session.get(PlanRevision, package.head_revision_id)
            if package.status is WorkPackageStatus.DRAFT and package.head_revision_id
            else None
        )
        if revision is not None and await plan_needs_owner(session, goal, revision):
            # Waiting on a draft only the owner can approve is a plan approval,
            # whatever the lead called it; the card and attention depend on it.
            goal.wakeup_condition = {"kind": "plan_approval", "revision_id": str(revision.id)}
            return _transition(goal, actor, "waiting", "plan_approval", CommandStatus.WAITING)
        goal.wakeup_condition = dict(condition)
        return _transition(goal, actor, "waiting", "wait_for", CommandStatus.WAITING)

    async def _plan(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.planning import apply_outcome, queue_request
        from vuzol.storage.models import TransactionalOutbox

        session, goal, claim = ctx.session, ctx.goal, ctx.claim
        source = await session.get(TransactionalOutbox, claim.wakeup_id) if claim else None
        if source is not None and source.payload.get("wakeup_kind") == "plan_requested":
            assert claim is not None
            result = await apply_outcome(
                ctx.uow,
                goal,
                claim,
                repository=self._repository_paths.get(goal.project_id),
                auto_start=self._auto_start_plans,
            )
        else:
            result = await queue_request(session, goal, ctx.command)
            if source is not None and source.payload.get("wakeup_kind") == "owner_message":
                requested = await session.get(
                    TransactionalOutbox, uuid.UUID(result["planner_request_id"])
                )
                assert requested is not None
                requested.payload = {**requested.payload, "owner_corrections": source.payload}
        if (
            goal.lifecycle == "waiting"
            and goal.waiting_reason == "continuation_without_progress"
            and source is not None
            and source.payload.get("wakeup_kind") == "github_ci_finished"
        ):
            await _resume_after_ci_result(session, goal)
        _bump(goal, ctx.actor)
        return _Outcome(CommandStatus.APPLIED, None, {"version": goal.version, **result}, goal)

    async def _start_work(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.planning import pending_request

        if await pending_request(ctx.session, ctx.goal):
            raise DomainError("planner_request_pending")
        if self._batch_executor is None:
            return _Outcome(CommandStatus.UNSUPPORTED, "batch_executor_unbound", {}, ctx.goal)
        async with ctx.session.begin_nested():
            produced = await self._batch_executor(
                ctx.uow,
                actor=ctx.actor,
                goal=ctx.goal,
                delegation=ctx.delegation,
                command=ctx.command,
                repeat_limit=self._repeat_limit,
            )
        status = CommandStatus(str(produced.pop("status", CommandStatus.APPLIED.value)))
        reason = produced.pop("reason", None)
        return _Outcome(status, None if reason is None else str(reason), produced, ctx.goal)

    async def _cancel_task(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.tasks import scoped_task

        task = await scoped_task(ctx.session, ctx.goal, ctx.command.payload.get("task_id"))
        await _control_task(ctx.session, task.id, ctx.actor, stop=True)
        _bump(ctx.goal, ctx.actor)
        return _Outcome(CommandStatus.APPLIED, None, {"task_id": str(task.id)}, ctx.goal)

    async def _accept_result(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.tasks import accept_result

        async with ctx.session.begin_nested():
            accepted = await accept_result(
                ctx.session,
                ctx.goal,
                ctx.command.payload,
                actor_id=ctx.actor.subject,
                branch_prefix=self._branch_prefix,
            )
        _bump(ctx.goal, ctx.actor)
        return _Outcome(CommandStatus.APPLIED, None, accepted, ctx.goal)

    async def _amend_goal(self, ctx: _CommandContext) -> _Outcome:
        from vuzol.leadership.amendments import store_amendment

        goal = ctx.goal
        amendment = await store_amendment(
            ctx.session, goal, ctx.delegation, ctx.command.payload, reason=ctx.command.reason
        )
        if amendment["inflight_policy"] == "cancel_current":
            await _settle_children(ctx.session, goal, ctx.actor, stop=True)
        _bump(goal, ctx.actor)
        await enqueue_goal_wakeup(
            ctx.session,
            goal_id=goal.id,
            package_id=goal.current_package_id,
            idempotency_key=f"lead:amendment:{goal.id}:{goal.version}",
            kind="amendment",
        )
        return _Outcome(CommandStatus.APPLIED, None, {"amendment": amendment}, goal)

    async def _propose_completion(self, ctx: _CommandContext) -> _Outcome:
        session, goal = ctx.session, ctx.goal
        if await goal_has_active_run(session, goal.id):
            # Not a refusal to bring to the owner: the end of the run wakes the lead.
            return _Outcome(CommandStatus.WAITING, "detached_run_active", {}, goal)
        recorded = await _current_head(session, goal)
        if recorded is not None:
            await refresh_outputs_evidence(session, goal, recorded)
        rework_from = goal.constraints.get("rework_from_head")
        if rework_from is not None and await _current_head(session, goal) == rework_from:
            # The owner asked for more on this exact result (final goal card).
            return _Outcome(CommandStatus.DENIED, "rework_pending", {}, goal)
        assessment = await assess_completion(session, goal, check_live_head=True)
        if assessment.satisfied:
            return await _complete_goal(ctx, list(assessment.covered))
        head = await _current_head(session, goal, check_live_head=True)
        note: str | None = None
        if head is not None:
            pending = await _pending_observations(session, goal, head)
            if any(item.get("capture_error") for item in pending):
                # The verifier skips unreadable snapshots; enqueueing it again only loops.
                note = _SNAPSHOT_UNREADABLE
            elif pending:
                key = f"lead:verify:{goal.id}:{goal.scope_revision}:{head}"
                if pending[0].get("outputs") is not None:
                    from vuzol.workflows.result_approval import envelope_hash

                    # One commit can be judged again once its data changed.
                    key = f"{key}:{envelope_hash({'outputs': pending[0]['outputs']})[:16]}"
                if await _wakeup_finished(session, key):
                    # It already ran and left the head unjudged: ask, do not re-run it.
                    note = _VERIFICATION_NO_VERDICT
                else:
                    # GoalVerifier has not judged this head yet; run it, not the owner.
                    await enqueue_goal_wakeup(
                        session,
                        goal_id=goal.id,
                        package_id=goal.current_package_id,
                        idempotency_key=key,
                        kind="goal_verify",
                    )
                    return _Outcome(CommandStatus.APPLIED, "verification_enqueued", {}, goal)
        lead_reply = await _turn_lead_reply(session, goal.id, ctx)
        review_notes = (
            await _completion_review_notes(session, goal, head, assessment.missing)
            if head is not None and assessment.missing
            else ()
        )
        question = evidence_question(
            goal.criteria,
            assessment.missing,
            note=note,
            lead_reply=lead_reply,
            review_notes=review_notes,
        )
        goal.wakeup_condition = {
            "kind": "owner",
            "missing": list(assessment.missing),
            "question": question,
            "scope_revision": goal.scope_revision,
            "asked_version": goal.version + 1,
        }
        outcome = _transition(
            goal, ctx.actor, "waiting", "evidence_not_recorded", CommandStatus.WAITING
        )
        await _enqueue_owner_question(session, goal, question, goal.version)
        return outcome

    async def _enable(self, uow: UnitOfWork, actor: Actor, command: LeadCommand) -> _Outcome:
        assert uow.session is not None
        if actor.user_id is None:
            return _Outcome(CommandStatus.DENIED, "owner_decision_required", {}, None)
        session_raw = command.payload.get("session_id")
        try:
            session_id = uuid.UUID(str(session_raw))
        except (TypeError, ValueError):
            return _Outcome(CommandStatus.DENIED, "session_required", {}, None)
        try:
            discussion = await uow.discussions.get_session(session_id, for_update=True)
        except LookupError:
            return _Outcome(CommandStatus.DENIED, "session_required", {}, None)
        if discussion.project_id != command.project_id:
            return _Outcome(CommandStatus.DENIED, "project_mismatch", {}, None)
        live = await uow.session.scalar(
            select(ManagedGoal.id).where(
                ManagedGoal.lifecycle.in_(LIVE_GOAL_LIFECYCLES),
                (ManagedGoal.project_id == command.project_id)
                | (ManagedGoal.discussion_session_id == session_id),
            )
        )
        if live is not None:
            return _Outcome(CommandStatus.DENIED, "goal_already_live", {}, None)
        live_package = await uow.session.scalar(
            select(WorkPackage.id)
            .where(
                WorkPackage.project_id == command.project_id,
                WorkPackage.status.in_(
                    (
                        WorkPackageStatus.DRAFT,
                        WorkPackageStatus.APPROVED,
                        WorkPackageStatus.RUNNING,
                        WorkPackageStatus.PAUSED,
                    )
                ),
            )
            .limit(1)
        )
        if live_package is not None:
            return _Outcome(CommandStatus.DENIED, "package_already_live", {}, None)
        branch = str(command.payload.get("integration_branch") or "")
        rejection = integration_branch_rejection(
            branch,
            prefix=self._branch_prefix,
            default_branch=self._default_branches.get(command.project_id),
        )
        if rejection is not None:
            return _Outcome(CommandStatus.DENIED, rejection, {}, None)
        criteria = _criteria(command.payload.get("criteria"))
        request = str(command.payload.get("request") or "").strip()
        scope = str(command.payload.get("scope") or request).strip()
        if not request or not scope:
            return _Outcome(CommandStatus.DENIED, "scope_required", {}, None)
        from vuzol.leadership.limits import parse_work_limits

        work_limits = parse_work_limits(
            command.payload.get("work_limits", {}),
            default_max_cost=self._default_goal_max_cost,
        )
        principal = f"agent:project-lead:{command.project_id}"
        delegation = GoalDelegation(
            project_id=command.project_id,
            owner_user_id=actor.user_id,
            agent_principal_id=principal,
            policy_revision=POLICY_REVISION,
            allowed_actions=sorted(DELEGATED_ACTIONS - {"propose_batch", "request_revision"}),
            integration_branch=branch,
            environments=["isolated"],
        )
        uow.session.add(delegation)
        await uow.session.flush()
        default_branch = self._default_branches.get(command.project_id)
        constraints: dict[str, Any] = {"work_limits": work_limits.model_dump()}
        if default_branch:
            constraints["project_default_branch"] = default_branch
        goal = ManagedGoal(
            project_id=command.project_id,
            owner_user_id=actor.user_id,
            discussion_session_id=discussion.id,
            delegation_id=delegation.id,
            source_chat_id=discussion.chat_id,
            source_thread_id=discussion.message_thread_id,
            original_request=request,
            scope_text=scope,
            criteria=criteria,
            constraints=constraints,
            lifecycle="active",
            integration_branch=branch,
        )
        uow.session.add(goal)
        await uow.session.flush()
        from vuzol.leadership.provenance import RequestOrigin, record_incoming_request

        ingress = actor.ingress_source
        origin = RequestOrigin.model_validate(
            command.payload.get("request_origin")
            or {
                "channel": ingress if ingress in {"telegram", "cli"} else "api",
                "display_name": "Telegram" if ingress == "telegram" else ingress,
            }
        )
        await record_incoming_request(uow.session, goal, origin)
        await enqueue_goal_wakeup(
            uow.session,
            goal_id=goal.id,
            idempotency_key=enabled_wakeup_key(goal.id),
            package_id=None,
            kind="enabled",
        )
        _event(uow.session, goal, actor, "managed_goal.enabled", None, "active")
        return _Outcome(
            CommandStatus.APPLIED,
            None,
            {
                "goal_id": str(goal.id),
                "version": goal.version,
                "agent_principal_id": principal,
                "integration_branch": branch,
            },
            goal,
        )


_CommandHandler = Callable[[LeadershipCommandService, _CommandContext], Awaitable[_Outcome]]

_HANDLERS: dict[LeadCommandName, _CommandHandler] = {
    LeadCommandName.SET_WORK_LIMITS: LeadershipCommandService._set_work_limits,
    LeadCommandName.PAUSE_GOAL: LeadershipCommandService._pause_goal,
    LeadCommandName.RESUME_GOAL: LeadershipCommandService._resume_goal,
    LeadCommandName.CANCEL_GOAL: LeadershipCommandService._cancel_goal,
    LeadCommandName.REVOKE_DELEGATION: LeadershipCommandService._revoke_delegation,
    LeadCommandName.REQUEST_PERMISSION: LeadershipCommandService._request_permission,
    LeadCommandName.ANSWER_PERMISSION: LeadershipCommandService._answer,
    LeadCommandName.WAIT_FOR: LeadershipCommandService._wait_for,
    LeadCommandName.REQUEST_PLAN: LeadershipCommandService._plan,
    LeadCommandName.REVISE_PLAN: LeadershipCommandService._plan,
    LeadCommandName.START_BATCH: LeadershipCommandService._start_work,
    LeadCommandName.START_TASK: LeadershipCommandService._start_work,
    LeadCommandName.CANCEL_TASK: LeadershipCommandService._cancel_task,
    LeadCommandName.ACCEPT_RESULT: LeadershipCommandService._accept_result,
    LeadCommandName.AMEND_GOAL: LeadershipCommandService._amend_goal,
    LeadCommandName.PROPOSE_COMPLETION: LeadershipCommandService._propose_completion,
}


def _lifecycle_gate(ctx: _CommandContext) -> _Outcome | None:
    """Refuse commands the goal's lifecycle does not admit; None lets them through."""
    name, goal = ctx.name, ctx.goal
    handoff = goal.constraints.get("restart_handoff")
    if (
        name is LeadCommandName.CANCEL_GOAL
        and isinstance(handoff, dict)
        and handoff.get("source_event_id") == ctx.command.payload.get("restart_from_event_id")
    ):
        return _Outcome(CommandStatus.DUPLICATE, "duplicate", handoff, goal)
    if goal.lifecycle == "parked" and name not in READ_COMMANDS:
        return _Outcome(CommandStatus.DENIED, "goal_parked", {}, goal)
    if goal.lifecycle in _TERMINAL and name not in READ_COMMANDS:
        return _Outcome(CommandStatus.DENIED, "goal_terminal", {}, goal)
    if goal.constraints.get("pending_close") and name not in READ_COMMANDS | {
        LeadCommandName.CLOSE_GOAL
    }:
        return _Outcome(CommandStatus.WAITING, "pending_close", {}, goal)
    if goal.lifecycle == "paused" and name not in _PAUSED_ADMITTED:
        return _Outcome(CommandStatus.DENIED, "goal_paused", {}, goal)
    return None


async def _work_admission_gate(ctx: _CommandContext) -> _Outcome | None:
    """Hold back planning and work while an amendment or wait is outstanding."""
    name, goal = ctx.name, ctx.goal
    if name is LeadCommandName.PROPOSE_COMPLETION and (
        goal.constraints.get("pending_amendment") or goal.constraints.get("queued_amendment")
    ):
        return _Outcome(CommandStatus.DENIED, "amendment_pending", {}, goal)
    if name not in _WORK_ADMISSION_COMMANDS:
        return None
    if goal.lifecycle == "waiting" and name is LeadCommandName.WAIT_FOR:
        # Already waiting: the lead agrees to wait. Denying it turned the
        # wait into an owner question and lost the reason (pilot 2026-10-24).
        return _Outcome(CommandStatus.WAITING, None, {"already_waiting": True}, goal)
    if goal.lifecycle == "waiting" and not await _waiting_plan_permitted(ctx):
        return _Outcome(CommandStatus.DENIED, "goal_waiting", {}, goal)
    if goal.constraints.get("pending_amendment"):
        return _Outcome(CommandStatus.DENIED, "amendment_pending", {}, goal)
    return None


async def _waiting_plan_permitted(ctx: _CommandContext) -> bool:
    planning = ctx.name in {LeadCommandName.REQUEST_PLAN, LeadCommandName.REVISE_PLAN}
    from vuzol.storage.models import TransactionalOutbox

    chosen = ctx.command.payload.get("source_event_id")
    key = uuid.UUID(str(chosen)) if chosen else ctx.claim.wakeup_id if ctx.claim else None
    source = await ctx.session.get(TransactionalOutbox, key) if key else None
    # A finished CI run is new evidence for a lead stopped only for lack of it.
    new_ci_result = (
        ctx.goal.waiting_reason == "continuation_without_progress"
        and ctx.claim is not None
        and key == ctx.claim.wakeup_id
        and source is not None
        and source.payload.get("wakeup_kind") == "github_ci_finished"
    )
    return planning and (
        new_ci_result
        or ctx.goal.waiting_reason == "plan_approval"
        or ctx.actor.kind is ActorKind.HUMAN
        or (
            source is not None
            and source.payload.get("wakeup_kind")
            in {"owner_message", "plan_requested", "planning_requested"}
        )
    )


async def _owner_request_denied(ctx: _CommandContext) -> _Outcome | None:
    """Deny an agent acting without an owner message or answer behind its wakeup."""
    from vuzol.storage.models import TransactionalOutbox

    claim = ctx.claim
    source = await ctx.session.get(TransactionalOutbox, claim.wakeup_id) if claim else None
    answer = ctx.goal.constraints.get("owner_answer")
    answered = (
        # Live 2026-12-22: the owner answered the lead's question, and the skip it asked
        # about was refused because the answer arrives as a resume, not as a message.
        source is not None
        and isinstance(answer, dict)
        and not answer.get("superseded")
        and answer.get("scope_revision") == ctx.goal.scope_revision
        and answer.get("wakeup_key") == source.idempotency_key
    )
    if (
        ctx.actor.kind is not ActorKind.HUMAN
        and not answered
        and (source is None or source.payload.get("wakeup_kind") != "owner_message")
    ):
        return _Outcome(CommandStatus.DENIED, "owner_request_required", {}, ctx.goal)
    return None


async def _apply_vocabulary(ctx: _CommandContext) -> _Outcome:
    from vuzol.leadership.vocabulary import apply_vocabulary_command

    changed = await apply_vocabulary_command(ctx.session, ctx.goal, ctx.command)
    _bump(ctx.goal, ctx.actor)
    return _Outcome(CommandStatus.APPLIED, None, {**changed, "version": ctx.goal.version}, ctx.goal)


async def _apply_memory(ctx: _CommandContext) -> _Outcome:
    from vuzol.leadership.notebooks import apply_memory_command

    note = await apply_memory_command(ctx.session, ctx.goal, ctx.command)
    _bump(ctx.goal, ctx.actor)
    return _Outcome(
        CommandStatus.APPLIED,
        None,
        {"note_id": str(note.id), "version": ctx.goal.version},
        ctx.goal,
    )


async def _apply_queue(ctx: _CommandContext) -> _Outcome:
    from vuzol.leadership.task_queue import drop_queued_task, queue_task
    from vuzol.storage.models import TransactionalOutbox

    session, goal, payload = ctx.session, ctx.goal, ctx.command.payload
    if ctx.name is LeadCommandName.QUEUE_TASK:
        chosen = payload.get("source_event_id")
        key = uuid.UUID(str(chosen)) if chosen else ctx.claim.wakeup_id if ctx.claim else None
        source = await session.get(TransactionalOutbox, key) if key else None
        item, place = await queue_task(session, goal, source, str(payload.get("summary", "")))
        body = {"queue_id": str(item.id), "place": place}
    else:
        item = await drop_queued_task(session, goal, str(payload.get("queue_id", "")))
        body = {"queue_id": str(item.id), "state": item.state}
    return _Outcome(CommandStatus.APPLIED, None, body, goal)


async def _propose_server_op(ctx: _CommandContext) -> _Outcome:
    from vuzol.leadership.server_ops import propose_server_op

    request = await propose_server_op(ctx.uow, ctx.goal, ctx.command.payload)
    body = {"server_op_request_id": str(request.id), "state": request.state}
    return _Outcome(CommandStatus.APPLIED, None, body, ctx.goal)


async def _park_goal(ctx: _CommandContext) -> _Outcome:
    from vuzol.leadership.parking import park_goal

    denied = await _owner_request_denied(ctx)
    if denied is not None:
        return denied
    parked = await park_goal(ctx.uow, ctx.goal, actor_id=ctx.actor.subject)
    return _Outcome(CommandStatus.APPLIED, None, {**parked, "version": ctx.goal.version}, ctx.goal)


async def _close_goal(ctx: _CommandContext) -> _Outcome:
    from vuzol.leadership.tasks import accepted_applies
    from vuzol.storage.types import USER_TERMINAL_TASK_STATUSES

    denied = await _owner_request_denied(ctx)
    if denied is not None:
        return denied
    goal = ctx.goal
    applying = [
        str(task.id)
        for task, _ in await accepted_applies(ctx.session, goal)
        if task.status not in USER_TERMINAL_TASK_STATUSES
    ]
    if applying or goal.constraints.get("pending_close"):
        # Live 2026-11-23: accept_result queues the apply; closing cancelled it.
        if not goal.constraints.get("pending_close"):
            goal.constraints = {
                **goal.constraints,
                "pending_close": {"task_ids": applying, "reason": ctx.command.reason},
            }
        goal.wakeup_condition = {
            "kind": "package",
            "package_id": str(goal.current_package_id),
        }
        return _transition(goal, ctx.actor, "waiting", "pending_close", CommandStatus.WAITING)
    return await _finish_close(ctx.session, goal, ctx.actor, reason=ctx.command.reason)


async def _skip_item(ctx: _CommandContext) -> _Outcome:
    from vuzol.leadership.skip import skip_goal_item

    goal = ctx.goal
    # With nothing to skip there is nothing to ask the owner about.
    package = (
        await ctx.session.get(WorkPackage, goal.current_package_id)
        if goal.current_package_id
        else None
    )
    if package is None or package.managed_goal_id != goal.id:
        return _Outcome(CommandStatus.DENIED, "no_active_package", {}, goal)
    if (
        package.status not in {WorkPackageStatus.RUNNING, WorkPackageStatus.PAUSED}
        or package.cursor_ordinal is None
        or package.running_revision_id is None
    ):
        return _Outcome(CommandStatus.DENIED, "no_skippable_item", {}, goal)
    # Leaving work undone is the owner's call, never the lead's own.
    denied = await _owner_request_denied(ctx)
    if denied is not None:
        return denied
    skipped = await skip_goal_item(
        ctx.uow, ctx.goal, actor_type=ctx.actor.kind.value, actor_id=ctx.actor.subject
    )
    _bump(ctx.goal, ctx.actor)
    return _Outcome(CommandStatus.APPLIED, None, {**skipped, "version": ctx.goal.version}, ctx.goal)


async def _resume_satisfied_wait(ctx: _CommandContext, package: WorkPackage) -> _Outcome:
    session, goal, actor = ctx.session, ctx.goal, ctx.actor
    ready_identity = f"{package.id}:{package.version}"
    if goal.constraints.get("last_ready_wait") == ready_identity:
        outcome = _transition(
            goal, actor, "waiting", "wait_without_new_evidence", CommandStatus.WAITING
        )
        await request_owner_recovery(session, goal, "wait_without_new_evidence")
        return outcome
    goal.constraints = {**goal.constraints, "last_ready_wait": ready_identity}
    goal.wakeup_condition = None
    _transition(
        goal,
        actor,
        "active" if has_owner_mandate(goal) else "draft",
        None,
        CommandStatus.APPLIED,
    )
    await enqueue_goal_wakeup(
        session,
        goal_id=goal.id,
        idempotency_key=resume_wakeup_key(goal.id, goal.fence_epoch),
        package_id=package.id,
        kind="wait_ready",
    )
    return _Outcome(
        CommandStatus.APPLIED,
        "already_satisfied",
        {"version": goal.version},
        goal,
    )


async def _complete_goal(ctx: _CommandContext, covered: list[str]) -> _Outcome:
    from vuzol.leadership.jobs import cancel_goal_jobs

    goal = ctx.goal
    await cancel_goal_jobs(ctx.session, goal_id=goal.id)
    goal.constraints = {
        key: value for key, value in goal.constraints.items() if key != "rework_from_head"
    }
    previous = goal.lifecycle
    goal.lifecycle = "completed"
    goal.waiting_reason = None
    goal.lease_owner = None
    goal.lease_until = None
    _bump(goal, ctx.actor)
    _event(
        ctx.session,
        goal,
        ctx.actor,
        "managed_goal.completion_proposed",
        previous,
        goal.lifecycle,
        extra={"covered": list(covered)},
    )
    return _Outcome(
        CommandStatus.APPLIED,
        None,
        {
            "version": goal.version,
            "lifecycle": goal.lifecycle,
            "covered": list(covered),
        },
        goal,
    )


def _decision(
    actor: Actor,
    name: LeadCommandName,
    command: LeadCommand,
    goal: ManagedGoal | None,
    delegation: GoalDelegation | None,
    feature_enabled: bool,
) -> PolicyDecision:
    now = datetime.now(UTC)
    actions: frozenset[str] = frozenset()
    revoked = False
    expired = False
    policy_revision = None
    delegation_project = None
    delegation_principal = None
    if delegation is not None:
        actions = frozenset(str(item) for item in delegation.allowed_actions)
        revoked = delegation.revoked_at is not None
        expired = delegation_is_expired(delegation.expires_at, now=now)
        policy_revision = delegation.policy_revision
        delegation_project = delegation.project_id
        delegation_principal = delegation.agent_principal_id
    if command.name in {"propose_batch", "propose_plan"} and not actions.intersection(
        {"propose_batch", "propose_plan"}
    ):
        return PolicyDecision(False, "denied", "action_not_delegated")
    return authorize(
        actor,
        name,
        feature_enabled=feature_enabled,
        project_id=command.project_id,
        goal_project_id=None if goal is None else goal.project_id,
        goal_owner_user_id=None if goal is None else goal.owner_user_id,
        delegation_project_id=delegation_project,
        delegation_agent_principal_id=delegation_principal,
        delegation_actions=actions,
        delegation_revoked=revoked,
        delegation_expired=expired,
        delegation_policy_revision=policy_revision,
    )


def _version_problem(
    name: LeadCommandName, command: LeadCommand, goal: ManagedGoal | None
) -> str | None:
    if name is LeadCommandName.ENABLE_MANAGED_GOAL or name in READ_COMMANDS:
        if (
            name in READ_COMMANDS
            and command.expected_version is not None
            and goal is not None
            and command.expected_version != goal.version
        ):
            return "stale_version"
        return None
    if goal is None:
        return None
    if command.expected_version is None:
        return "version_required"
    if command.expected_version != goal.version:
        return "stale_version"
    return None


async def _finish_close(
    session: AsyncSession, goal: ManagedGoal, actor: Actor, *, reason: str
) -> _Outcome:
    from vuzol.leadership.acceptance import queue_close
    from vuzol.leadership.jobs import cancel_goal_jobs
    from vuzol.leadership.retrospective import enqueue_retrospective

    await cancel_goal_jobs(session, goal_id=goal.id)
    await _settle_children(session, goal, actor, stop=True)
    goal.wakeup_condition = None
    outcome = _transition(goal, actor, "cancelled", "closed_by_owner", CommandStatus.APPLIED)
    await enqueue_retrospective(
        session, goal, outcome="cancelled", reason=reason or "closed_by_owner"
    )
    queue_close(session, goal)
    return outcome


_SNAPSHOT_UNREADABLE = (
    "Не удалось прочитать итоговые файлы коммита, поэтому проверить цель автоматически не вышло."  # noqa: RUF001
)
_VERIFICATION_NO_VERDICT = "Автоматическая проверка цели уже запускалась, но вердикта не дала."


async def _pending_observations(
    session: AsyncSession, goal: ManagedGoal, head: str
) -> list[dict[str, Any]]:
    rows = await session.scalars(
        select(ManagedGoalEvidence.observation).where(
            ManagedGoalEvidence.goal_id == goal.id,
            ManagedGoalEvidence.scope_revision == goal.scope_revision,
            ManagedGoalEvidence.result_commit == head,
            ManagedGoalEvidence.checker == PENDING_CHECKER,
        )
    )
    return [item for item in rows if isinstance(item, dict)]


async def _wakeup_finished(session: AsyncSession, key: str) -> bool:
    from vuzol.storage.models import TransactionalOutbox
    from vuzol.storage.types import DeliveryStatus

    status = await session.scalar(
        select(TransactionalOutbox.status).where(
            TransactionalOutbox.destination == "project_lead",
            TransactionalOutbox.idempotency_key == key,
        )
    )
    return status is not None and status not in {DeliveryStatus.PENDING, DeliveryStatus.LEASED}


async def finish_pending_close(session: AsyncSession, goal: ManagedGoal) -> bool:
    """Finish the saved owner request under the goal lock, without another lead turn."""
    from vuzol.leadership.tasks import accepted_applies
    from vuzol.storage.types import USER_TERMINAL_TASK_STATUSES, StepStatus

    pending = goal.constraints.get("pending_close")
    if not pending or goal.lifecycle in _TERMINAL:
        return False
    applies = await accepted_applies(session, goal)
    if any(task.status not in USER_TERMINAL_TASK_STATUSES for task, _ in applies):
        return False
    failed = [
        str(task.id)
        for task, step in applies
        if str(task.id) in pending["task_ids"]
        and (step is None or step.status is not StepStatus.COMPLETED)
    ]
    actor = Actor(ActorKind.HUMAN, str(goal.owner_user_id), "worker")
    await _finish_close(session, goal, actor, reason=pending["reason"])
    goal.constraints = {k: v for k, v in goal.constraints.items() if k != "pending_close"}
    if failed:
        goal.constraints = {**goal.constraints, "close_failed_applies": failed}
    await enqueue_goal_status(session, goal)
    return True


def _transition(
    goal: ManagedGoal,
    actor: Actor,
    lifecycle: str,
    reason: str | None,
    status: CommandStatus,
) -> _Outcome:
    previous = goal.lifecycle
    goal.lifecycle = lifecycle
    goal.waiting_reason = reason
    if lifecycle in {"paused", "waiting", "cancelled"}:
        goal.lease_owner = None
        goal.lease_until = None
    _bump(goal, actor)
    return _Outcome(
        status,
        reason,
        {"version": goal.version, "lifecycle": goal.lifecycle, "previous": previous},
        goal,
    )


async def _resume_after_ci_result(session: AsyncSession, goal: ManagedGoal) -> None:
    """Lift the no-progress stop and restart its count; the caller bumps the version."""
    from vuzol.leadership.persistence import has_owner_mandate
    from vuzol.telegram.attention import sync_goal_attention

    goal.lifecycle = "active" if has_owner_mandate(goal) else "draft"
    goal.waiting_reason = None
    goal.wakeup_condition = None
    goal.constraints = {k: v for k, v in goal.constraints.items() if k != "continuation"}
    await sync_goal_attention(session, goal)
    await enqueue_goal_status(session, goal)


def _bump(goal: ManagedGoal, actor: Actor) -> None:
    del actor
    goal.version += 1
    goal.fence_epoch += 1


async def goal_card_view(
    session: AsyncSession, goal: ManagedGoal, delegation: GoalDelegation
) -> dict[str, Any]:
    """Projection delivered to the owner. It includes the checker result, not a plan id."""

    body = _view(LeadCommandName.GET_GOAL, goal, delegation)
    body.update(await _goal_projection(session, goal))
    return body


async def _answer_permission(
    session: AsyncSession, actor: Actor, command: LeadCommand, goal: ManagedGoal
) -> _Outcome:
    answer = str(command.payload.get("answer") or "").strip()
    if not answer:
        return _Outcome(CommandStatus.DENIED, "answer_required", {}, goal)
    condition = goal.wakeup_condition if isinstance(goal.wakeup_condition, dict) else {}
    question = condition.get("question")
    if condition.get("kind") != "owner" or not isinstance(question, str) or not question.strip():
        given = goal.constraints.get("owner_answer")
        if (
            isinstance(given, dict)
            and given.get("answer") == answer
            and given.get("question_version") == command.payload.get("question_version")
            and given.get("scope_revision") == goal.scope_revision
        ):
            # A second tap on the same button (live 2026-12-21): the answer is already in.
            return _Outcome(CommandStatus.DUPLICATE, "duplicate", {"version": goal.version}, goal)
        return _Outcome(CommandStatus.DENIED, "question_closed", {}, goal)
    if condition.get("scope_revision") != goal.scope_revision:
        return _Outcome(CommandStatus.DENIED, "question_revision_mismatch", {}, goal)
    if command.payload.get("question_version") != condition.get("asked_version"):
        return _Outcome(CommandStatus.STALE, "question_version_mismatch", {}, goal)
    constraints = dict(goal.constraints)
    constraints["owner_answer"] = {
        "answer": answer,
        "question": question.strip(),
        "scope_revision": goal.scope_revision,
        "question_version": condition.get("asked_version"),
        "version": goal.version,
        **(
            {"restart_from_event_id": condition["restart_from_event_id"]}
            if condition.get("restart_from_event_id")
            else {}
        ),
    }
    goal.constraints = constraints
    goal.wakeup_condition = None
    if goal.lifecycle == "paused":
        _bump(goal, actor)
        # A routing answer needs a lead turn even though the goal stays paused.
        if condition.get("restart_from_event_id"):
            await enqueue_goal_wakeup(
                session,
                goal_id=goal.id,
                idempotency_key=resume_wakeup_key(goal.id, goal.fence_epoch),
                package_id=goal.current_package_id,
                kind="owner_routing_answer",
            )
        return _Outcome(
            CommandStatus.APPLIED,
            None,
            {"version": goal.version, "lifecycle": goal.lifecycle},
            goal,
        )
    outcome = _transition(
        goal, actor, "active" if has_owner_mandate(goal) else "draft", None, CommandStatus.APPLIED
    )
    wakeup_key = resume_wakeup_key(goal.id, goal.fence_epoch)
    if actor.kind is ActorKind.HUMAN:
        # Binds the one lead turn this answer causes to the owner's word.
        goal.constraints = {
            **goal.constraints,
            "owner_answer": {**goal.constraints["owner_answer"], "wakeup_key": wakeup_key},
        }
    await enqueue_goal_wakeup(
        session,
        goal_id=goal.id,
        idempotency_key=wakeup_key,
        package_id=goal.current_package_id,
        kind="resume",
    )
    return outcome


async def enqueue_goal_status(session: AsyncSession, goal: ManagedGoal) -> None:
    from vuzol.leadership.card import render_goal_card
    from vuzol.leadership.telegram_commands import goal_status_buttons
    from vuzol.telegram.attention import sync_goal_attention
    from vuzol.telegram.projections import enqueue_chat_notice

    delegation = await session.get(GoalDelegation, goal.delegation_id)
    if delegation is None:
        return
    view = await goal_card_view(session, goal, delegation)
    text = render_goal_card(view)
    await sync_goal_attention(session, goal, completion_confirmed=view["completion_confirmed"])
    await enqueue_chat_notice(
        session,
        chat_id=goal.source_chat_id,
        thread_id=goal.source_thread_id,
        key=f"lead:state:{goal.id}:{goal.version}",
        text=text,
        markdown=True,
        projection_role=f"ls:{goal.id.hex}",
        revision=goal.version,
        callback_buttons=goal_status_buttons(goal),
    )
    if goal.lifecycle in {"completed", "cancelled"}:
        from vuzol.leadership.acceptance import acceptance_ready
        from vuzol.leadership.telegram_commands import final_card_buttons

        # The finished card is the owner's one decision on the goal: it arrives at the
        # bottom of the topic and is edited in place once accepted.
        await enqueue_chat_notice(
            session,
            chat_id=goal.source_chat_id,
            thread_id=goal.source_thread_id,
            key=f"lead:finished:{goal.id}:{goal.version}",
            text=text,
            markdown=True,
            projection_role=f"lf:{goal.id.hex}",
            revision=goal.version,
            callback_buttons=final_card_buttons(goal, ready=await acceptance_ready(session, goal)),
        )
        from vuzol.leadership.parking import parked_goals

        for parked in (await parked_goals(session, goal.project_id))[:3]:
            # A parked goal waits for the owner; remind once, when the topic frees up.
            request = " ".join(parked.original_request.split())
            await enqueue_chat_notice(
                session,
                chat_id=parked.source_chat_id,
                thread_id=parked.source_thread_id,
                key=f"lead:parked-reminder:{goal.id}:{parked.id}",
                text=(
                    "🅿️ Есть отложенная цель: «"
                    + (request[:160] + "…" if len(request) > 160 else request)
                    + "». Вернуться к ней?"
                ),
                projection_role=f"lr:{parked.id.hex}",
                revision=1,
                callback_buttons=((("▶️ Вернуться", f"v1:lg:{parked.version}:unpark"),),),
            )


async def _enqueue_owner_question(
    session: AsyncSession, goal: ManagedGoal, question: str, version: int
) -> None:
    from vuzol.leadership.card import render_question
    from vuzol.leadership.telegram_commands import question_buttons
    from vuzol.telegram.projections import enqueue_chat_notice

    await enqueue_chat_notice(
        session,
        chat_id=goal.source_chat_id,
        thread_id=goal.source_thread_id,
        key=f"lead:question:{goal.id}:{version}",
        text=render_question(
            question,
            version,
            has_options=bool(question_buttons(goal)),
            model_failure="model_failure" in (goal.wakeup_condition or {}),
        ),
        markdown=True,
        projection_role=f"lq:{goal.id.hex}:{version}",
        revision=version,
        callback_buttons=question_buttons(goal),
    )
    await enqueue_goal_status(session, goal)


_STEP_NAMES = {
    "interpret": "разбора задачи",
    "prepare_context": "подготовки",
    "prepare_worktree": "подготовки",
    "plan": "планирования",
    "execute_code": "работы исполнителя",
    "execute_agent": "работы исполнителя",
    "validate": "проверок",
    "review": "ревью",
    "approval": "приёмки",
    "apply_result": "применения результата",
    "publish_static": "публикации",
    "finalize": "завершения",
}
_FAILURES = {
    "shutdown_cancelled": "сервис обновлялся во время {step}",
    "lease_expired_attempts_exhausted": "несколько попыток {step} не успели завершиться",
    "provider_unavailable": "модель была недоступна во время {step}",
    "provider_request_invalid": "модель отклонила запрос во время {step}",
    "budget_exhausted": "закончился бюджет пункта во время {step}",
    "executor_blocked": "исполнитель сообщил, что не может выполнить задачу",
    "no_compatible_profile": "нет подходящей модели для {step}",
    "approved_result_not_applied": "одобренный результат не удалось применить",
    "reviewer_output_invalid": "модель-ревьюер несколько раз ответила в неверном формате",
    "independent_review_required": "независимое ревью не дало заключения",
    "lease_expired_unknown_effects": (
        "связь с исполнителем пропала во время {step}, и неясно, что он успел сделать"  # noqa: RUF001
    ),
    "provider_attempts_exhausted": "модель не ответила после нескольких попыток во время {step}",
    "quota_exhausted": "закончилась квота модели во время {step}",
    "rate_limited": "модель ограничила частоту запросов во время {step}",
    "timeout": "время на этап {step} вышло",
    "authentication": "нет доступа к модели для {step}",
    "review_changes_required": "ревью нашло недочёты, автоматические исправления не помогли",
    "review_blocked": "ревью запретило принимать этот результат",
    "validation_gate_failed": "проверки проекта не прошли, автоматические исправления не помогли",
    "validation_proof_missing": (
        "нет подтверждения результата: система не увидела ни новых данных, ни завершённого "
        "прогона, ни выполненной операции"
    ),
    "validation_ops_changed_repository": "операция на сервере не должна менять файлы проекта",
    "validation_empty_change": "исполнитель ничего не изменил в файлах проекта",
    "validation_prohibited_path": "исполнитель изменил файлы, которые менять нельзя",
    "validation_environment_missing_tool": "в среде проверок не хватает нужной программы",
}


def step_stop_text(step: Step) -> str:
    """What stopped this step, in the owner's words."""
    where = _STEP_NAMES.get(step.step_type, "работы")
    why = _FAILURES.get(step.failure_category or "", "не завершился на этапе {step}")
    return why.format(step=where)


async def task_stop_text(session: AsyncSession, task_id: uuid.UUID) -> str | None:
    from vuzol.storage.models import Run
    from vuzol.storage.types import StepStatus

    step = await session.scalar(
        select(Step)
        .join(Run, Run.id == Step.run_id)
        .where(
            Run.task_id == task_id,
            Step.status.in_((StepStatus.BLOCKED, StepStatus.FAILED)),
            Step.failure_category.in_(tuple(_FAILURES)),
        )
        .order_by(Step.updated_at.desc())
        .limit(1)
    )
    return None if step is None else step_stop_text(step)


def _quoted_title(task: Task) -> str:
    from vuzol.leadership.text import short_owner_text

    title = short_owner_text(task.task_draft.get("task_summary") or task.original_text, 90)
    return f" «{title}»" if title else ""


async def _stopped_item_question(session: AsyncSession, goal: ManagedGoal) -> str | None:
    """Say which item stopped, why, and which button continues it."""
    from vuzol.leadership.text import short_owner_text
    from vuzol.storage.models import PlanRevision, Run
    from vuzol.storage.types import StepStatus, WorkPackagePauseReason
    from vuzol.telegram.work_package_projections import package_retry_available

    package = (
        await session.get(WorkPackage, goal.current_package_id) if goal.current_package_id else None
    )
    if (
        package is None
        or package.status is not WorkPackageStatus.PAUSED
        or package.pause_reason
        not in {WorkPackagePauseReason.ITEM_BLOCKED, WorkPackagePauseReason.ITEM_FAILED}
    ):
        return None
    revision = (
        await session.get(PlanRevision, package.head_revision_id)
        if package.head_revision_id
        else None
    )
    items = [] if revision is None else revision.immutable_body.get("items", [])
    ordinal = package.cursor_ordinal
    item = next((i for i in items if i.get("ordinal") == ordinal), None)
    step = (
        None
        if package.last_failure_task_id is None
        else await session.scalar(
            select(Step)
            .join(Run, Run.id == Step.run_id)
            .where(
                Run.task_id == package.last_failure_task_id,
                Step.status.in_((StepStatus.BLOCKED, StepStatus.FAILED)),
            )
            .order_by(Step.updated_at.desc())
            .limit(1)
        )
    )
    name = "пункт"
    if ordinal is not None:
        name = f"Пункт {ordinal} из {len(items)}" if items else f"Пункт {ordinal}"
    if item is not None and (item.get("summary") or item.get("goal")):
        name += f" «{short_owner_text(item.get('summary') or item['goal'], 90)}»"
    why = "не завершился" if step is None else step_stop_text(step)
    if await package_retry_available(session, package):
        action = (
            "Карточка плана сразу над этим сообщением: «Повторить» запустит пункт заново, "
            "«Перепланировать» попросит новый план. Или напиши, что сделать иначе."
        )
    else:
        action = (
            "Этот пункт повторить нельзя: в карточке плана над этим сообщением можно "
            "перепланировать или завершить работу. Или напиши, что сделать иначе."
        )
    return f"{name} остановился: {why}. {action}"


async def _last_lead_context(session: AsyncSession, goal: ManagedGoal) -> str:
    """Why the lead stalled, in the owner's words: the snapshot problem, else its last reply."""
    from vuzol.leadership.persistence import LeadershipTurn
    from vuzol.leadership.text import short_owner_text

    head = await _current_head(session, goal)
    if head is not None and any(
        item.get("capture_error") for item in await _pending_observations(session, goal, head)
    ):
        return f"{_SNAPSHOT_UNREADABLE} "
    decision = await session.scalar(
        select(LeadershipTurn.decision)
        .where(
            LeadershipTurn.goal_id == goal.id,
            LeadershipTurn.status == "applied",
            LeadershipTurn.decision.is_not(None),
        )
        .order_by(LeadershipTurn.created_at.desc())
        .limit(1)
    )
    reply = decision.get("reply") if isinstance(decision, dict) else None
    if isinstance(reply, str) and reply.strip():
        return f"Последнее, что он написал: «{short_owner_text(reply, width=300)}». "
    return ""


async def request_owner_recovery(
    session: AsyncSession,
    goal: ManagedGoal,
    reason: str,
    *,
    failure_category: str | None = None,
    retries: int = 0,
    profile_id: str | None = None,
    tried_profiles: tuple[str, ...] = (),
    retry_at: datetime | None = None,
    blocking_task: Task | None = None,
) -> None:
    from vuzol.leadership.card import model_failure_text, reason_text
    from vuzol.storage.models import TransactionalOutbox
    from vuzol.storage.types import DeliveryStatus

    model_text = model_failure_text(
        reason,
        category=failure_category,
        retries=retries,
        profile_id=profile_id,
        tried_profiles=tried_profiles,
        retry_at=retry_at,
    )
    stopped = None if model_text else await _stopped_item_question(session, goal)
    if stopped is not None:
        assert goal.current_package_id is not None
        # Live pilot: the card with "Повторить" was far up the topic, and the
        # question only said "уточни следующий шаг". Show both together.
        session.add(
            TransactionalOutbox(
                destination="work_package_projection",
                operation_type="repost_plan",
                linked_entity_type="work_package",
                linked_entity_id=goal.current_package_id,
                idempotency_key=f"wp:repost:recovery:{goal.id}:{goal.version}",
                payload={"package_id": str(goal.current_package_id)},
                status=DeliveryStatus.PENDING,
            )
        )
    if model_text:
        question = model_text
    elif stopped is not None:
        question = stopped
        if reason == "repeated_block":
            question = f"{reason_text(reason)} {stopped}"
    elif blocking_task is not None:
        question = (
            "Новую задачу не запустить: в проекте не закрыта другая задача"
            f"{_quoted_title(blocking_task)}. "
            "Закрой её, потом напиши «продолжай»."
        )
    elif reason == "continuation_without_progress":
        question = (
            "Руководитель несколько ходов подряд ничего не запустил и остановился, "
            "чтобы не ходить по кругу. "
            f"{await _last_lead_context(session, goal)}"
            "Напиши, что делать: например, «запусти следующий шаг», "
            "«покажи, что осталось» или «закрой цель»."
        )
    elif reason == "lead_inference_reconciliation":
        question = (
            "Прошлый запрос к модели прервался (например, при перезапуске службы) — "
            "повтор не запускался. Напиши «продолжай», чтобы запустить его заново."  # noqa: RUF001
        )
    else:
        question = (
            f"{reason_text(reason)} Напиши, что делать: например, «запусти следующий шаг», "
            "«покажи, что осталось» или «закрой цель»."
        )
    goal.wakeup_condition = {
        "kind": "owner",
        "question": question,
        "scope_revision": goal.scope_revision,
        "asked_version": goal.version,
        **(
            {
                "model_failure": {
                    "category": failure_category,
                    "retries": retries,
                    **({"profile_id": profile_id} if profile_id else {}),
                    **({"tried_profiles": list(tried_profiles)} if tried_profiles else {}),
                    **({"retry_at": retry_at.isoformat()} if retry_at is not None else {}),
                }
            }
            if model_text
            else {}
        ),
    }
    await _enqueue_owner_question(session, goal, question, goal.version)


async def planning_queued(session: AsyncSession, goal: ManagedGoal) -> bool:
    """A plan was just asked for. A leased request is being answered in this transaction."""
    from vuzol.storage.models import TransactionalOutbox
    from vuzol.storage.types import DeliveryStatus

    return bool(
        await session.scalar(
            select(TransactionalOutbox.id)
            .where(
                TransactionalOutbox.destination == "project_lead",
                TransactionalOutbox.linked_entity_id == goal.id,
                TransactionalOutbox.payload["wakeup_kind"].as_string() == "plan_requested",
                TransactionalOutbox.status == DeliveryStatus.PENDING,
            )
            .limit(1)
        )
    )


async def _goal_projection(session: AsyncSession, goal: ManagedGoal) -> dict[str, Any]:
    from vuzol.leadership.card import open_question, owner_answer_text
    from vuzol.leadership.execution_view import execution_snapshot

    package = None
    if goal.current_package_id is not None:
        package = await session.get(WorkPackage, goal.current_package_id)
    assessment = await assess_completion(session, goal)
    question = open_question(goal.wakeup_condition)
    if assessment.covered:
        result = "покрыто: " + ", ".join(
            str(item["description"]) for item in goal.criteria if item["id"] in assessment.covered
        )
        if package is not None and package.integration_head_commit:
            result += f"; commit {package.integration_head_commit[:12]}"
    elif package is not None and package.integration_head_commit:
        result = f"{package.integration_head_commit[:12]}, доказательств нет"
    else:
        result = "доказательств нет"
    package_line = None if package is None else f"{package.status.value} {str(package.id)[:8]}"
    from vuzol.storage.models import PlanRevisionItem
    from vuzol.telegram.work_package_projections import item_statuses

    progress: list[dict[str, Any]] = []
    revision_body: Mapping[str, Any] = {}
    if package is not None:
        from vuzol.storage.models import PlanRevision

        revision = (
            await session.get(PlanRevision, package.head_revision_id)
            if package.head_revision_id
            else None
        )
        revision_body = {} if revision is None else revision.immutable_body
        raw_by_ordinal = {
            int(item["ordinal"]): item
            for item in revision_body.get("items", [])
            if isinstance(item, dict) and isinstance(item.get("ordinal"), int)
        }
        rows = await session.execute(
            select(PlanRevisionItem.summary, PlanRevisionItem.item_id, PlanRevisionItem.ordinal)
            .where(PlanRevisionItem.plan_revision_id == package.head_revision_id)
            .order_by(PlanRevisionItem.ordinal)
        )
        progress.clear()
        statuses = await item_statuses(session, package.id)
        for summary, item_id, ordinal in rows:
            status = statuses.get(item_id)
            raw_item = raw_by_ordinal.get(ordinal, {})
            entry: dict[str, Any] = {
                "summary": summary,
                "goal": raw_item.get("goal") or summary,
                "status": status.value if status else "planned",
            }
            for key in (
                "work_kind",
                "worker_profile",
                "target_node",
                "batch_profile",
                "batch_max_concurrency",
            ):
                if raw_item.get(key) is not None:
                    entry[key] = raw_item[key]
            progress.append(entry)
    exec_defaults = goal.constraints.get("execution_defaults")
    from vuzol.leadership.evidence import goal_outputs

    return {
        "request": current_request(goal),
        "scope": goal.scope_text,
        "criteria": list(goal.criteria),
        "goal_id": str(goal.id),
        "package_line": package_line,
        "package_title": None if package is None else package.title,
        "current_package_status": None if package is None else package.status.value,
        "execution": await execution_snapshot(session, goal.current_package_id),
        "progress": progress,
        "check": _final_check(goal, revision_body),
        "planning": await planning_queued(session, goal),
        "outputs": await goal_outputs(session, goal.id) if goal.lifecycle == "completed" else None,
        "result_commit": None if package is None else package.integration_head_commit,
        "completion_confirmed": assessment.satisfied,
        "next_operation": _next_operation(goal, package, question),
        "result_summary": result,
        "question": question,
        "question_version": (goal.wakeup_condition or {}).get("asked_version")
        if question
        else None,
        "owner_answer": owner_answer_text(goal.constraints),
        "owner_acceptance": goal.constraints.get("owner_acceptance"),
        "work_limits": goal.constraints.get("work_limits", {}),
        "covered": list(assessment.covered),
        "missing": list(assessment.missing),
        **({"execution_defaults": exec_defaults} if isinstance(exec_defaults, dict) else {}),
    }


def _final_check(goal: ManagedGoal, body: Mapping[str, Any]) -> str | None:
    """What the closing review looks at: the goal's own criterion, else the plan's last one."""
    stated = [
        str(item["description"])
        for item in goal.criteria
        if item.get("id") != "requested-outcome" and item.get("description")
    ]
    if stated:
        return stated[0]
    for item in reversed(body.get("items") or []):
        criteria = item.get("completion_criteria") or []
        if criteria:
            return str(criteria[0])
    return None


def _next_operation(goal: ManagedGoal, package: WorkPackage | None, question: str | None) -> str:
    if goal.lifecycle == "completed":
        return "цель закрыта"
    if goal.lifecycle == "cancelled":
        return "цель отменена"
    if question:
        return "ответ владельца"
    if goal.lifecycle == "paused":
        return "пауза"
    if package is not None:
        return f"пакет {package.status.value}"
    return "решение руководителя"


async def read_projection(
    session: AsyncSession, name: LeadCommandName, goal: ManagedGoal, delegation: GoalDelegation
) -> dict[str, Any]:
    """Shared pure projection for commands and in-turn read-only tools."""
    body = _view(name, goal, delegation)
    if name in {
        LeadCommandName.GET_GOAL,
        LeadCommandName.GET_RESULT,
        LeadCommandName.GET_PROJECT_STATE,
    }:
        from vuzol.leadership.tasks import task_context

        body.update(await _goal_projection(session, goal))
        body["task_control"] = await task_context(session, goal)
    return body


def _view(name: LeadCommandName, goal: ManagedGoal, delegation: GoalDelegation) -> dict[str, Any]:
    if name is LeadCommandName.GET_CAPABILITIES:
        return {
            "actions": sorted(
                set(delegation.allowed_actions)
                | {c.value for c in MEMORY_COMMANDS | JOB_COMMANDS | GITHUB_COMMANDS}
                | {LeadCommandName.PROPOSE_SERVER_OP.value, LeadCommandName.DELIVER_FILE.value}
            ),
            "integration_branch": goal.integration_branch,
            "environments": list(delegation.environments),
            "unsupported": ["deploy", "host_admin", "secrets"],
        }
    if name is LeadCommandName.GET_RESULT:
        return {
            "criteria": list(goal.criteria),
            "current_package_id": _uuid(goal.current_package_id),
            "lifecycle": goal.lifecycle,
        }
    return {
        "goal_id": str(goal.id),
        "project_id": goal.project_id,
        "lifecycle": goal.lifecycle,
        "version": goal.version,
        "scope_revision": goal.scope_revision,
        "fence_epoch": goal.fence_epoch,
        "waiting_reason": goal.waiting_reason,
        "model_failure": (goal.wakeup_condition or {}).get("model_failure"),
        "current_package_id": _uuid(goal.current_package_id),
        "integration_branch": goal.integration_branch,
    }


def _criteria(value: object) -> list[dict[str, str]]:
    if not isinstance(value, list) or not value:
        raise DomainError("criteria_required")
    seen: set[str] = set()
    criteria: list[dict[str, str]] = []
    for item in value:
        if not isinstance(item, dict):
            raise DomainError("criteria_invalid")
        criterion_id = str(item.get("id") or "")
        description = str(item.get("description") or "").strip()
        if _SLUG.fullmatch(criterion_id) is None or not description:
            raise DomainError("criteria_invalid")
        if criterion_id in seen:
            raise DomainError("criteria_invalid")
        seen.add(criterion_id)
        criteria.append({"id": criterion_id, "description": description})
    return criteria


def plan_draft_from_payload(payload: Mapping[str, Any]) -> PlanDraft:
    return _plan_draft(payload)


def _plan_draft(payload: Mapping[str, Any]) -> PlanDraft:
    raw = payload.get("plan")
    if not isinstance(raw, dict):
        raise DomainError("plan_required")
    items_raw = raw.get("items")
    if not isinstance(items_raw, list):
        raise DomainError("plan_required")
    # Reuse the revision parser; scope/commit bindings are supplied by server.
    from vuzol.discussion.service import _plan_from_revision_body

    for item in items_raw:
        if not isinstance(item, dict) or not isinstance(item.get("local_id"), str):
            raise DomainError("invalid_plan", "stable local_id is required")
        for field in ("summary", "goal", "expected_outcome", "allowed_scope"):
            if not isinstance(item.get(field), str) or not item[field].strip():
                raise DomainError("invalid_plan", f"{field} must be a non-empty string")
        for field in ("needs_approval", "derived"):
            if field in item and not isinstance(item[field], bool):
                raise DomainError("invalid_plan", f"{field} must be boolean")
        for field in ("completion_criteria", "dependencies", "out_of_scope", "trusted_checks"):
            values = item.get(field, [] if field in {"out_of_scope", "trusted_checks"} else None)
            if not isinstance(values, list) or any(not isinstance(value, str) for value in values):
                raise DomainError("invalid_plan", f"{field} must be a list of strings")
    return _plan_from_revision_body(raw)


async def _lock_goal(session: AsyncSession, command: LeadCommand) -> ManagedGoal | None:
    if command.name == LeadCommandName.ENABLE_MANAGED_GOAL.value:
        return None
    if command.goal_id is not None:
        return cast(
            ManagedGoal | None,
            await session.scalar(
                select(ManagedGoal).where(ManagedGoal.id == command.goal_id).with_for_update()
            ),
        )
    return cast(
        ManagedGoal | None,
        await session.scalar(
            select(ManagedGoal)
            .where(
                ManagedGoal.project_id == command.project_id,
                ManagedGoal.lifecycle.in_(LIVE_GOAL_LIFECYCLES),
            )
            .with_for_update()
        ),
    )


async def _receipt(
    session: AsyncSession, actor: Actor, idempotency_key: str
) -> LeadershipCommandReceipt | None:
    return cast(
        LeadershipCommandReceipt | None,
        await session.scalar(
            select(LeadershipCommandReceipt)
            .where(
                LeadershipCommandReceipt.actor_kind == actor.kind.value,
                LeadershipCommandReceipt.actor_subject == actor.subject,
                LeadershipCommandReceipt.idempotency_key == idempotency_key,
            )
            .with_for_update()
        ),
    )


def _duplicate_or_conflict(
    existing: LeadershipCommandReceipt,
    actor: Actor,
    command: LeadCommand,
    digest: str,
) -> CommandResult:
    if existing.payload_hash != digest or parse_command_name(
        existing.command_name
    ) != parse_command_name(command.name):
        return CommandResult(
            status=CommandStatus.DENIED.value,
            actor_kind=actor.kind.value,
            actor_subject=actor.subject,
            command_name=command.name,
            project_id=command.project_id,
            receipt_id=existing.id,
            goal_id=existing.goal_id,
            version=_version_of(existing.result),
            reason="idempotency_conflict",
            result={"original_status": existing.status},
        )
    return CommandResult(
        status=CommandStatus.DUPLICATE.value,
        actor_kind=actor.kind.value,
        actor_subject=actor.subject,
        command_name=existing.command_name,
        project_id=existing.project_id,
        receipt_id=existing.id,
        goal_id=existing.goal_id,
        version=_version_of(existing.result),
        reason="duplicate",
        result=dict(existing.result),
    )


async def _store(
    session: AsyncSession,
    actor: Actor,
    command: LeadCommand,
    digest: str,
    outcome: _Outcome,
    *,
    source_wakeup_id: uuid.UUID | None = None,
) -> CommandResult:
    goal_id = command.goal_id if outcome.goal is None else outcome.goal.id
    if outcome.result.get("goal_id"):
        goal_id = uuid.UUID(str(outcome.result["goal_id"]))
    receipt = LeadershipCommandReceipt(
        actor_kind=actor.kind.value,
        actor_subject=actor.subject,
        ingress_source=actor.ingress_source,
        command_name=command.name,
        project_id=command.project_id,
        goal_id=goal_id,
        expected_version=command.expected_version,
        idempotency_key=command.idempotency_key,
        payload_hash=digest,
        payload=dict(command.payload),
        contract_version=command.contract_version,
        status=outcome.status.value,
        result=dict(outcome.result),
        reason=outcome.reason,
    )
    session.add(receipt)
    await session.flush()
    from vuzol.leadership.notices import command_notice

    await command_notice(session, receipt, source_wakeup_id, outcome.goal)
    if outcome.goal is not None:
        if outcome.status is CommandStatus.APPLIED and command.name in {
            "resume_goal",
            "answer_permission",
            "amend_goal",
        }:
            from vuzol.telegram.attention import sync_attention

            await sync_attention(session, outcome.goal, None, scope="planner")
        if outcome.status is CommandStatus.WAITING and outcome.goal.wakeup_condition is None:
            await request_owner_recovery(session, outcome.goal, outcome.reason or "waiting")
        _event(
            session,
            outcome.goal,
            actor,
            f"managed_goal.command.{outcome.status.value}",
            None,
            outcome.goal.lifecycle,
            extra={"command": command.name, "reason": outcome.reason},
        )
        if outcome.status in {
            CommandStatus.APPLIED,
            CommandStatus.WAITING,
        } and command.name not in {item.value for item in _SELF_CONFIRMING_COMMANDS}:
            # Live 2026-10-30: «добавь в словарь» also redrew the goal card; notes
            # and vocabulary confirm themselves and leave the goal unchanged; a server
            # operation has its own card.
            await enqueue_goal_status(session, outcome.goal)
    await session.flush()
    return CommandResult(
        status=outcome.status.value,
        actor_kind=actor.kind.value,
        actor_subject=actor.subject,
        command_name=command.name,
        project_id=command.project_id,
        receipt_id=receipt.id,
        goal_id=goal_id,
        version=outcome.goal.version if outcome.goal is not None else _version_of(outcome.result),
        reason=outcome.reason,
        result=dict(outcome.result),
    )


def _event(
    session: AsyncSession,
    goal: ManagedGoal,
    actor: Actor,
    event_type: str,
    previous: str | None,
    new_state: str,
    *,
    extra: dict[str, Any] | None = None,
) -> None:
    session.add(
        Event(
            entity_type="managed_goal",
            entity_id=goal.id,
            event_type=event_type,
            actor_type=actor.kind.value,
            actor_id=actor.subject,
            previous_state=previous,
            new_state=new_state,
            payload={
                "project_id": goal.project_id,
                "fence_epoch": goal.fence_epoch,
                **(extra or {}),
            },
        )
    )


def _wait_supported(condition: Mapping[str, Any]) -> bool:
    """Only a package id has a consumer. Other stored conditions would wait forever."""

    if condition.get("kind") != "package":
        return False
    try:
        uuid.UUID(str(condition.get("package_id")))
    except (TypeError, ValueError):
        return False
    return True


async def _settle_children(
    session: AsyncSession, goal: ManagedGoal, actor: Actor, *, stop: bool
) -> None:
    """Pause or stop the goal's live packages and their tasks in this transaction.

    Already finished packages stay as they are. This records the control; it does
    not promise to undo an effect that already happened.
    """

    from vuzol.discussion.domain import WorkPackageEvent
    from vuzol.storage.models import MaterializationLink, Task
    from vuzol.storage.types import USER_TERMINAL_TASK_STATUSES, WorkPackagePauseReason

    live = (
        WorkPackageStatus.DRAFT,
        WorkPackageStatus.APPROVED,
        WorkPackageStatus.RUNNING,
        WorkPackageStatus.PAUSED,
    )
    packages = (
        await session.scalars(
            select(WorkPackage)
            .where(
                WorkPackage.managed_goal_id == goal.id,
                WorkPackage.status.in_(live),
            )
            # All of them must be settled: wait for locks, in one order.
            .order_by(WorkPackage.id)
            .with_for_update()
        )
    ).all()
    if stop:
        # A pause or a park leaves a detached run going: it costs no turns and would lose work.
        await cancel_goal_runs(session, goal.id, actor=actor.subject)
    paused_children = dict(goal.constraints.get("paused_children", {}))
    for package in packages:
        pausable = {
            WorkPackageStatus.DRAFT,
            WorkPackageStatus.APPROVED,
            WorkPackageStatus.RUNNING,
        }
        if package.status not in pausable and not (
            stop and package.status is WorkPackageStatus.PAUSED
        ):
            continue
        previous = package.status
        task_states = {}
        links = (
            await session.scalars(
                select(MaterializationLink).where(MaterializationLink.work_package_id == package.id)
            )
        ).all()
        for link in links:
            task = await session.get(Task, link.task_id)
            if task is None or task.status in USER_TERMINAL_TASK_STATUSES:
                continue
            task_states[str(task.id)] = task.status.value
            await _control_task(session, task.id, actor, stop=stop)
        if stop:
            if package.status in {
                WorkPackageStatus.COMPLETED,
                WorkPackageStatus.STOPPED,
                WorkPackageStatus.DISCARDED,
            }:
                continue
            package.status = WorkPackageStatus.STOPPED
            package.pause_reason = None
            package.version += 1
            discussion = await session.get(
                ProjectDiscussionSession, package.session_id, with_for_update=True
            )
            if discussion is not None and discussion.active_work_package_id == package.id:
                discussion.active_work_package_id = None
            event_type = WorkPackageEvent.PACKAGE_STOPPED.value
            new_state = WorkPackageStatus.STOPPED.value
        else:
            paused_children[str(package.id)] = {
                "status": previous.value,
                "tasks": task_states,
            }
            package.status = WorkPackageStatus.PAUSED
            package.pause_reason = WorkPackagePauseReason.USER
            package.version += 1
            event_type = WorkPackageEvent.PACKAGE_PAUSED.value
            new_state = WorkPackageStatus.PAUSED.value
        session.add(
            Event(
                entity_type="work_package",
                entity_id=package.id,
                event_type=event_type,
                actor_type="user" if actor.user_id is not None else "system",
                actor_id=actor.subject,
                previous_state=previous.value,
                new_state=new_state,
                payload={
                    "reason": "owner_stop" if stop else WorkPackagePauseReason.USER.value,
                    "status_generation": package.version,
                    "managed_goal_id": str(goal.id),
                },
            )
        )
    goal.constraints = {**goal.constraints, "paused_children": {} if stop else paused_children}


async def _resume_children(session: AsyncSession, goal: ManagedGoal, actor: Actor) -> None:
    from vuzol.leadership.evidence import package_has_unknown_effects
    from vuzol.storage.models import Run, Task
    from vuzol.storage.types import TaskStatus, WorkPackagePauseReason
    from vuzol.workflows.controls import resume_task
    from vuzol.workflows.transitions import transition_task

    for package_id, state in goal.constraints.get("paused_children", {}).items():
        package = await session.get(WorkPackage, uuid.UUID(package_id), with_for_update=True)
        if (
            package is None
            or package.managed_goal_id != goal.id
            or package.status is not WorkPackageStatus.PAUSED
            or package.pause_reason is not WorkPackagePauseReason.USER
        ):
            continue
        if await package_has_unknown_effects(session, package.id):
            raise DomainError("unknown_effects_open")
        for task_id, previous in state["tasks"].items():
            task = await session.get(Task, uuid.UUID(task_id), with_for_update=True)
            if task is None or task.status is not TaskStatus.PAUSED:
                continue
            run = await session.scalar(select(Run).where(Run.task_id == task.id).limit(1))
            if run is None:
                await transition_task(
                    session, task, TaskStatus(previous), actor_type="user", actor_id=actor.subject
                )
            else:
                await resume_task(session, task.id, actor_id=actor.subject)
        package.status = WorkPackageStatus(state["status"])
        package.pause_reason = None
        package.version += 1
        session.add(
            Event(
                entity_type="work_package",
                entity_id=package.id,
                event_type="work_package.resumed",
                actor_type=actor.kind.value,
                actor_id=actor.subject,
                previous_state="paused",
                new_state=package.status.value,
                payload={"managed_goal_id": str(goal.id), "status_generation": package.version},
            )
        )
    goal.constraints = {**goal.constraints, "paused_children": {}}


async def _control_task(
    session: AsyncSession, task_id: uuid.UUID, actor: Actor, *, stop: bool
) -> None:
    from vuzol.storage.errors import IllegalTransition
    from vuzol.storage.models import Task
    from vuzol.storage.types import USER_TERMINAL_TASK_STATUSES, TaskStatus
    from vuzol.workflows.controls import cancel_task, pause_task
    from vuzol.workflows.transitions import transition_task

    try:
        async with session.begin_nested():
            if stop:
                await cancel_task(session, task_id, actor_id=actor.subject)
            else:
                await pause_task(session, task_id, actor_id=actor.subject)
        return
    except (ValueError, IllegalTransition):
        pass
    task = await session.get(Task, task_id, with_for_update=True)
    if (
        task is None
        or task.status in USER_TERMINAL_TASK_STATUSES
        or (task.status is TaskStatus.PAUSED and not stop)
    ):
        return
    target = TaskStatus.CANCELLED if stop else TaskStatus.PAUSED
    try:
        async with session.begin_nested():
            await transition_task(session, task, target, actor_type="user", actor_id=actor.subject)
    except (ValueError, IllegalTransition):
        return


async def _wait_already_satisfied(session: AsyncSession, condition: Mapping[str, Any]) -> bool:
    if condition.get("kind") != "package":
        return False
    try:
        package_id = uuid.UUID(str(condition.get("package_id")))
    except (TypeError, ValueError):
        return False
    package = await session.get(WorkPackage, package_id)
    if package is None:
        return False
    if package.managed_goal_id is not None and package.status is WorkPackageStatus.RUNNING:
        from vuzol.leadership.tasks import task_turn_ready

        return await task_turn_ready(session, package)
    return package.status in {
        WorkPackageStatus.COMPLETED,
        WorkPackageStatus.PAUSED,
        WorkPackageStatus.STOPPED,
        WorkPackageStatus.DISCARDED,
    }


def _uuid(value: uuid.UUID | None) -> str | None:
    return None if value is None else str(value)


def _version_of(result: Mapping[str, Any]) -> int | None:
    version = result.get("version")
    return version if isinstance(version, int) else None


async def _turn_lead_reply(
    session: AsyncSession, goal_id: uuid.UUID, ctx: _CommandContext
) -> str | None:
    command = getattr(ctx, "command", None)
    payload = getattr(command, "payload", None)
    if isinstance(payload, Mapping):
        direct = payload.get("lead_reply")
        if isinstance(direct, str) and direct.strip():
            return direct.strip()
    claim = getattr(ctx, "claim", None)
    wakeup_id = getattr(claim, "wakeup_id", None)
    if not isinstance(wakeup_id, uuid.UUID):
        return None
    from vuzol.leadership.persistence import LeadershipTurn

    decision = await session.scalar(
        select(LeadershipTurn.decision).where(
            LeadershipTurn.goal_id == goal_id,
            LeadershipTurn.wakeup_id == wakeup_id,
        )
    )
    if isinstance(decision, Mapping):
        reply = decision.get("reply")
        if isinstance(reply, str) and reply.strip():
            return reply.strip()
    return None


async def _completion_review_notes(
    session: AsyncSession,
    goal: ManagedGoal,
    head: str,
    missing: Sequence[str],
) -> tuple[str, ...]:
    from vuzol.leadership.evidence import GOAL_HEAD_CHECKER

    rows = await session.scalars(
        select(ManagedGoalEvidence).where(
            ManagedGoalEvidence.goal_id == goal.id,
            ManagedGoalEvidence.scope_revision == goal.scope_revision,
            ManagedGoalEvidence.result_commit == head,
            ManagedGoalEvidence.checker == GOAL_HEAD_CHECKER,
            ManagedGoalEvidence.criterion_id.in_(tuple(missing)),
        )
    )
    notes: list[str] = []
    seen: set[str] = set()
    for row in rows:
        observation = getattr(row, "observation", None)
        verdict = observation.get("verdict") if isinstance(observation, Mapping) else None
        explanation = verdict.get("explanation") if isinstance(verdict, Mapping) else None
        if isinstance(explanation, str):
            text = explanation.strip()
            if text and text not in seen:
                seen.add(text)
                notes.append(text)
    return tuple(notes)


def evidence_question(
    criteria: object,
    missing: Sequence[str],
    *,
    note: str | None = None,
    lead_reply: str | None = None,
    review_notes: Sequence[str] = (),
) -> str:
    """Name unconfirmed criteria by what the owner asked for, never by their identifiers.

    Live 2026-11-03: the owner was asked about "requested-outcome", an internal id.
    When the lead already explained the result or the reviewer recorded why verification
    did not pass, show those instead of a generic template.
    """
    from vuzol.leadership.text import short_owner_text

    cleaned_reply = lead_reply.strip() if isinstance(lead_reply, str) else ""
    cleaned_notes = [
        item.strip() for item in review_notes if isinstance(item, str) and item.strip()
    ]
    if cleaned_reply or cleaned_notes:
        parts: list[str] = []
        if cleaned_reply:
            parts.append(short_owner_text(cleaned_reply, width=800))
        if cleaned_notes:
            parts.append(
                "Проверка не подтвердила: " + short_owner_text("; ".join(cleaned_notes), width=400)
            )
        if note:
            parts.append(note)
        parts.append("Принять результат в таком виде или доработать?")
        return "\n\n".join(parts)

    described = (
        {
            str(item.get("id")): str(item.get("description") or "")
            for item in criteria
            if isinstance(item, dict)
        }
        if isinstance(criteria, list)
        else {}
    )
    named = [short_owner_text(described.get(key) or key, width=160) for key in missing]
    lead = f"{note} " if note else ""
    if len(named) == 1:
        return f"{lead}Не нашёл подтверждения, что выполнено: «{named[0]}». Что делаем дальше?"  # noqa: RUF001
    lines = "\n".join(f"• {text}" for text in named)
    return f"{lead}Не нашёл подтверждения, что выполнено:\n{lines}\nЧто делаем дальше?"  # noqa: RUF001
