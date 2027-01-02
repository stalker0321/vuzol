"""Step 06 handler adapter for safe model-only provider calls."""

import asyncio
import hashlib
import json
import uuid
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config.models import Capability, LaunchMode, ProviderProfileConfig
from vuzol.config.registries import ConfigurationBundle
from vuzol.context.bindings import (
    RESEARCH_SLOT,
    find_pairs_for_producer,
    validate_resolved_bindings,
)
from vuzol.context.execution import execution_constraints_context
from vuzol.context.models import ContextManifest
from vuzol.context.resolver import (
    BindingError,
    estimate_tokens,
    pack_context,
    resolve_context,
)
from vuzol.execution.access import (
    WorktreeAccessError,
    WorktreeAccessLease,
    WorktreeAccessManager,
)
from vuzol.execution.artifacts import ArtifactStore
from vuzol.execution.commit_messages import DatabaseCommitMessageResolver
from vuzol.execution.data_outputs import (
    OutputsSnapshot,
    build_receipt,
    snapshot_outputs,
    step_receipt,
)
from vuzol.execution.detached_runs import outputs_held_by_run
from vuzol.execution.efficiency import measure_efficiency
from vuzol.execution.worktrees import WorktreeService
from vuzol.interpretation.domain import TaskAction, TaskDraft
from vuzol.interpretation.provenance import provenance_reference
from vuzol.leadership.work_kind import payload_work_kind, worker_note
from vuzol.observability import get_logger
from vuzol.projects.executor_preference import apply_profile_overrides
from vuzol.providers.budgets import (
    AccountingContext,
    account_usage,
    accounting_for_profile,
    attempt_kind_for_payload,
    purpose_for_step_type,
    reconcile_usage,
    record_late_receipt,
    release_reservation,
    release_reservation_unfenced,
)
from vuzol.providers.domain import (
    ContextItem,
    NormalizedUsage,
    ProviderErrorCategory,
    ProviderRequest,
    ProviderResult,
    ProviderResultStatus,
)
from vuzol.providers.errors import ProviderFailure
from vuzol.providers.health import record_failure_observation, record_success_observation
from vuzol.providers.ports import ProviderAdapter
from vuzol.providers.registry import AdapterRegistry
from vuzol.providers.result_schema import result_schema_for_step
from vuzol.providers.routing import PROVIDER_STEP_ROLES
from vuzol.research.report import (
    RESEARCH_PROVIDER_RESULT_SCHEMA,
    RESEARCH_PROVIDER_RESULT_SCHEMA_VERSION,
    RESEARCH_RESULT_SCHEMA,
    RESEARCH_RESULT_SCHEMA_VERSION,
)
from vuzol.research.retrieval import utc_now_iso
from vuzol.research.source_backed import (
    SOURCE_FRESHNESS_MAX_AGE_SECONDS,
    RawSourceBlob,
    SourceBackedError,
    SourceFetcher,
    assemble_source_report,
)
from vuzol.storage.errors import LeaseLost
from vuzol.storage.models import (
    ConversationTurn,
    InputBinding,
    Interpretation,
    ProviderBudgetReservation,
    Run,
    Step,
    SupervisedProcess,
    Task,
    TransactionalOutbox,
    Worktree,
)
from vuzol.storage.repositories import InputBindingRepository
from vuzol.storage.types import BudgetReservationStatus, StepStatus, WorktreeDeliveryState
from vuzol.workflows.domain import OutcomeKind, StepOutcome
from vuzol.workflows.ports import CancellationContext, StepExecutionRequest

_SANDBOX_ENVIRONMENT_NOTE = (
    "Sandbox environment.\n"
    "- Persistent deliverables and data outside git (SQLite databases, JSONL checkpoints, "
    "datasets, large generated exports and reports) MUST be written to /data/outputs. It "
    "persists across tasks and nodes, including remote nodes such as gcp. The gitignored "
    "data/ directory in /workspace is temporary and is lost with the container; never rely "
    "on it for persistent data. Vuzol records what you add or change there, so a task whose "
    "deliverable is data needs no repository edit to prove it; end a data task by writing a "
    "short summary.json or manifest.json next to the data (counts, coverage, known gaps).\n"
    "- The sandbox has no open internet access: never run pip install (or any other "
    "package install) during execution. Use the Python standard library or already "
    "installed packages, or declare external packages in requirements.txt or "
    "pyproject.toml so dependency provisioning installs them before execution."
)
_SANDBOX_ENVIRONMENT_CONTEXT = ContextItem(
    source="vuzol_sandbox_environment",
    reference="sandbox:environment",
    content=_SANDBOX_ENVIRONMENT_NOTE,
    content_hash=hashlib.sha256(_SANDBOX_ENVIRONMENT_NOTE.encode("utf-8")).hexdigest(),
)


# The last line of a code worker that could not do its task. Without it a worker that gave up
# still "succeeded", and whatever scratch file it left went on to checks and approval.
_EXECUTOR_BLOCKED_MARKER = "VUZOL_BLOCKED:"
_EXECUTOR_BLOCKED_INSTRUCTION = (
    "If the task cannot be completed, do not leave placeholder or scratch files as a result: "
    f"end your final answer with one line '{_EXECUTOR_BLOCKED_MARKER} <exact reason>'. "
    "Never write this line when the task is done."
)


def executor_blocker(text: str | None) -> str | None:
    """The reason on the final marker line; the marker anywhere else is ordinary text."""
    lines = [line.strip() for line in (text or "").splitlines() if line.strip()]
    if not lines:
        return None
    last = lines[-1].strip("`*_ ")
    if not last.startswith(_EXECUTOR_BLOCKED_MARKER):
        return None
    return last.removeprefix(_EXECUTOR_BLOCKED_MARKER).strip(" *`") or "no reason given"


def _refused_before_generation(failure: ProviderFailure) -> bool:
    """An account refusal or unavailable provider reporting no tokens generated none."""
    usage = failure.usage
    if failure.category in {
        ProviderErrorCategory.AUTHENTICATION,
        ProviderErrorCategory.PROVIDER_UNAVAILABLE,
    }:
        return usage is None
    return failure.category is ProviderErrorCategory.QUOTA_EXHAUSTED and (
        usage is None
        or (usage.input_tokens is None and usage.output_tokens is None and usage.cost_units is None)
    )


async def _snapshot_outputs(
    root: Path, previous: OutputsSnapshot | None = None
) -> OutputsSnapshot | None:
    """Evidence only: an unreadable directory leaves no receipt and never fails the work."""
    try:
        return await asyncio.to_thread(snapshot_outputs, root, previous)
    except OSError as error:
        get_logger(__name__).warning(
            "provider.outputs_snapshot_failed", extra={"error_type": type(error).__name__}
        )
        return None


class ProviderStepHandler:
    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        registries: ConfigurationBundle,
        adapters: AdapterRegistry,
        *,
        worktrees: WorktreeService | None = None,
        artifacts: ArtifactStore | None = None,
        worktree_access: WorktreeAccessManager | None = None,
        redaction_patterns: tuple[str, ...] = (),
        research_fetcher: SourceFetcher | None = None,
        research_retriever: str = "approved-http",
        dependency_provisioning_enabled: bool = False,
        worker_mcp_servers: Mapping[str, str] | None = None,
        data_root: Path | None = None,
    ) -> None:
        self._factory = factory
        self._registries = registries
        self._adapters = adapters
        self._worktrees = worktrees
        self._artifacts = artifacts
        self._worktree_access = worktree_access
        self._redaction_patterns = redaction_patterns
        # D3 W1: retrieval fetcher for source-backed research. None means
        # legacy provider-text only (prod default: live trials forbidden).
        self._research_fetcher = research_fetcher
        self._research_retriever = research_retriever
        self._dependency_provisioning_enabled = dependency_provisioning_enabled
        self._worker_mcp_servers = dict(worker_mcp_servers or {})
        self._data_root = data_root
        self._commit_messages = DatabaseCommitMessageResolver(factory)

    def _accounting(
        self, request: StepExecutionRequest, profile: ProviderProfileConfig
    ) -> AccountingContext:
        raw_attempt = request.payload.get("provider_attempt")
        attempt_count = raw_attempt if isinstance(raw_attempt, int) else 1
        return accounting_for_profile(
            profile,
            purpose=purpose_for_step_type(request.step_type),
            attempt_kind=attempt_kind_for_payload(request.payload, attempt_count=attempt_count),
        )

    async def _record_late_receipt(
        self,
        request: StepExecutionRequest,
        *,
        profile: ProviderProfileConfig,
        reservation_id: uuid.UUID,
        usage: NormalizedUsage | None,
        provider_request_id: str | None,
        outcome: str,
    ) -> None:
        """Account a provider call whose originating lease was lost.

        Money and business state are separate paths (report §22): the receipt is
        recorded in its own transaction without a live lease, and Step/Run/Task
        state is left untouched for normal lease recovery to handle.
        """

        try:
            async with self._factory.begin() as session:
                await record_late_receipt(
                    session,
                    reservation_id=reservation_id,
                    provider=profile.provider,
                    model=profile.model,
                    usage=usage,
                    provider_request_id=provider_request_id,
                    outcome=outcome,
                    conservative=True,
                    accounting=self._accounting(request, profile),
                )
        except Exception as error:
            get_logger(__name__).error(
                "provider.late_receipt_failed",
                extra={
                    "task_id": str(request.task_id),
                    "step_id": str(request.step_id),
                    "reservation_id": str(reservation_id),
                    "error_type": type(error).__name__,
                    "error_location": _safe_exception_location(error),
                },
            )

    async def _record_late_release(
        self, request: StepExecutionRequest, *, reservation_id: uuid.UUID
    ) -> None:
        """Release a never-sent reservation whose lease was already lost."""

        try:
            async with self._factory.begin() as session:
                await release_reservation_unfenced(session, reservation_id=reservation_id)
        except Exception as error:
            get_logger(__name__).error(
                "provider.late_release_failed",
                extra={
                    "step_id": str(request.step_id),
                    "reservation_id": str(reservation_id),
                    "error_type": type(error).__name__,
                },
            )

    async def execute(
        self, request: StepExecutionRequest, cancellation: CancellationContext
    ) -> StepOutcome:
        reservation_id = _reservation_id(request.payload)
        try:
            built = await self._build_request(request)
            _provider_request, profile_id, reservation_id, _configuration_revision = built
            profile = apply_profile_overrides(
                self._registries.profiles.get(profile_id), request.payload
            )
            adapter = self._adapters.get(profile_id)
        except BindingError as error:
            return await self._pre_provider_failure(
                request,
                reservation_id=reservation_id,
                category=f"context_binding_{error.category}",
                summary=str(error),
                error=error,
            )
        except (LookupError, ValueError) as error:
            return await self._pre_provider_failure(
                request,
                reservation_id=reservation_id,
                category="provider_request_invalid",
                error=error,
            )
        except Exception as error:
            return await self._unexpected_pre_provider_failure(
                request,
                reservation_id=reservation_id,
                error=error,
            )
        requires_worktree_access = request.step_type == "execute_code"
        access: WorktreeAccessLease | None = None
        if requires_worktree_access:
            if self._worktree_access is None:
                return await self._pre_provider_failure(
                    request,
                    reservation_id=reservation_id,
                    category="worker_access_unavailable",
                    summary="worktree access manager is unavailable",
                )
            try:
                access = await self._grant_worktree_access(request)
            except (LookupError, ValueError, WorktreeAccessError) as error:
                return await self._pre_provider_failure(
                    request,
                    reservation_id=reservation_id,
                    category="worker_access_unavailable",
                    error=error,
                )
            except Exception as error:
                return await self._unexpected_pre_provider_failure(
                    request,
                    reservation_id=reservation_id,
                    error=error,
                )
        try:
            return await self._execute_built(
                request,
                cancellation,
                built=built,
                profile=profile,
                adapter=adapter,
                access=access,
            )
        except Exception as error:
            if await self._provider_launch_exists(request):
                return await self._unexpected_launched_provider_failure(
                    request,
                    reservation_id=reservation_id,
                    profile=profile,
                    configuration_revision=_configuration_revision,
                    error=error,
                )
            return await self._unexpected_pre_provider_failure(
                request,
                reservation_id=reservation_id,
                error=error,
            )
        finally:
            if access is not None:
                await access.revoke()

    async def _execute_built(
        self,
        request: StepExecutionRequest,
        cancellation: CancellationContext,
        *,
        built: tuple[ProviderRequest, str, uuid.UUID, str],
        profile: ProviderProfileConfig,
        adapter: ProviderAdapter,
        access: WorktreeAccessLease | None,
    ) -> StepOutcome:
        provider_request, _profile_id, reservation_id, configuration_revision = built
        outputs_root = await self._outputs_root(request)
        outputs_before = await _snapshot_outputs(outputs_root) if outputs_root is not None else None
        try:
            result = await adapter.execute(provider_request, profile, cancellation)
            if provider_request.output_schema_version == "discussion-text-reply.v2":
                from vuzol.discussion.agent import normalize_discussion_reply

                try:
                    reply = normalize_discussion_reply(result.text, result.structured_output)
                except ValueError as error:
                    raise ProviderFailure(
                        ProviderErrorCategory.INVALID_STRUCTURED_OUTPUT,
                        retryable=True,
                        request_sent=True,
                        safe_summary="provider returned an empty or invalid discussion reply",
                        usage=result.usage,
                        provider_request_id=result.provider_request_id,
                    ) from error
                result = result.model_copy(
                    update={"text": None, "structured_output": reply.model_dump(mode="json")}
                )
        except ProviderFailure as failure:
            if not failure.request_sent:
                return await self._pre_provider_failure(
                    request,
                    reservation_id=reservation_id,
                    category=failure.category.value,
                    summary=failure.safe_summary,
                )
            try:
                async with self._factory.begin() as session:
                    if _refused_before_generation(failure):
                        # Charging the full reservation fabricates usage and can prevent a
                        # retry on a newly selected provider or after the quota is back.
                        await release_reservation(
                            session, reservation_id=reservation_id, token=request.lease
                        )
                    else:
                        await reconcile_usage(
                            session,
                            reservation_id=reservation_id,
                            token=request.lease,
                            provider=profile.provider,
                            model=profile.model,
                            usage=(
                                account_usage(profile, failure.usage)
                                if failure.usage is not None
                                else None
                            ),
                            provider_request_id=failure.provider_request_id,
                            outcome=failure.category.value,
                            conservative=failure.usage is None,
                            accounting=self._accounting(request, profile),
                        )
                    await record_failure_observation(
                        session,
                        profile,
                        configuration_revision=configuration_revision,
                        failure=failure,
                    )
            except LeaseLost:
                if _refused_before_generation(failure):
                    await self._record_late_release(request, reservation_id=reservation_id)
                else:
                    await self._record_late_receipt(
                        request,
                        profile=profile,
                        reservation_id=reservation_id,
                        usage=(
                            account_usage(profile, failure.usage)
                            if failure.usage is not None
                            else None
                        ),
                        provider_request_id=failure.provider_request_id,
                        outcome=failure.category.value,
                    )
            await self._retain_active_worktree(request)
            # The next attempt starts from these files: without the receipt its own
            # comparison would call the finished part of the work "no change".
            partial = await self._outputs_receipt(request, outputs_root, outputs_before)
            return StepOutcome(
                kind=(
                    OutcomeKind.BLOCKED
                    if failure.category is ProviderErrorCategory.CANCELLED and not failure.retryable
                    else (
                        OutcomeKind.TRANSIENT_FAILURE
                        if failure.retryable
                        else OutcomeKind.PERMANENT_FAILURE
                    )
                ),
                result=(
                    {"outputs_receipt": partial}
                    if partial is not None and partial["changed"]
                    else {}
                ),
                category=failure.category.value,
                summary=failure.safe_summary,
                unknown_effects=False,
            )

        accounted_usage = account_usage(profile, result.usage)
        lease_lost = False
        try:
            async with self._factory.begin() as session:
                await reconcile_usage(
                    session,
                    reservation_id=reservation_id,
                    token=request.lease,
                    provider=profile.provider,
                    model=profile.model,
                    usage=accounted_usage,
                    provider_request_id=result.provider_request_id,
                    outcome=result.status.value,
                    accounting=self._accounting(request, profile),
                )
                await record_success_observation(
                    session,
                    profile,
                    configuration_revision=configuration_revision,
                )
                await self._persist_input_bindings(session, request=request, result=result)
                if (
                    request.step_type in {"execute_code", "execute_agent"}
                    and self._worktrees is not None
                ):
                    wt = await session.scalar(
                        select(Worktree).where(Worktree.run_id == request.run_id)
                    )
                    if wt is not None:
                        await self._worktrees.retain(
                            session,
                            worktree_id=wt.id,
                            artifacts=self._artifacts,
                            step_id=request.step_id,
                        )
        except LeaseLost:
            lease_lost = True
        if lease_lost:
            # Money and business state are separate paths: record the receipt, do
            # not persist business state under a lost lease.
            await self._record_late_receipt(
                request,
                profile=profile,
                reservation_id=reservation_id,
                usage=accounted_usage,
                provider_request_id=result.provider_request_id,
                outcome=result.status.value,
            )
            return StepOutcome(
                kind=OutcomeKind.TRANSIENT_FAILURE,
                result={},
                category="lease_lost",
                summary="provider result settled after the step lease was lost",
                unknown_effects=False,
            )
        outcome_result: dict[str, object] = {
            "profile_id": profile.id,
            "model": profile.model,
            "provider_request_id": result.provider_request_id,
            "text": result.text,
            "structured_output": result.structured_output,
            "output_schema_version": provider_request.output_schema_version,
            "finish_reason": result.finish_reason,
        }
        receipt = await self._outputs_receipt(request, outputs_root, outputs_before)
        if receipt is not None:
            outcome_result["outputs_receipt"] = receipt
        efficiency = self._measure_efficiency(request, profile, result)
        if efficiency is not None:
            outcome_result["efficiency"] = efficiency
        blocker = executor_blocker(result.text) if request.step_type == "execute_code" else None
        if blocker is not None:
            return StepOutcome(
                kind=OutcomeKind.BLOCKED,
                result={"outputs_receipt": receipt} if receipt and receipt["changed"] else {},
                category="executor_blocked",
                summary=blocker[:500],
                unknown_effects=False,
            )
        return StepOutcome.succeeded(outcome_result)

    async def _outputs_root(self, request: StepExecutionRequest) -> Path | None:
        """The host side of this step's /data/outputs mount."""
        if self._data_root is None or request.step_type != "execute_code":
            return None
        async with self._factory() as session:
            project_id = await session.scalar(
                select(Worktree.project_id).where(Worktree.run_id == request.run_id)
            )
            if project_id and await outputs_held_by_run(session, project_id):
                # Read-only for this step: whatever changes there is a detached run's work.
                return None
        return self._data_root / project_id / "outputs" if project_id else None

    async def _outputs_receipt(
        self,
        request: StepExecutionRequest,
        root: Path | None,
        before: OutputsSnapshot | None,
    ) -> dict[str, Any] | None:
        if root is None or before is None:
            return None
        # A detached run may have started between the end of the step and this comparison.
        if await self._outputs_root(request) is None:
            return None
        after = await _snapshot_outputs(root, before)
        if after is None:
            return None
        return await asyncio.to_thread(
            build_receipt,
            root,
            before,
            after,
            earlier=step_receipt(request.payload),
            redaction_patterns=self._redaction_patterns,
        )

    def _measure_efficiency(
        self,
        request: StepExecutionRequest,
        profile: ProviderProfileConfig,
        result: ProviderResult,
    ) -> dict[str, object] | None:
        """Numeric waste metrics for a completed CLI attempt; never prompt or code content."""
        if profile.launch_mode is not LaunchMode.CLI:
            return None
        attempt = request.payload.get("provider_attempt")
        if not isinstance(attempt, int) or isinstance(attempt, bool):
            attempt = 1
        metrics = measure_efficiency(
            result.tool_events,
            input_tokens=result.usage.input_tokens,
            output_tokens=result.usage.output_tokens,
            cached_input_tokens=result.usage.cached_tokens,
            wall_time_ms=result.usage.duration_ms,
            retries=attempt - 1,
        )
        efficiency = metrics.to_dict()
        get_logger(__name__).info(
            "execution.efficiency.measured",
            extra={
                "task_id": str(request.task_id),
                "run_id": str(request.run_id),
                "step_id": str(request.step_id),
                "step_type": request.step_type,
                "profile_id": profile.id,
                "provider": profile.provider,
                **efficiency,
            },
        )
        return efficiency

    async def _pre_provider_failure(
        self,
        request: StepExecutionRequest,
        *,
        reservation_id: uuid.UUID | None,
        category: str,
        error: Exception | None = None,
        summary: str | None = None,
    ) -> StepOutcome:
        safe_summary = summary or (
            type(error).__name__ if error is not None else "provider preparation failed"
        )
        try:
            await self._unwind_pre_provider(request, reservation_id=reservation_id)
        except Exception as unwind_error:
            get_logger(__name__).error(
                "provider.pre_provider_unwind_failed",
                extra={
                    "task_id": str(request.task_id),
                    "run_id": str(request.run_id),
                    "step_id": str(request.step_id),
                    "lease_generation": request.lease.generation,
                    "preparation_category": category,
                    "preparation_error_type": (type(error).__name__ if error is not None else None),
                    "unwind_error_type": type(unwind_error).__name__,
                    "unwind_error_location": _safe_exception_location(unwind_error),
                },
            )
            return StepOutcome(
                kind=OutcomeKind.PERMANENT_FAILURE,
                result={},
                category="pre_provider_unwind_failed",
                summary=(f"{category} followed by unwind failure ({type(unwind_error).__name__})"),
                unknown_effects=False,
            )
        return StepOutcome(
            kind=OutcomeKind.PERMANENT_FAILURE,
            result={},
            category=category,
            summary=safe_summary,
            unknown_effects=False,
        )

    async def _unexpected_pre_provider_failure(
        self,
        request: StepExecutionRequest,
        *,
        reservation_id: uuid.UUID | None,
        error: Exception,
    ) -> StepOutcome:
        get_logger(__name__).error(
            "provider.pre_provider_unexpected",
            extra={
                "task_id": str(request.task_id),
                "run_id": str(request.run_id),
                "step_id": str(request.step_id),
                "lease_generation": request.lease.generation,
                "error_type": type(error).__name__,
                "error_location": _safe_exception_location(error),
            },
        )
        return await self._pre_provider_failure(
            request,
            reservation_id=reservation_id,
            category="pre_provider_unexpected",
            error=error,
        )

    async def _unwind_pre_provider(
        self,
        request: StepExecutionRequest,
        *,
        reservation_id: uuid.UUID | None,
    ) -> None:
        async with self._factory.begin() as session:
            run = await session.scalar(
                select(Run)
                .where(Run.id == request.run_id, Run.task_id == request.task_id)
                .with_for_update()
            )
            step = await session.scalar(
                select(Step)
                .where(
                    Step.id == request.step_id,
                    Step.run_id == request.run_id,
                    Step.lease_owner == request.lease.owner,
                    Step.lease_generation == request.lease.generation,
                    Step.status.in_((StepStatus.LEASED, StepStatus.RUNNING)),
                )
                .with_for_update()
            )
            if run is None or step is None:
                raise LeaseLost(
                    f"step lease lost before provider preparation unwind: {request.step_id}"
                )

            reservation = await self._reservation_for_unwind(
                session,
                request=request,
                reservation_id=reservation_id,
            )
            if reservation is not None:
                await release_reservation(
                    session,
                    reservation_id=reservation.id,
                    token=request.lease,
                )

            worktree = await session.scalar(
                select(Worktree)
                .where(
                    Worktree.run_id == request.run_id,
                    Worktree.task_id == request.task_id,
                )
                .with_for_update()
            )
            if worktree is not None and worktree.delivery_state is WorktreeDeliveryState.ACTIVE:
                if self._worktrees is None:
                    raise RuntimeError("worktree service is unavailable during provider unwind")
                await self._worktrees.retain(
                    session,
                    worktree_id=worktree.id,
                    artifacts=self._artifacts,
                    step_id=request.step_id,
                )

    async def _reservation_for_unwind(
        self,
        session: AsyncSession,
        *,
        request: StepExecutionRequest,
        reservation_id: uuid.UUID | None,
    ) -> ProviderBudgetReservation | None:
        constraints = (
            ProviderBudgetReservation.task_id == request.task_id,
            ProviderBudgetReservation.run_id == request.run_id,
            ProviderBudgetReservation.step_id == request.step_id,
        )
        if reservation_id is not None:
            reservation: ProviderBudgetReservation | None = await session.scalar(
                select(ProviderBudgetReservation)
                .where(ProviderBudgetReservation.id == reservation_id, *constraints)
                .with_for_update()
            )
            if reservation is not None:
                return reservation
        attempt = request.payload.get("provider_attempt")
        statement = select(ProviderBudgetReservation).where(*constraints)
        if isinstance(attempt, int) and not isinstance(attempt, bool):
            statement = statement.where(ProviderBudgetReservation.provider_attempt == attempt)
        else:
            statement = statement.where(
                ProviderBudgetReservation.status == BudgetReservationStatus.RESERVED
            )
        reservation = await session.scalar(statement.with_for_update())
        return reservation

    async def _provider_launch_exists(self, request: StepExecutionRequest) -> bool:
        async with self._factory() as session:
            return (
                await session.scalar(
                    select(SupervisedProcess.id).where(
                        SupervisedProcess.task_id == request.task_id,
                        SupervisedProcess.run_id == request.run_id,
                        SupervisedProcess.step_id == request.step_id,
                        SupervisedProcess.lease_generation == request.lease.generation,
                    )
                )
                is not None
            )

    async def _unexpected_launched_provider_failure(
        self,
        request: StepExecutionRequest,
        *,
        reservation_id: uuid.UUID,
        profile: ProviderProfileConfig,
        configuration_revision: str,
        error: Exception,
    ) -> StepOutcome:
        get_logger(__name__).error(
            "provider.execution_unexpected",
            extra={
                "task_id": str(request.task_id),
                "run_id": str(request.run_id),
                "step_id": str(request.step_id),
                "lease_generation": request.lease.generation,
                "error_type": type(error).__name__,
                "error_location": _safe_exception_location(error),
            },
        )
        failure = ProviderFailure(
            ProviderErrorCategory.UNKNOWN,
            retryable=False,
            request_sent=True,
            safe_summary="provider execution failed unexpectedly",
        )
        try:
            async with self._factory.begin() as session:
                await reconcile_usage(
                    session,
                    reservation_id=reservation_id,
                    token=request.lease,
                    provider=profile.provider,
                    model=profile.model,
                    usage=None,
                    provider_request_id=None,
                    outcome=failure.category.value,
                    conservative=True,
                    accounting=self._accounting(request, profile),
                )
                await record_failure_observation(
                    session,
                    profile,
                    configuration_revision=configuration_revision,
                    failure=failure,
                )
        except LeaseLost:
            await self._record_late_receipt(
                request,
                profile=profile,
                reservation_id=reservation_id,
                usage=None,
                provider_request_id=None,
                outcome=failure.category.value,
            )
        await self._retain_active_worktree(request)
        return StepOutcome(
            kind=OutcomeKind.PERMANENT_FAILURE,
            result={},
            category="provider_execution_unexpected",
            summary=type(error).__name__,
            unknown_effects=False,
        )

    async def _retain_active_worktree(self, request: StepExecutionRequest) -> None:
        if request.step_type not in {"execute_code", "execute_agent"} or self._worktrees is None:
            return
        async with self._factory.begin() as session:
            worktree = await session.scalar(
                select(Worktree)
                .where(
                    Worktree.run_id == request.run_id,
                    Worktree.task_id == request.task_id,
                )
                .with_for_update()
            )
            if worktree is not None and worktree.delivery_state is WorktreeDeliveryState.ACTIVE:
                await self._worktrees.retain(
                    session,
                    worktree_id=worktree.id,
                    artifacts=self._artifacts,
                    step_id=request.step_id,
                )

    async def _grant_worktree_access(self, request: StepExecutionRequest) -> WorktreeAccessLease:
        if self._worktree_access is None:
            raise RuntimeError("worktree access manager is unavailable")
        async with self._factory() as session:
            worktree = await session.scalar(
                select(Worktree).where(Worktree.run_id == request.run_id)
            )
            if worktree is None:
                raise LookupError("execute_code requires a prepared worktree")
            project = self._registries.projects.get(worktree.project_id)
            if project.validation_sandbox_profile is None:
                raise WorktreeAccessError(f"project {project.id} has no validation sandbox profile")
            validation = self._registries.sandboxes.get(project.validation_sandbox_profile)
            if not validation.enabled:
                raise WorktreeAccessError(f"project {project.id} validation sandbox is disabled")
            sandbox = self._registries.sandboxes.get(project.sandbox_profile)
        return await self._worktree_access.grant(
            Path(worktree.path), sandbox_uid=sandbox.uid, sandbox_gid=sandbox.gid
        )

    async def _persist_input_bindings(
        self,
        session: AsyncSession,
        *,
        request: StepExecutionRequest,
        result: ProviderResult,
    ) -> None:
        """Bind a research result to its synthesize consumer (new path only)."""

        pairs = find_pairs_for_producer(request.step_type)
        if request.step_type != "research_execute" or self._artifacts is None:
            return
        if not any(pair.slot == RESEARCH_SLOT for pair in pairs):
            return
        step = await session.get(Step, request.step_id)
        task = await session.get(Task, request.task_id)
        if step is None or task is None:
            return
        # D3 W1: source-backed report first (verified research); anything
        # short of full success keeps the legacy provider-text path below.
        if self._research_fetcher is not None and result.status is ProviderResultStatus.SUCCEEDED:
            assembled: tuple[bytes, tuple[RawSourceBlob, ...], str] | None = None
            try:
                assembled = assemble_source_report(
                    structured_output=result.structured_output,
                    task_question=task.original_text,
                    scope=task.project_id or "vuzol",
                    created_at=utc_now_iso(),
                    fetch=self._research_fetcher,
                    retriever=self._research_retriever,
                )
            except SourceBackedError:
                assembled = None
            if assembled is not None:
                report_bytes, blobs, anchor = assembled
                await self._persist_source_report(
                    session,
                    step=step,
                    task=task,
                    run_id=request.run_id,
                    content=report_bytes,
                    blobs=blobs,
                    retrieved_anchor=anchor,
                )
                return
        content = _research_result_bytes(result)
        artifact = await self._artifacts.persist(
            session,
            task_id=task.id,
            run_id=request.run_id,
            step_id=step.id,
            artifact_type="research_result",
            content=content,
            media_type="application/json",
            sensitivity="internal",
            visibility="private",
        )
        token_estimate = estimate_tokens(content)
        consumer_types = frozenset(
            consumer
            for pair in find_pairs_for_producer(request.step_type)
            for consumer in pair.consumers
        )
        consumers = await _consumer_steps(
            session,
            run_id=request.run_id,
            producer_ordinal=step.ordinal,
            consumer_types=consumer_types or frozenset({"synthesize"}),
        )
        bindings = InputBindingRepository(session)
        for consumer in consumers:
            existing = [
                row
                for row in await bindings.for_consumer(consumer.id)
                if row.slot == "predecessor_result"
            ]
            if existing:
                continue
            await bindings.add(
                InputBinding(
                    consumer_step_id=consumer.id,
                    producer_step_id=step.id,
                    artifact_id=artifact.id,
                    slot="predecessor_result",
                    schema_name=RESEARCH_PROVIDER_RESULT_SCHEMA,
                    schema_version=RESEARCH_PROVIDER_RESULT_SCHEMA_VERSION,
                    content_hash=artifact.content_hash,
                    scope_project_id=task.project_id,
                    access_scope="private",
                    required=True,
                    status="resolved",
                    resolved_at=func.now(),
                )
            )
            # Manifest-first estimate: the consumer reservation can size the
            # predecessor context before its bytes are resolved in _build_request.
            consumer.payload = {**consumer.payload, "context_estimate_tokens": token_estimate}

    async def _persist_source_report(
        self,
        session: AsyncSession,
        *,
        step: Step,
        task: Task,
        run_id: uuid.UUID,
        content: bytes,
        blobs: tuple[RawSourceBlob, ...],
        retrieved_anchor: str,
    ) -> None:
        """Persist a verified source report: raw bytes separate from rendered.

        Raw source bytes live in their own artifacts (sha-pinned); the report
        artifact carries ``research-result.v1`` with per-source content hashes.
        The binding anchors freshness on the oldest retrieval (lead Q7) with
        a max age, so repacks never rejuvenate.
        """

        assert self._artifacts is not None
        for blob in blobs:
            await self._artifacts.persist(
                session,
                task_id=task.id,
                run_id=run_id,
                step_id=step.id,
                artifact_type="research_source",
                content=blob.content,
                media_type="application/octet-stream",
                sensitivity="internal",
                visibility="private",
            )
        artifact = await self._artifacts.persist(
            session,
            task_id=task.id,
            run_id=run_id,
            step_id=step.id,
            artifact_type="research_result",
            content=content,
            media_type="application/json",
            sensitivity="internal",
            visibility="private",
        )
        try:
            from datetime import datetime

            retrieved_at = datetime.fromisoformat(retrieved_anchor.replace("Z", "+00:00"))
        except ValueError:
            retrieved_at = None
        token_estimate = estimate_tokens(content)
        # Research pair consumers (declared in context.bindings).
        consumer_types = frozenset(
            consumer
            for pair in find_pairs_for_producer("research_execute")
            for consumer in pair.consumers
        )
        consumers = await _consumer_steps(
            session,
            run_id=run_id,
            producer_ordinal=step.ordinal,
            consumer_types=consumer_types or frozenset({"synthesize"}),
        )
        bindings = InputBindingRepository(session)
        for consumer in consumers:
            existing = [
                row
                for row in await bindings.for_consumer(consumer.id)
                if row.slot == "predecessor_result"
            ]
            if existing:
                continue
            await bindings.add(
                InputBinding(
                    consumer_step_id=consumer.id,
                    producer_step_id=step.id,
                    artifact_id=artifact.id,
                    slot="predecessor_result",
                    schema_name=RESEARCH_RESULT_SCHEMA,
                    schema_version=RESEARCH_RESULT_SCHEMA_VERSION,
                    content_hash=artifact.content_hash,
                    scope_project_id=task.project_id,
                    access_scope="private",
                    required=True,
                    status="resolved",
                    resolved_at=func.now(),
                    freshness_max_age_seconds=SOURCE_FRESHNESS_MAX_AGE_SECONDS,
                    source_retrieved_at=retrieved_at,
                )
            )
            consumer.payload = {**consumer.payload, "context_estimate_tokens": token_estimate}

    async def _persist_manifest(
        self,
        session: AsyncSession,
        *,
        step: Step,
        task: Task,
        run_id: uuid.UUID,
        manifest: ContextManifest,
        role: str,
    ) -> None:
        """Persist the manifest of exactly what this invocation received (D3 W5).

        Derived provenance in the existing artifact store (no new truth
        table): source hashes, excluded slots, truncation omissions and the
        resolver policy that produced them. Skipped without a store.
        """

        if self._artifacts is None:
            return
        omitted = list(manifest.excluded) + [
            f"{entry.slot}:truncated" for entry in manifest.entries if entry.truncated
        ]
        content = json.dumps(
            {
                "schema": "context-manifest-record.v1",
                "manifest": manifest.model_dump(mode="json"),
                "policy": "context-resolver.v1",
                "role": role,
                "omissions": omitted,
            },
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        await self._artifacts.persist(
            session,
            task_id=task.id,
            run_id=run_id,
            step_id=step.id,
            artifact_type="context_manifest",
            content=content,
            media_type="application/json",
            sensitivity="internal",
            visibility="private",
        )

    async def _build_request(
        self, request: StepExecutionRequest
    ) -> tuple[ProviderRequest, str, uuid.UUID, str]:
        async with self._factory() as session:
            step = await session.get(Step, request.step_id)
            run = await session.get(Run, request.run_id)
            task = await session.get(Task, request.task_id)
            if step is None or run is None or task is None or step.executor_profile_id is None:
                raise LookupError("routed provider step state is incomplete")
            if step.run_id != run.id or run.task_id != task.id:
                raise LookupError("routed provider step identity is inconsistent")
            if (
                step.id != request.step_id
                or run.id != request.run_id
                or task.id != request.task_id
                or step.lease_owner != request.lease.owner
                or step.lease_generation != request.lease.generation
                or step.status not in {StepStatus.LEASED, StepStatus.RUNNING}
            ):
                raise LookupError("routed provider step lease is invalid")
            reservation_value = step.payload.get("budget_reservation_id")
            attempt_value = step.payload.get("provider_attempt")
            if (
                not isinstance(reservation_value, str)
                or not isinstance(attempt_value, int)
                or isinstance(attempt_value, bool)
            ):
                raise LookupError("provider reservation reference is missing")
            reservation_id = uuid.UUID(reservation_value)
            reservation = await session.get(ProviderBudgetReservation, reservation_id)
            if (
                reservation is None
                or reservation.task_id != task.id
                or reservation.run_id != run.id
                or reservation.step_id != step.id
                or reservation.profile_id != step.executor_profile_id
                or reservation.provider_attempt != attempt_value
                or reservation.status is not BudgetReservationStatus.RESERVED
            ):
                raise LookupError("provider reservation is missing")
            profile = self._registries.profiles.get(step.executor_profile_id)
            provider_role = PROVIDER_STEP_ROLES[step.step_type]
            if run.selected_route.get("schema_version") == "discussion-chat-route.v1":
                from vuzol.config.revision import assignment_matches
                from vuzol.discussion.conversation import conversation_provider_role
                from vuzol.providers.catalog import conversation_compatible

                provider_role = conversation_provider_role(run.selected_route)
                if (
                    task.task_type != "discussion_agent_internal"
                    or run.workflow_type != "discussion_agent"
                    or step.step_type != "execute_agent"
                    or set(step.required_capabilities) != {Capability.REPOSITORY_READ.value}
                    or profile.id != run.selected_route.get("trusted_profile_id")
                    or not assignment_matches(profile, run.selected_route.get("profile_revision"))
                    or not conversation_compatible(profile, provider_role)
                ):
                    raise LookupError("conversation route changed or invalid")
            worktree = None
            context: tuple[ContextItem, ...] = ()
            if step.step_type in {"execute_code", "execute_agent"}:
                worktree = await session.scalar(
                    select(Worktree).where(
                        Worktree.run_id == run.id,
                        Worktree.task_id == task.id,
                    )
                )
                if worktree is None:
                    raise LookupError("agent execution requires a prepared worktree")
                delivery = static_delivery_context(
                    self._registries.projects.get(task.project_id)
                    if task.project_id is not None
                    else None
                )
                if delivery is not None and step.payload.get("result_kind") != "report":
                    context = (*context, delivery)
                repair = repair_context_item(step)
                if repair is not None:
                    context = (*context, repair)
                if step.step_type == "execute_code":
                    context = (*context, _SANDBOX_ENVIRONMENT_CONTEXT)
                    note = worker_note(payload_work_kind(step.payload))
                    if note is not None:
                        context = (
                            *context,
                            ContextItem(
                                source="vuzol_work_kind",
                                reference=f"work_kind:{step.payload['work_kind']}",
                                content=note,
                                content_hash=hashlib.sha256(note.encode("utf-8")).hexdigest(),
                            ),
                        )
                step_override = (run.selected_route or {}).get("step_override")
                if (
                    step.step_type == "execute_code"
                    and isinstance(step_override, dict)
                    and step_override.get("batch_profile")
                ):
                    conc = step_override.get("batch_max_concurrency") or 32
                    note = (
                        "Batch LLM bridge active inside this container via local proxy.\n"
                        "Environment variables available for OpenAI-compatible async requests:\n"
                        "- VUZOL_BATCH_BASE_URL (use /chat/completions)\n"
                        "- VUZOL_BATCH_API_KEY (ephemeral proxy token)\n"
                        "- VUZOL_BATCH_MODEL\n"
                        f"- VUZOL_BATCH_MAX_CONCURRENCY (max {conc})\n"
                        "When using httpx or openai AsyncOpenAI inside Python, passing "
                        "trust_env=False (or httpx.AsyncClient(trust_env=False)) avoids proxy env "
                        "conflicts with VUZOL_BATCH_BASE_URL, though both modes are supported. "
                        "Handle HTTP 429 retries/backoff and checkpoint partial results to disk. "
                        "HTTP 402 with code bridge_request_limit_exceeded means the request cap "
                        "is used up: save and stop, a retry cannot succeed."
                    )
                    context = (
                        *context,
                        ContextItem(
                            source="vuzol_batch_bridge",
                            reference=f"batch:{step_override['batch_profile']}",
                            content=note,
                            content_hash=hashlib.sha256(note.encode("utf-8")).hexdigest(),
                        ),
                    )
            elif step.step_type == "synthesize":
                # Vertical slice: a research result bound to this step is packed
                # into the synthesis input. No binding rows => legacy behavior.
                # Legacy provider-text bindings (research-provider-result.v1)
                # are read without a verified label. Bindings that claim the
                # source-report contract (research-result.v1) are validated
                # against their bytes fail-closed before any provider spend.
                resolved = await resolve_context(
                    session,
                    self._artifacts,
                    consumer_step_id=step.id,
                    project_id=task.project_id,
                )
                if not resolved.is_empty:
                    _require_source_report_shape(resolved)
                    manifest, items = pack_context(resolved, role="summarizer")
                    await self._persist_manifest(
                        session,
                        step=step,
                        task=task,
                        run_id=run.id,
                        manifest=manifest,
                        role="summarizer",
                    )
                    context = items
            from vuzol.discussion.work_context import load_work_context

            context = (
                *context,
                *await load_work_context(
                    session,
                    task,
                    expected_revision=step.payload.get("chat_work_spec_revision")
                    or run.selected_route.get("chat_work_spec_revision"),
                ),
            )
            if step.step_type == "execute_code":
                facts = execution_constraints_context(
                    self._registries.projects.get(task.project_id) if task.project_id else None,
                    dependency_provisioning_enabled=self._dependency_provisioning_enabled,
                )
                if facts is not None:
                    context = (*context, facts)
                from vuzol.leadership.executor_notes import executor_notes_context

                notes = await executor_notes_context(session, task)
                if notes is not None:
                    context = (*context, notes)
                from vuzol.leadership.goal_documents import goal_documents_context

                context = (*context, *await goal_documents_context(session, task))
            original_input = task.transcript or task.original_text
            input_task = task
            original_reference = provenance_reference(task)
            continuation_id = step.payload.get("continuation_interpretation_id")
            if continuation_id is not None:
                if not isinstance(continuation_id, str):
                    raise LookupError("continuation interpretation reference is invalid")
                interpretation = await session.get(Interpretation, uuid.UUID(continuation_id))
                carrier = (
                    await session.get(Task, interpretation.task_id)
                    if interpretation is not None
                    else None
                )
                if interpretation is None or carrier is None:
                    raise LookupError("continuation source turn is missing")
                continuation = TaskDraft.model_validate(interpretation.task_draft)
                current_turn = carrier.transcript or carrier.original_text
                if (
                    continuation.action is not TaskAction.CONTINUE_TASK
                    or continuation.referenced_task_id != task.id
                    or carrier.parent_task_id != task.id
                    or hashlib.sha256(current_turn.encode()).hexdigest()
                    != interpretation.original_input_hash
                ):
                    raise LookupError("continuation source turn does not match the bound task")
                context = (
                    *context,
                    ContextItem(
                        source="task",
                        reference=original_reference,
                        content=original_input,
                        content_hash=hashlib.sha256(original_input.encode()).hexdigest(),
                    ),
                )
                original_input = current_turn
                original_reference = provenance_reference(carrier)
                input_task = carrier
            document_text_chars = 0
            if input_task.task_type == "discussion_agent_internal":
                document_text_chars = int(input_task.task_draft.get("document_text_chars", 0))
            elif input_task.ingress_source == "chat_work" and input_task.source_turn_id is not None:
                source = await session.get(ConversationTurn, input_task.source_turn_id)
                if source is not None and source.intake_message_id is not None:
                    if source.content != original_input.strip():
                        raise LookupError("document source turn does not match original input")
                    intake = await session.scalar(
                        select(TransactionalOutbox).where(
                            TransactionalOutbox.destination == "discussion_classify",
                            TransactionalOutbox.linked_entity_id == source.intake_message_id,
                        )
                    )
                    prepared = intake.payload.get("prepared_documents") if intake else None
                    if isinstance(prepared, dict):
                        document_text_chars = sum(
                            len(d["text"]) for d in prepared.get("documents", [])
                        )
            worker_draft = task.task_draft
            if run.execution_contract_version == "execution-contract.v2":
                worker_draft = {k: v for k, v in task.task_draft.items() if k != "needs_planning"}
                instruction = (
                    "Execute exactly this task contract from the approved plan. "
                    "Do not plan, decompose the goal, create follow-up tasks or expand scope. "
                    "If the contract cannot be executed, report the blocker to the lead. "
                    "Do not apply, publish or deploy results."
                )
                if step.payload.get("result_kind") == "report":
                    worker_draft = {**worker_draft, "report_contract": "task-report.v1"}
                    instruction += (
                        " Return a TaskReport with summary, findings, sources and limitations. "
                        "Cite repository paths/lines or retrieved URLs, distinguish evidence "
                        "from assumptions, and address every requested outcome. Do not edit files."
                    )
                if step.step_type == "execute_code":
                    instruction = f"{instruction} {_EXECUTOR_BLOCKED_INSTRUCTION}"
                context = (
                    *context,
                    ContextItem(
                        source="system_executor_contract",
                        reference="execution-contract.v2",
                        content=instruction,
                        content_hash=hashlib.sha256(instruction.encode()).hexdigest(),
                    ),
                )
            output_schema_name, output_schema_version, output_json_schema = result_schema_for_step(
                step.step_type, worker_draft
            )
            reasoning_max_tokens = step.payload.get("reasoning_max_tokens")
            if reasoning_max_tokens is not None and (
                isinstance(reasoning_max_tokens, bool)
                or not isinstance(reasoning_max_tokens, int)
                or reasoning_max_tokens < 1
            ):
                raise LookupError("provider reasoning token budget is invalid")
            return (
                ProviderRequest(
                    task_id=task.id,
                    run_id=run.id,
                    step_id=step.id,
                    provider_attempt=attempt_value,
                    lease_generation=request.lease.generation,
                    role=provider_role,
                    required_capabilities=frozenset(
                        Capability(value) for value in step.required_capabilities
                    ),
                    original_input_reference=original_reference,
                    original_input=original_input,
                    document_text_chars=document_text_chars,
                    task_draft=worker_draft,
                    context=context,
                    system_policy_revision=run.policy_revision,
                    prompt_revision=run.prompt_revision or "provider-step-v1",
                    output_schema_name=output_schema_name,
                    output_schema_version=output_schema_version,
                    output_json_schema=output_json_schema,
                    timeout_seconds=step.timeout_seconds,
                    max_input_tokens=reservation.reserved_input_tokens,
                    max_output_tokens=reservation.reserved_output_tokens,
                    reasoning_max_tokens=reasoning_max_tokens,
                    reserved_cost_units=Decimal(reservation.reserved_cost_units),
                    reserved_quota_units=Decimal(reservation.reserved_quota_units),
                    sandbox_reference=(f"worktree:{worktree.id}" if worktree is not None else None),
                    mcp_servers=worker_mcp_servers(
                        profile.provider, step.step_type, self._worker_mcp_servers
                    ),
                ),
                profile.id,
                reservation.id,
                run.configuration_revision,
            )


def worker_mcp_servers(
    provider: str, step_type: str, configured: Mapping[str, str]
) -> dict[str, str]:
    """The executor's worker MCP servers apply to Codex task work, never to reviews."""
    return dict(configured) if provider == "codex" and step_type != "review" else {}


SAFE_PROVIDER_STEP_TYPES = frozenset({"research_execute", "synthesize"})


def _research_result_bytes(result: ProviderResult) -> bytes:
    if result.status is not ProviderResultStatus.SUCCEEDED:
        return b""
    payload = {
        "schema": RESEARCH_PROVIDER_RESULT_SCHEMA_VERSION,
        "schema_version": RESEARCH_PROVIDER_RESULT_SCHEMA_VERSION,
        "text": result.text,
        "structured_output": result.structured_output,
        "finish_reason": result.finish_reason,
        "provider_request_id": result.provider_request_id,
    }
    return json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def _require_source_report_shape(resolved: object) -> None:
    """Fail closed on source-report shape mismatch before provider spend.

    Legacy ``research-provider-result.v1`` bindings pass through (no verified
    label). Kept as the D0-named entry point; delegates to the D3 pair
    validator in ``context.bindings`` (same categories, wider pair coverage).
    """

    validate_resolved_bindings(resolved)


async def _consumer_steps(
    session: AsyncSession,
    *,
    run_id: uuid.UUID,
    producer_ordinal: int,
    consumer_types: frozenset[str] = frozenset({"synthesize"}),
) -> tuple[Step, ...]:
    """Return downstream steps that declare ``producer_ordinal`` as a predecessor."""

    steps = (await session.scalars(select(Step).where(Step.run_id == run_id))).all()
    consumers: list[Step] = []
    for candidate in steps:
        if candidate.step_type not in consumer_types:
            continue
        metadata = (
            candidate.dependency_metadata if isinstance(candidate.dependency_metadata, dict) else {}
        )
        predecessors = metadata.get("predecessor_ordinals", [])
        if isinstance(predecessors, list) and producer_ordinal in predecessors:
            consumers.append(candidate)
    return tuple(consumers)


def repair_context_item(step: Step) -> ContextItem | None:
    """Expose only bounded, system-produced repair evidence to the worker."""

    raw = step.payload.get("repair_context")
    if not isinstance(raw, dict) or step.step_type not in {"execute_code", "execute_agent"}:
        return None
    allowed = {
        key: raw.get(key)
        for key in (
            "source",
            "category",
            "summary",
            "review_summary",
            "failure_fingerprint",
            # Last: raw output is the longest and the least costly to cut.
            "validation_result",
        )
        if raw.get(key) is not None
    }
    content = json.dumps(
        {
            "instruction": (
                "Revise the report to address the validation/review findings. Keep the original "
                "task scope, cite sources and disclose limitations. Do not edit repository files."
                if step.step_type == "execute_agent"
                else "Repair the existing worktree so the local validation/review findings pass. "
                "Keep the original task scope; do not replace or bypass trusted gates. "
                + _EXECUTOR_BLOCKED_INSTRUCTION
            ),
            "evidence": allowed,
        },
        ensure_ascii=False,
        # Written order, not sorted: sorted keys put the evidence first and the cut below
        # then removed the instruction itself.
        separators=(",", ":"),
    )[:4_000]
    fingerprint = raw.get("failure_fingerprint")
    reference = (
        f"repair:{step.id}:{fingerprint[:12]}"
        if isinstance(fingerprint, str) and fingerprint
        else f"repair:{step.id}:1"
    )
    return ContextItem(
        source="system_repair",
        reference=reference,
        content=content,
        content_hash=hashlib.sha256(content.encode()).hexdigest(),
    )


def static_delivery_context(project: object | None) -> ContextItem | None:
    """Load the system-owned static delivery contract deterministically for workers."""

    deployment = getattr(project, "static_deployment", None)
    if deployment is None or not deployment.enabled:
        return None
    contract = {
        "asset_type": "skill",
        "id": "static-site-delivery",
        "version": "1",
        "status": "verified",
        "trigger": "task touches a project with configured static delivery",
        "worker_responsibility": (
            "prepare repository files that form the configured static source snapshot"
        ),
        "publisher_responsibility": (
            "after human approval, Vuzol publish_static atomically publishes and probes the site"
        ),
        "forbidden_worker_actions": [
            "start or manage a local server",
            "upload to external hosting or file-sharing services",
            "claim localhost or a sandbox address is a deployment",
            "write deployment URL marker files",
        ],
        "validation_rules": [
            "entrypoint exists inside the configured source directory",
            "entrypoint CSS and script references are relative and included in the release",
            "trusted project gates pass before approval",
            "public URL returns a non-empty HTTP 200 response after publication",
        ],
        "configured_source_directory": deployment.source_directory.as_posix(),
        "configured_entrypoint": deployment.entrypoint.as_posix(),
        "configured_include": [path.as_posix() for path in deployment.include],
        "configured_url_path": deployment.url_path,
    }
    content = json.dumps(contract, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return ContextItem(
        source="system_skill",
        reference="skill:static-site-delivery:v1",
        content=content,
        content_hash=hashlib.sha256(content.encode()).hexdigest(),
    )


def _reservation_id(payload: dict[str, object]) -> uuid.UUID | None:
    value = payload.get("budget_reservation_id")
    if not isinstance(value, str):
        return None
    try:
        return uuid.UUID(value)
    except (AttributeError, TypeError, ValueError):
        return None


def _safe_exception_location(error: Exception) -> str | None:
    traceback = error.__traceback__
    if traceback is None:
        return None
    while traceback.tb_next is not None:
        traceback = traceback.tb_next
    code = traceback.tb_frame.f_code
    return f"{Path(code.co_filename).name}:{code.co_name}:{traceback.tb_lineno}"


def provider_handlers(handler: ProviderStepHandler) -> dict[str, ProviderStepHandler]:
    return {step_type: handler for step_type in SAFE_PROVIDER_STEP_TYPES}


def executor_provider_handlers(handler: ProviderStepHandler) -> dict[str, ProviderStepHandler]:
    return {"execute_agent": handler, "execute_code": handler}
