"""Step-less provider calls using the existing budget reservation and usage ledger."""

from __future__ import annotations

import asyncio
import hashlib
import json
from contextlib import suppress

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config.models import LaunchMode, ProviderProfileConfig
from vuzol.config.revision import content_revision
from vuzol.config.settings import HardLimits
from vuzol.leadership.invocation_context import (
    TurnInvocationContext,
    current_turn,
    invocation_current,
)
from vuzol.leadership.model import LeadModelUnavailable
from vuzol.leadership.persistence import LeadershipInference
from vuzol.observability import get_logger
from vuzol.projects.executor_preference import PAYLOAD_MODEL_OVERRIDE
from vuzol.providers.budgets import (
    BudgetExceeded,
    GoalBudgetExceeded,
    ProfileBusy,
    accounting_for_profile,
    estimate_reservation,
    release_unsent_invocation,
    reserve_invocation_budget,
    settle_invocation_budget,
)
from vuzol.providers.domain import (
    NormalizedUsage,
    ProviderErrorCategory,
    ProviderFailureDetails,
    ProviderRequest,
    ProviderResult,
    ProviderResultStatus,
)
from vuzol.providers.errors import ProviderFailure
from vuzol.providers.ports import ProviderAdapter
from vuzol.storage.models import ProviderBudgetReservation
from vuzol.storage.types import BudgetReservationStatus
from vuzol.workflows.ports import CancellationContext

_logger = get_logger(__name__)


def _failure_reason(failure: ProviderFailureDetails | None, purpose: str) -> str:
    if purpose == "lead_research_job":
        return failure.category.value if failure else "unavailable"
    if purpose == "planning":
        return "planner_" + (failure.category.value if failure else "unavailable")
    review = purpose == "project_goal_review"
    if failure is not None and failure.category is ProviderErrorCategory.INVALID_STRUCTURED_OUTPUT:
        return "goal_review_invalid" if review else "lead_response_invalid"
    return "goal_review_unavailable" if review else "lead_model_unavailable"


async def invoke(
    factory: async_sessionmaker[AsyncSession],
    profile: ProviderProfileConfig,
    adapter: ProviderAdapter,
    request: ProviderRequest,
    *,
    purpose: str,
    limits: HardLimits,
    round: int = 0,
) -> ProviderResult:
    context = current_turn.get()
    research_chain = purpose == "lead_research_job" and PAYLOAD_MODEL_OVERRIDE in request.task_draft
    # Runtime authority is kept out of the model's prompt. The CLI adapter
    # hands the reference to the supervised transport, which verifies it.
    if context is not None and profile.launch_mode is LaunchMode.CLI:
        request = request.model_copy(
            update={
                "sandbox_reference": f"lead-turn:{context.turn_id}",
                "lease_generation": context.claim.lease_epoch,
            }
        )
    input_payload = request.model_dump(
        mode="json",
        exclude={
            "lease_generation",
            "reserved_cost_units",
            "reserved_quota_units",
        },
    )
    # Chain receipts survive lease/turn replacement. Runtime authority is still checked
    # before replay and before send, but is not part of the immutable research input.
    hash_payload = (
        {k: v for k, v in input_payload.items() if k != "sandbox_reference"}
        if research_chain
        else input_payload
    )
    input_hash = hashlib.sha256(
        json.dumps(
            hash_payload,
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
    ).hexdigest()
    phase = {
        "project_goal_review": "goal_review",
        "planning": "planner",
        "lead_research_job": "planner",
    }.get(purpose, "lead")
    estimate = estimate_reservation(
        profile, input_tokens=request.max_input_tokens, output_tokens=request.max_output_tokens
    )
    try:
        async with factory.begin() as session:
            if context is not None:
                if not await invocation_current(session, context):
                    raise LeadModelUnavailable("lead_model_unavailable")
                prior = (
                    await session.get(LeadershipInference, request.task_id)
                    if research_chain
                    else await session.scalar(
                        select(LeadershipInference).where(
                            LeadershipInference.turn_id == context.turn_id,
                            LeadershipInference.phase == phase,
                            LeadershipInference.round == round,
                        )
                    )
                )
                if prior is not None:
                    if (
                        prior.id != request.task_id
                        or prior.input_hash != input_hash
                        or prior.profile_id != profile.id
                        or prior.profile_revision != content_revision(profile)
                    ):
                        raise LeadModelUnavailable("lead_inference_reconciliation")
                    if prior.state in {"received", "not_sent"} and prior.result is not None:
                        replay = ProviderResult.model_validate(prior.result)
                        if replay.status is not ProviderResultStatus.SUCCEEDED:
                            raise LeadModelUnavailable(
                                _failure_reason(replay.failure, purpose),
                                retryable=replay.failure is None or replay.failure.retryable,
                                definitive=replay.failure is not None
                                and (
                                    not replay.failure.request_sent
                                    or replay.failure.execution_completed
                                ),
                                failure_category=(
                                    replay.failure.category.value if replay.failure else "unknown"
                                ),
                                retry_at=replay.failure.retry_at if replay.failure else None,
                                profile_id=profile.id,
                            )
                        return replay
                    if prior.state == "not_sent":
                        raise LeadModelUnavailable(
                            "lead_model_unavailable", definitive=research_chain
                        )
                    raise LeadModelUnavailable("lead_inference_reconciliation")
            # A durable invocation without a decision is an accounting/recovery case,
            # not permission to send the same paid request again.
            from vuzol.providers.budgets import BUDGET_LOCK_KEY

            await session.execute(select(func.pg_advisory_xact_lock(BUDGET_LOCK_KEY)))
            existing = await session.scalar(
                select(ProviderBudgetReservation).where(
                    ProviderBudgetReservation.invocation_id == request.task_id
                )
            )
            if existing is not None:
                raise LeadModelUnavailable("lead_inference_reconciliation")
            active = await session.scalar(
                select(func.count())
                .select_from(ProviderBudgetReservation)
                .where(
                    ProviderBudgetReservation.profile_id == profile.id,
                    ProviderBudgetReservation.status == BudgetReservationStatus.RESERVED,
                )
            )
            if int(active or 0) >= profile.concurrency_limit:
                raise ProfileBusy("profile concurrency limit exceeded")
            reservation = await reserve_invocation_budget(
                session,
                invocation_id=request.task_id,
                profile=profile,
                estimate=estimate,
                limits=limits,
                accounting=accounting_for_profile(
                    profile,
                    purpose=purpose,
                    horizon_id=context.claim.goal_id if context is not None else None,
                ),
                # Keep the owner conversation and memory consolidation available
                # after exhaustion, but count their receipts against the goal.
                enforce_lifetime_budget=purpose
                not in {"project_lead", "lead_retrospective", "lead_dreaming"},
                # Lead turns carry the whole goal; prepare_request already bounded
                # them by lead_call_input_tokens and the model context.
                input_token_limit=limits.lead_call_input_tokens
                if purpose == "project_lead"
                else None,
            )
            reservation_id = reservation.id
            if context is not None:
                session.add(
                    LeadershipInference(
                        id=request.task_id,
                        turn_id=context.turn_id,
                        phase=phase,
                        round=round,
                        profile_id=profile.id,
                        profile_revision=content_revision(profile),
                        input_hash=input_hash,
                        request=input_payload,
                        reservation_id=reservation_id,
                        state="sending",
                    )
                )
    except BudgetExceeded as error:
        if isinstance(error, ProfileBusy):
            # Another call holds the account: not spending, and nothing to ask the owner.
            if phase == "planner":
                # Research waits for a slot itself; switching models here would let
                # crash replay revisit this choice (see below).
                raise LeadModelUnavailable("provider_busy") from error
            raise LeadModelUnavailable(
                "lead_model_unavailable",
                definitive=True,
                failure_category="provider_unavailable",
            ) from error
        if isinstance(error, GoalBudgetExceeded):
            raise LeadModelUnavailable("goal_budget_exhausted", retryable=False) from error
        # No durable attempt receipt exists yet: advancing a research chain here
        # would let crash replay revisit this choice after a later paid attempt.
        raise LeadModelUnavailable(
            "planner_budget_exceeded" if phase == "planner" else "lead_budget_exceeded",
        ) from error
    request = request.model_copy(
        update={
            "reserved_cost_units": estimate.cost_units,
            "reserved_quota_units": estimate.quota_units,
        }
    )
    result = None
    failure_receipt = None
    not_sent = False
    try:
        async with asyncio.timeout(request.timeout_seconds):
            result = await _send_guarded(factory, adapter, request, profile, context)
        if result.status is not ProviderResultStatus.SUCCEEDED and result.failure is not None:
            failure = result.failure
            raise ProviderFailure(
                failure.category,
                retryable=failure.retryable,
                request_sent=failure.request_sent,
                execution_completed=failure.execution_completed,
                usage=result.usage,
                provider_request_id=result.provider_request_id,
                diagnostic=failure.diagnostic,
                retry_at=failure.retry_at,
            )
        return result
    except ProviderFailure as error:
        not_sent = not error.request_sent
        result = error.receipt_result()
        definitive = not_sent or error.execution_completed
        if research_chain and definitive and result is None:
            # Keep structural failure evidence for replay even without measured usage.
            # Accounting below still settles the missing receipt conservatively.
            failure_receipt = ProviderResult(
                status=ProviderResultStatus.FAILED,
                usage=NormalizedUsage(duration_ms=0),
                adapter_version="research-failure.v1",
                failure=error.details(),
            )
        _logger.warning(
            "Project model invocation failed",
            extra={
                "event": "leadership.provider_failed",
                "invocation_id": str(request.task_id),
                "phase": phase,
                "profile_id": profile.id,
                "failure": error.details().model_dump(mode="json"),
            },
        )
        raise LeadModelUnavailable(
            _failure_reason(error.details(), purpose),
            retryable=error.retryable,
            definitive=definitive,
            failure_category=error.category.value,
            retry_at=error.retry_at,
            profile_id=profile.id,
        ) from error
    except Exception as error:
        _logger.warning(
            "Project model invocation ended without a receipt",
            extra={
                "event": "leadership.provider_receipt_missing",
                "invocation_id": str(request.task_id),
                "phase": phase,
                "profile_id": profile.id,
                "category": "timeout" if isinstance(error, TimeoutError) else "unknown",
                # Without the type the operator cannot tell a bad pin from a crash.
                "error_type": type(error).__name__,
            },
            exc_info=error,
        )
        raise LeadModelUnavailable(
            _failure_reason(None, purpose),
            failure_category="timeout" if isinstance(error, TimeoutError) else "unknown",
            profile_id=profile.id,
        ) from error
    finally:
        async with factory.begin() as session:
            stored = await session.get(
                ProviderBudgetReservation, reservation_id, with_for_update=True
            )
            assert stored is not None
            if not_sent:
                await release_unsent_invocation(session, stored)
            elif stored.status is BudgetReservationStatus.RESERVED:
                await settle_invocation_budget(
                    session,
                    reservation=stored,
                    profile=profile,
                    usage=None if result is None else result.usage,
                    provider_request_id=None if result is None else result.provider_request_id,
                    outcome="unknown" if result is None else result.status.value,
                    conservative=result is None,
                )
            elif result is not None:
                await settle_invocation_budget(
                    session,
                    reservation=stored,
                    profile=profile,
                    usage=result.usage,
                    provider_request_id=result.provider_request_id,
                    outcome=result.status.value,
                )
            if context is not None:
                phase_row = await session.get(
                    LeadershipInference, request.task_id, with_for_update=True
                )
                assert phase_row is not None
                receipt = result or failure_receipt
                phase_row.state = (
                    "not_sent" if not_sent else "unknown" if receipt is None else "received"
                )
                phase_row.result = None if receipt is None else receipt.model_dump(mode="json")


async def _send_guarded(
    factory: async_sessionmaker[AsyncSession],
    adapter: ProviderAdapter,
    request: ProviderRequest,
    profile: ProviderProfileConfig,
    context: TurnInvocationContext | None,
) -> ProviderResult:
    cancellation = CancellationContext()
    if context is None:
        return await adapter.execute(request, profile, cancellation)

    async def admissible() -> bool:
        async with asyncio.timeout(5), factory.begin() as session:
            return await invocation_current(session, context)

    try:
        permitted = await admissible()
    except Exception as error:
        raise ProviderFailure(
            ProviderErrorCategory.PROVIDER_UNAVAILABLE,
            retryable=True,
            request_sent=False,
            safe_summary="lead authority could not be checked before provider send",
        ) from error
    if not permitted:
        raise ProviderFailure(
            ProviderErrorCategory.CANCELLED,
            retryable=False,
            request_sent=False,
            safe_summary="lead authority was revoked before provider send",
        )

    async def watch() -> None:
        while True:
            await asyncio.sleep(0.25)
            if not await admissible():
                return

    execution = asyncio.create_task(adapter.execute(request, profile, cancellation))
    watcher = asyncio.create_task(watch())
    try:
        done, _ = await asyncio.wait((execution, watcher), return_when=asyncio.FIRST_COMPLETED)
        if execution in done:
            # A simultaneous revocation may forbid applying the answer, but
            # must not erase an already available provider/usage receipt.
            return await execution
        if watcher in done:
            # A failed database check is also a lost authority, not permission
            # to continue until the provider happens to finish.
            with suppress(Exception):
                watcher.result()
            raise LeadModelUnavailable("lead_model_unavailable")
        return await execution
    finally:
        cancellation.request()
        for task in (watcher, execution):
            if not task.done():
                task.cancel()
        await asyncio.gather(watcher, execution, return_exceptions=True)
