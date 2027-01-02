"""An unavailable provider with no usage must not spend the step's output budget."""

from __future__ import annotations

import uuid
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.providers import budgets, handlers
from vuzol.providers.domain import NormalizedUsage, ProviderErrorCategory
from vuzol.providers.errors import ProviderFailure
from vuzol.storage.models import ProviderBudgetReservation
from vuzol.storage.types import BudgetReservationStatus

_STEP_OUTPUT = 25_000


async def _fail(
    monkeypatch: pytest.MonkeyPatch,
    category: ProviderErrorCategory,
    usage: NormalizedUsage | None = None,
) -> tuple[ProviderBudgetReservation, AsyncMock]:
    """Run one failing call over a full-step reservation."""
    step_id = uuid.uuid4()
    reservation = ProviderBudgetReservation(
        id=uuid.uuid4(),
        step_id=step_id,
        reserved_output_tokens=_STEP_OUTPUT,
        status=BudgetReservationStatus.RESERVED,
    )
    session = AsyncMock()
    session.scalar.side_effect = [reservation, SimpleNamespace(id=step_id)]
    factory = MagicMock()
    factory.begin.return_value.__aenter__ = AsyncMock(return_value=session)
    factory.begin.return_value.__aexit__ = AsyncMock(return_value=False)
    charge = AsyncMock()
    monkeypatch.setattr(handlers, "reconcile_usage", charge)
    monkeypatch.setattr(handlers, "record_failure_observation", AsyncMock())
    monkeypatch.setattr(handlers, "account_usage", lambda _profile, measured: measured)
    handler = handlers.ProviderStepHandler(factory, MagicMock(), MagicMock())
    for name in ("_outputs_root", "_retain_active_worktree", "_outputs_receipt"):
        monkeypatch.setattr(handler, name, AsyncMock(return_value=None))
    monkeypatch.setattr(handler, "_accounting", MagicMock())
    adapter = MagicMock()
    adapter.execute = AsyncMock(
        side_effect=ProviderFailure(
            category,
            retryable=True,
            request_sent=True,
            safe_summary="unavailable",
            usage=usage,
        )
    )
    request = MagicMock()
    request.lease.step.id = step_id

    await handler._execute_built(
        request,
        MagicMock(),
        built=(MagicMock(), "profile", reservation.id, "revision"),
        profile=MagicMock(),
        adapter=adapter,
        access=None,
    )
    return reservation, charge


@pytest.mark.anyio
async def test_unavailable_without_usage_leaves_the_budget_for_a_retry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reservation, charge = await _fail(monkeypatch, ProviderErrorCategory.PROVIDER_UNAVAILABLE)

    assert reservation.status is BudgetReservationStatus.RELEASED
    charge.assert_not_awaited()

    async def held(_session: object, **_: object) -> tuple[Any, ...]:
        outstanding = reservation.status is BudgetReservationStatus.RESERVED
        return (0, _STEP_OUTPUT if outstanding or charge.await_count else 0, 0, 0)

    monkeypatch.setattr(budgets, "_usage_totals", held)
    monkeypatch.setattr(budgets, "_reserved_totals", AsyncMock(return_value=(0, 0, 0, 0)))
    limits = SimpleNamespace(
        provider_call_output_tokens=_STEP_OUTPUT,
        step_output_tokens=_STEP_OUTPUT,
        task_output_tokens=_STEP_OUTPUT,
        usage_total_enforcement="hard",
    )
    allowance = await budgets.remaining_output_allowance(
        AsyncMock(),
        task_id=uuid.uuid4(),
        step_id=reservation.step_id,
        budget_epoch=0,
        requested=_STEP_OUTPUT,
        limits=limits,  # type: ignore[arg-type]
    )
    assert allowance == _STEP_OUTPUT


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("category", "usage"),
    (
        (
            ProviderErrorCategory.PROVIDER_UNAVAILABLE,
            NormalizedUsage(output_tokens=120, duration_ms=1),
        ),
        (ProviderErrorCategory.TIMEOUT, None),
        (ProviderErrorCategory.CANCELLED, None),
    ),
)
async def test_measured_or_ambiguous_failures_are_still_charged(
    monkeypatch: pytest.MonkeyPatch,
    category: ProviderErrorCategory,
    usage: NormalizedUsage | None,
) -> None:
    reservation, charge = await _fail(monkeypatch, category, usage)

    assert reservation.status is BudgetReservationStatus.RESERVED
    charge.assert_awaited_once()
    assert charge.await_args is not None
    assert charge.await_args.kwargs["conservative"] is (usage is None)
