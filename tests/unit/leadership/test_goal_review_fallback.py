"""Goal-review fallback skips the lead's own profile and reports tried models."""

import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from tests.unit.providers.test_pi_adapter import profile as pi_profile

from vuzol.config.models import ProviderRole
from vuzol.config.registries import ProfileRegistry
from vuzol.config.revision import assignment_revision
from vuzol.config.settings import Settings
from vuzol.leadership import composition
from vuzol.leadership.composition import _TurnModels
from vuzol.leadership.fencing import TurnClaim
from vuzol.leadership.invocation_context import TurnInvocationContext, current_turn
from vuzol.leadership.model import LeadModelUnavailable
from vuzol.projects.model_matrix import ModelAssignment


@pytest.fixture
def anyio_backend():
    return "asyncio"


class _DummyFactory:
    @asynccontextmanager
    async def begin(self):
        yield SimpleNamespace()

    __call__ = begin


def _make_profiles():
    lead = pi_profile().model_copy(
        update={
            "id": "pi-opencode-go-a",
            "model": "deepseek-v4.1-flash",
            "roles": frozenset({ProviderRole.LEAD, ProviderRole.REVIEWER, ProviderRole.EXECUTOR}),
        }
    )
    primary = pi_profile().model_copy(
        update={
            "id": "claude-a-sonnet",
            "provider": "claude",
            "model": "sonnet",
            "runtime_identity": "vuzol-claude-a",
            "state_directory": pi_profile().state_directory.parent / "claude-test",
            "roles": frozenset({ProviderRole.REVIEWER, ProviderRole.EXECUTOR}),
        }
    )
    helium = pi_profile().model_copy(
        update={
            "id": "agy-a-helium",
            "provider": "agy",
            "model": "gemini-helium-medium",
            "runtime_identity": "vuzol-agy-a",
            "state_directory": pi_profile().state_directory.parent / "agy-test",
            "roles": frozenset({ProviderRole.REVIEWER, ProviderRole.EXECUTOR}),
        }
    )
    return lead, primary, helium


def _assignment(profile) -> ModelAssignment:
    return ModelAssignment(
        profile_id=profile.id,
        model=profile.model,
        reasoning_effort=profile.model_reasoning_effort,
        content_revision=assignment_revision(profile),
    )


@pytest.mark.anyio
async def test_goal_review_falls_back_to_helium_and_skips_lead_profile(monkeypatch):
    lead, primary, helium = _make_profiles()
    adapters = {p.id: AsyncMock() for p in (lead, primary, helium)}
    settings = Settings(
        _env_file=None,
        execution={"reviewer_fallback_profile_ids": (lead.id, helium.id)},
    )
    model = _TurnModels(
        _DummyFactory(),
        settings,
        ProfileRegistry((lead, primary, helium)),
        None,
        SimpleNamespace(get=adapters.__getitem__),
        None,
        None,
        None,
    )
    model._pins = AsyncMock(
        return_value={"lead": _assignment(lead), "goal_reviewer": _assignment(primary)}
    )
    calls = []

    class _FakeVerifier:
        def __init__(self, factory, profile, adapter, *, limits, timeout_seconds, fallback_round=0):
            self.profile = profile
            self.fallback_round = fallback_round

        async def verify(self, goal_id, *, claim):
            calls.append((self.profile.id, self.fallback_round))
            if self.profile.id == primary.id:
                raise LeadModelUnavailable(
                    "goal_review_unavailable",
                    definitive=True,
                    failure_category="quota_exhausted",
                    profile_id=primary.id,
                )

    monkeypatch.setattr(composition, "GoalVerifier", _FakeVerifier)
    goal_id, wakeup_id = uuid.uuid4(), uuid.uuid4()
    claim = TurnClaim(goal_id, wakeup_id, "worker", 1, 1)
    token = current_turn.set(TurnInvocationContext(claim, uuid.uuid4(), "p", 1, 1, 1))
    try:
        await model.verify(goal_id, claim=claim)
    finally:
        current_turn.reset(token)

    assert calls == [(primary.id, 0), (helium.id, 2)]


@pytest.mark.anyio
async def test_goal_review_exhaustion_preserves_tried_profiles_and_earliest_reset(monkeypatch):
    lead, primary, helium = _make_profiles()
    adapters = {p.id: AsyncMock() for p in (lead, primary, helium)}
    settings = Settings(
        _env_file=None,
        project_lead={"reviewer_fallback_profile_ids": [helium.id]},
    )
    model = _TurnModels(
        _DummyFactory(),
        settings,
        ProfileRegistry((lead, primary, helium)),
        None,
        SimpleNamespace(get=adapters.__getitem__),
        None,
        None,
        None,
    )
    model._pins = AsyncMock(
        return_value={"lead": _assignment(lead), "goal_reviewer": _assignment(primary)}
    )
    later = datetime.now(UTC) + timedelta(hours=3)
    sooner = datetime.now(UTC) + timedelta(hours=1)

    class _FakeVerifier:
        def __init__(self, factory, profile, adapter, *, limits, timeout_seconds, fallback_round=0):
            self.profile = profile

        async def verify(self, goal_id, *, claim):
            raise LeadModelUnavailable(
                "goal_review_unavailable",
                definitive=True,
                failure_category="quota_exhausted",
                retry_at=later if self.profile.id == primary.id else sooner,
                profile_id=self.profile.id,
            )

    monkeypatch.setattr(composition, "GoalVerifier", _FakeVerifier)
    goal_id, wakeup_id = uuid.uuid4(), uuid.uuid4()
    claim = TurnClaim(goal_id, wakeup_id, "worker", 1, 1)
    token = current_turn.set(TurnInvocationContext(claim, uuid.uuid4(), "p", 1, 1, 1))
    try:
        with pytest.raises(LeadModelUnavailable) as raised:
            await model.verify(goal_id, claim=claim)
    finally:
        current_turn.reset(token)

    assert raised.value.failure_category == "quota_exhausted"
    assert raised.value.profile_id == primary.id
    assert raised.value.tried_profiles == (primary.id, helium.id)
    assert raised.value.retry_at == sooner
