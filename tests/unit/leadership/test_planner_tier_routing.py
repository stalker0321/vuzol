"""Tests for default Sonnet planner routing and explicit Opus escalation."""

from __future__ import annotations

import asyncio
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

from tests.unit.providers.test_pi_adapter import profile as pi_profile

from vuzol.config.models import ProviderRole
from vuzol.config.registries import ProfileRegistry
from vuzol.config.revision import assignment_revision
from vuzol.config.settings import ProjectLeadSettings, Settings
from vuzol.leadership import planning
from vuzol.leadership.composition import _TurnModels
from vuzol.leadership.model import LeadDecision, LeadSnapshot
from vuzol.leadership.provider_model import parse_lead_response
from vuzol.projects.model_matrix import ModelAssignment


class _DummyFactory:
    @asynccontextmanager
    async def begin(self):
        yield SimpleNamespace()

    __call__ = begin


def _pin(profile) -> ModelAssignment:
    return ModelAssignment(
        profile_id=profile.id,
        model=profile.model,
        reasoning_effort=profile.model_reasoning_effort,
        content_revision=assignment_revision(profile),
    )


def _snapshot(*, planner_tier: str | None = None) -> LeadSnapshot:
    req: dict[str, object] = {"goal": "Добавить кнопку"}
    if planner_tier is not None:
        req["planner_tier"] = planner_tier
    return LeadSnapshot(
        goal_id=uuid.uuid4(),
        project_id="demo",
        lifecycle="active",
        version=1,
        fence_epoch=1,
        scope_revision=1,
        criteria=(),
        satisfied_criteria=(),
        integration_branch="vuzol-managed/demo/1",
        current_package_id=None,
        current_package_status=None,
        integration_head_commit=None,
        request="Добавить кнопку",
        superseded_request=None,
        scope_text="Добавить кнопку",
        waiting_reason=None,
        completed_package_count=0,
        owner_answer=None,
        owner_event=None,
        invocation_id=uuid.uuid4(),
        result_context={"event": {"wakeup_kind": "plan_requested", "request": req}},
    )


def test_parse_lead_response_supports_planner_tier() -> None:
    default_plan = parse_lead_response(
        {
            "reply": "Планирую.",
            "commands": [
                {
                    "name": "request_plan",
                    "payload": {"goal": "Починить верстку"},
                    "reason": "routine",
                }
            ],
        }
    )
    assert default_plan.commands[0].payload["planner_tier"] == "default"

    strong_revise = parse_lead_response(
        {
            "reply": "Перепланирую глубоко.",
            "commands": [
                {
                    "name": "revise_plan",
                    "payload": {"reason": "сложная архитектура", "planner_tier": "strong"},
                    "reason": "owner asked for opus",
                }
            ],
        }
    )
    assert strong_revise.commands[0].payload["planner_tier"] == "strong"


def test_planner_tier_routes_between_sonnet_and_opus_with_fallback(monkeypatch) -> None:
    base = pi_profile()
    assert base.state_directory is not None
    sonnet = base.model_copy(
        update={
            "id": "claude-a-sonnet",
            "provider": "claude",
            "model": "sonnet",
            "runtime_identity": "vuzol-claude-sonnet-test",
            "state_directory": base.state_directory.parent / "claude-sonnet-test",
            "roles": frozenset(
                {ProviderRole.PLANNER, ProviderRole.EXECUTOR, ProviderRole.REVIEWER}
            ),
        }
    )
    opus = base.model_copy(
        update={
            "id": "claude-a-opus-medium",
            "provider": "claude",
            "model": "opus",
            "runtime_identity": "vuzol-claude-opus-test",
            "state_directory": base.state_directory.parent / "claude-opus-test",
            "roles": frozenset({ProviderRole.LEAD, ProviderRole.PLANNER, ProviderRole.EXECUTOR}),
        }
    )
    registry = ProfileRegistry([sonnet, opus])
    settings = Settings(
        environment="test",
        project_lead=ProjectLeadSettings(
            enabled=True,
            planner_profile_id="claude-a-sonnet",
            planner_strong_profile_id="claude-a-opus-medium",
        ),
    )
    chosen_profiles: list[str] = []

    async def fake_generate_plan(_factory, _snapshot, profile, _adapter, **_kwargs):
        chosen_profiles.append(profile.id)
        return LeadDecision(reply="", commands=(), planning_outcome={"status": "ok"})

    monkeypatch.setattr(planning, "generate_plan", fake_generate_plan)

    models = _TurnModels(
        _DummyFactory(),  # type: ignore[arg-type]
        settings,
        registry,
        None,
        None,
        None,
        AsyncMock(),
        None,
    )
    pins = {"planner_light": _pin(sonnet), "planner_strong": _pin(opus)}
    monkeypatch.setattr(models, "_pins", AsyncMock(return_value=pins))

    asyncio.run(models.decide(_snapshot()))
    asyncio.run(models.decide(_snapshot(planner_tier="strong")))
    assert chosen_profiles == ["claude-a-sonnet", "claude-a-opus-medium"]

    # Backward compatibility: when only planner_strong is pinned, default still succeeds.
    monkeypatch.setattr(models, "_pins", AsyncMock(return_value={"planner_strong": _pin(opus)}))
    asyncio.run(models.decide(_snapshot()))
    assert chosen_profiles[-1] == "claude-a-opus-medium"
