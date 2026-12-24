"""Unit tests for node aliases, per-step worker overrides, and planner/router propagation."""

from __future__ import annotations

import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import cast
from unittest.mock import AsyncMock

import pytest
from pydantic import HttpUrl

from vuzol.config.models import (
    BudgetMode,
    Capability,
    CostClass,
    LaunchMode,
    ProviderProfileConfig,
    ProviderRole,
)
from vuzol.config.registries import (
    ConfigurationBundle,
    ProfileRegistry,
    ProjectRegistry,
    SandboxRegistry,
    TopicRegistry,
)
from vuzol.config.settings import ExecutionNode, ExecutionSettings, Settings
from vuzol.discussion.domain import PlanDraft, PlanItemDraft, canonical_plan_body
from vuzol.discussion.service import _plan_from_revision_body
from vuzol.leadership.overrides import (
    describe_available_targets,
    resolve_batch_profile,
    resolve_node_selector,
    resolve_step_override,
    resolve_worker_profile,
    validate_node_profile_pair,
)
from vuzol.leadership.planning import parse_plan_response
from vuzol.providers.routing import _resolve_route_pins, _RoutePinResolution, claim_routed_step
from vuzol.storage.models import Run, Step, Task
from vuzol.storage.types import QueueClass, StepStatus


def _cli_profile(
    profile_id: str, provider: str, model: str, *, state_root: Path
) -> ProviderProfileConfig:
    return ProviderProfileConfig(
        id=profile_id,
        provider=provider,
        model=model,
        launch_mode=LaunchMode.CLI,
        roles=frozenset({ProviderRole.EXECUTOR}),
        capabilities=frozenset(
            {
                Capability.REPOSITORY_READ,
                Capability.FILESYSTEM_WRITE,
                Capability.CODE_EDIT,
                Capability.PROJECT_SHELL,
            }
        ),
        cost_class=CostClass.BALANCED,
        supported_task_types=frozenset({"code"}),
        sandbox_required=True,
        credential_required=False,
        runtime_identity=f"id-{profile_id}",
        state_directory=state_root / profile_id,
        concurrency_limit=4,
    )


def _api_profile(profile_id: str, model: str) -> ProviderProfileConfig:
    return ProviderProfileConfig(
        id=profile_id,
        provider="openai-compatible",
        model=model,
        launch_mode=LaunchMode.API,
        roles=frozenset({ProviderRole.SUMMARIZER}),
        capabilities=frozenset(),
        cost_class=CostClass.CHEAP,
        supported_task_types=frozenset({"code"}),
        api_base_url=HttpUrl("https://api.deepseek.com/v1"),
        credential_reference="env:TEST_API_KEY",
        credential_required=True,
        concurrency_limit=4,
    )


def _nodes() -> tuple[ExecutionNode, ...]:
    return (
        ExecutionNode(
            id="gcp",
            docker_socket=Path("/run/user/994/vuzol-node-gcp.sock"),
            label="NL (GCP)",
            aliases=("nl", "нл", "netherlands", "голландия"),
            model_call_parallelism=4,
            provider_parallelism=2,
        ),
    )


def _profiles(state_root: Path) -> tuple[ProviderProfileConfig, ...]:
    return (
        _cli_profile("claude-a-opus-medium", "claude", "claude-opus-5.5", state_root=state_root),
        _cli_profile("claude-a-sonnet", "claude", "claude-sonnet-4.5", state_root=state_root),
        _cli_profile("agy-a-neon", "agy", "neon", state_root=state_root),
        _cli_profile("agy-a-helium", "agy", "helium", state_root=state_root),
        _cli_profile("pi-opencode-go-a", "pi", "deepseek-v4.1-flash", state_root=state_root),
        _api_profile("inbox-flash-a", "deepseek-v4.1-flash"),
    )


def test_node_alias_resolution() -> None:
    nodes = _nodes()
    assert resolve_node_selector("nl", nodes) == "gcp"
    assert resolve_node_selector("НЛ", nodes) == "gcp"
    assert resolve_node_selector("GCP", nodes) == "gcp"
    assert resolve_node_selector("локально", nodes) == "local"
    assert resolve_node_selector("local", nodes) == "local"
    assert resolve_node_selector(None, nodes) is None
    with pytest.raises(ValueError, match="unknown target_node"):
        resolve_node_selector("mars", nodes)


def test_worker_and_batch_shorthand_resolution(tmp_path: Path) -> None:
    profiles = _profiles(tmp_path)
    assert resolve_worker_profile("опус", profiles) == "claude-a-opus-medium"
    assert resolve_worker_profile("opus", profiles) == "claude-a-opus-medium"
    assert resolve_worker_profile("неон", profiles) == "agy-a-neon"
    assert resolve_worker_profile("helium", profiles) == "agy-a-helium"
    assert resolve_worker_profile("гелий", profiles) == "agy-a-helium"
    # Legacy aliases keep working and now resolve to Helium.
    assert resolve_worker_profile("hydrogen", profiles) == "agy-a-helium"
    assert resolve_worker_profile("гидроген", profiles) == "agy-a-helium"
    assert resolve_worker_profile("дипсик", profiles) == "pi-opencode-go-a"

    assert resolve_batch_profile("дипсик", profiles) == "pi-opencode-go-a"
    assert resolve_batch_profile("inbox-flash-a", profiles) == "inbox-flash-a"

    with pytest.raises(ValueError, match="unknown worker_profile"):
        resolve_worker_profile("nonexistent-model", profiles)


def test_validate_node_profile_pair_and_describe_targets(tmp_path: Path) -> None:
    nodes = _nodes()
    profiles = _profiles(tmp_path)
    by_id = {p.id: p for p in profiles}
    validate_node_profile_pair("gcp", "pi-opencode-go-a", by_id)
    validate_node_profile_pair("local", "claude-a-opus-medium", by_id)
    with pytest.raises(ValueError, match="supports only pi profiles"):
        validate_node_profile_pair("gcp", "claude-a-opus-medium", by_id)

    resolved = resolve_step_override(
        target_node="нл",
        worker_profile="дипсик",
        batch_profile="дипсик",
        batch_max_concurrency=32,
        nodes=nodes,
        profiles=profiles,
    )
    assert resolved.as_compact_dict() == {
        "worker_profile": "pi-opencode-go-a",
        "target_node": "gcp",
        "batch_profile": "pi-opencode-go-a",
        "batch_max_concurrency": 32,
    }

    summary = describe_available_targets(nodes, profiles)
    assert [n["id"] for n in summary["nodes"]] == ["local", "gcp"]
    assert any(
        w["id"] == "pi-opencode-go-a" and w["remote_capable"] for w in summary["worker_profiles"]
    )


def test_plan_item_overrides_round_trip_and_normalize(tmp_path: Path) -> None:
    nodes = _nodes()
    profiles = _profiles(tmp_path)
    payload = {
        "plan": {
            "title": "Flibusta filter",
            "items": [
                {
                    "local_id": "split-batches",
                    "summary": "Разбить .inpx на батчи",
                    "goal": "Нарезать входной индекс",
                    "expected_outcome": "Готовые батчи",
                    "completion_criteria": ["Есть батчи"],
                    "allowed_scope": "scripts/",
                    "worker_profile": "опус",
                    "target_node": "нл",
                    "batch_profile": None,
                    "batch_max_concurrency": None,
                },
                {
                    "local_id": "run-batch",
                    "summary": "Прогнать батчи дипсиком",
                    "goal": "Классифицировать книги",
                    "expected_outcome": "Готовый jsonl",
                    "completion_criteria": ["Файл результатов готов"],
                    "allowed_scope": "results/",
                    "worker_profile": "дипсик",
                    "target_node": "nl",
                    "batch_profile": "дипсик",
                    "batch_max_concurrency": 32,
                },
            ],
        }
    }
    parsed = parse_plan_response(payload, [], nodes=nodes, profiles=profiles)
    items = parsed["plan"]["items"]
    assert items[0]["worker_profile"] == "claude-a-opus-medium"
    assert items[0]["target_node"] == "local"
    assert items[1]["worker_profile"] == "pi-opencode-go-a"
    assert items[1]["target_node"] == "gcp"
    assert items[1]["batch_profile"] == "pi-opencode-go-a"
    assert items[1]["batch_max_concurrency"] == 32

    item_ids = (uuid.uuid4(), uuid.uuid4())
    draft = PlanDraft(
        title="Flibusta filter",
        items=(
            PlanItemDraft(
                local_id="split-batches",
                summary="Разбить .inpx на батчи",
                goal="Нарезать входной индекс",
                expected_outcome="Готовые батчи",
                completion_criteria=("Есть батчи",),
                allowed_scope="scripts/",
                worker_profile="claude-a-opus-medium",
                target_node="local",
            ),
            PlanItemDraft(
                local_id="run-batch",
                summary="Прогнать батчи дипсиком",
                goal="Классифицировать книги",
                expected_outcome="Готовый jsonl",
                completion_criteria=("Файл результатов готов",),
                allowed_scope="results/",
                worker_profile="pi-opencode-go-a",
                target_node="gcp",
                batch_profile="pi-opencode-go-a",
                batch_max_concurrency=32,
            ),
        ),
    )
    body = canonical_plan_body(draft, item_ids)
    reloaded = _plan_from_revision_body(body)
    assert reloaded.items[0].worker_profile == "claude-a-opus-medium"
    assert reloaded.items[1].batch_profile == "pi-opencode-go-a"
    assert reloaded.items[1].batch_max_concurrency == 32


@pytest.mark.anyio
async def test_resolve_route_pins_honors_worker_override_and_remote_pi_fallback(
    tmp_path: Path,
) -> None:
    profiles = _profiles(tmp_path)
    projects = ProjectRegistry((), repository_root=tmp_path)
    registries = ConfigurationBundle(
        projects=projects,
        profiles=ProfileRegistry(profiles),
        topics=TopicRegistry((), projects=projects),
        sandboxes=SandboxRegistry(()),
        revision="rev-1",
    )
    settings = Settings(
        execution=ExecutionSettings(default_executor_profile_id="claude-a-opus-medium"),
    )
    session = AsyncMock()
    step = cast(
        Step,
        SimpleNamespace(
            step_type="execute_code", executor_profile_id=None, failure_category=None, payload={}
        ),
    )
    task = cast(Task, SimpleNamespace(project_id=None, task_type="code"))
    req_caps = frozenset(
        {Capability.REPOSITORY_READ, Capability.FILESYSTEM_WRITE, Capability.CODE_EDIT}
    )

    run_override = cast(
        Run,
        SimpleNamespace(
            selected_route={
                "step_override": {"worker_profile": "agy-a-neon", "target_node": "local"}
            },
            budget_mode=BudgetMode.BALANCED.value,
            workflow_type="standard",
        ),
    )
    pins = await _resolve_route_pins(
        session,
        settings=settings,
        registries=registries,
        profiles=profiles,
        step=step,
        run=run_override,
        task=task,
        required=req_caps,
        project_caps=None,
        role=ProviderRole.EXECUTOR,
        routing_task_type="code",
        attempt=1,
        estimated_input=1000,
        requested_output=1000,
        states={},
    )
    assert isinstance(pins, _RoutePinResolution)
    assert pins.trusted_profile_id == "agy-a-neon"
    assert pins.pin_family_ids == frozenset({"agy-a-neon"})

    run_remote = cast(
        Run,
        SimpleNamespace(
            selected_route={"step_override": {"target_node": "gcp"}},
            budget_mode=BudgetMode.BALANCED.value,
            workflow_type="standard",
        ),
    )
    pins_remote = await _resolve_route_pins(
        session,
        settings=settings,
        registries=registries,
        profiles=profiles,
        step=step,
        run=run_remote,
        task=task,
        required=req_caps,
        project_caps=None,
        role=ProviderRole.EXECUTOR,
        routing_task_type="code",
        attempt=1,
        estimated_input=1000,
        requested_output=1000,
        states={},
    )
    assert isinstance(pins_remote, _RoutePinResolution)
    assert pins_remote.trusted_profile_id == "pi-opencode-go-a"
    assert pins_remote.pin_family_ids == frozenset({"pi-opencode-go-a"})


@pytest.mark.anyio
async def test_claim_routed_step_skips_non_matching_target_node(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    profiles = _profiles(tmp_path)
    projects = ProjectRegistry((), repository_root=tmp_path)
    registries = ConfigurationBundle(
        projects=projects,
        profiles=ProfileRegistry(profiles),
        topics=TopicRegistry((), projects=projects),
        sandboxes=SandboxRegistry(()),
        revision="rev-1",
    )
    settings = Settings()
    step = SimpleNamespace(
        id=uuid.uuid4(),
        step_type="execute_code",
        queue_class=QueueClass.LIGHT,
        status=StepStatus.QUEUED,
        executor_profile_id=None,
        required_capabilities=[Capability.PROJECT_SHELL.value],
        payload={},
    )
    run = SimpleNamespace(
        id=uuid.uuid4(),
        selected_route={"step_override": {"target_node": "gcp"}},
    )
    task = SimpleNamespace(id=uuid.uuid4(), project_id=None, task_type="code")

    monkeypatch.setattr(
        "vuzol.providers.routing._queued_routed_candidates",
        AsyncMock(return_value=[(step, run, task)]),
    )
    capacity_mock = AsyncMock(return_value=False)
    monkeypatch.setattr("vuzol.providers.routing._is_class_capacity_exhausted", capacity_mock)

    session = AsyncMock()
    claimed = await claim_routed_step(
        session,
        settings=settings,
        registries=registries,
        owner="local:provider",
        lease_seconds=60,
        candidate_limit=10,
        step_types=frozenset({"execute_code"}),
        node_id="local",
    )
    assert claimed is None
    capacity_mock.assert_not_awaited()
