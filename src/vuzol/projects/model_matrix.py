"""Authorized project role assignments, pinned by complete profile revision."""

import logging
from typing import Any

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.config.models import LaunchMode, NetworkPolicy, ProviderProfileConfig, ProviderRole
from vuzol.config.registries import ConfigurationBundle, ProfileRegistry, RegistryError
from vuzol.config.revision import assignment_matches, assignment_revision, content_revision
from vuzol.projects.executor_preference import (
    ExecutorPreferenceError,
    ExecutorPreferenceMode,
    ExecutorPreferenceView,
    ExecutorWorkerKey,
    ensure_preference_row,
)
from vuzol.providers.catalog import conversation_compatible, supported_profile

logger = logging.getLogger(__name__)

MATRIX_KEY = "project_model_assignments"
LEGACY_EXECUTOR_KEY = "project_executor_preference"
SLOT_ROLES = {
    "think": ProviderRole.EXECUTOR,
    "lead": ProviderRole.LEAD,
    "goal_reviewer": ProviderRole.REVIEWER,
    "planner_light": ProviderRole.PLANNER,
    "planner_strong": ProviderRole.PLANNER,
    "reviewer_light": ProviderRole.REVIEWER,
    "reviewer_strong": ProviderRole.REVIEWER,
    "executor": ProviderRole.EXECUTOR,
}
SLOT_LABELS = {
    "think": "Обсуждение",
    "lead": "Ведущий",
    "goal_reviewer": "Проверка цели",
    "planner_light": "Планировщик · light",
    "planner_strong": "Планировщик · strong",
    "reviewer_light": "Ревьювер · light",
    "reviewer_strong": "Ревьювер · strong",
    "executor": "Исполнитель",
}


class ModelAssignment(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    profile_id: str = Field(pattern=r"^[a-z][a-z0-9_-]{0,99}$")
    model: str = Field(min_length=1, pattern=r"^[^\x00-\x1f\x7f]+$")
    reasoning_effort: str | None = Field(
        default=None, pattern=r"^(none|low|medium|high|xhigh|max|ultra)$"
    )
    content_revision: str = Field(pattern=r"^[0-9a-f]{64}$")


def slot_for_role(role: ProviderRole, *, strong: bool) -> str | None:
    if role is ProviderRole.EXECUTOR:
        return "executor"
    if role in {ProviderRole.PLANNER, ProviderRole.REVIEWER}:
        return f"{role.value}_{'strong' if strong else 'light'}"
    return None


def eligible_profiles(
    registries: ConfigurationBundle, slot: str, *, project_id: str | None = None
) -> tuple[ProviderProfileConfig, ...]:
    """With a project, CLI profiles whose egress its network policy forbids are left out:
    choosing one used to fail only at launch (backlog 2026-10-24)."""
    if slot not in SLOT_ROLES:
        raise ExecutorPreferenceError("unknown model role")
    role = SLOT_ROLES[slot]
    allowed = None if project_id is None else _egress(registries.projects.get(project_id).network)
    return tuple(
        sorted(
            (
                profile
                for profile in registries.profiles.items()
                if profile.enabled
                and supported_profile(profile)
                and role in profile.roles
                and (role is not ProviderRole.EXECUTOR or profile.launch_mode is LaunchMode.CLI)
                and (slot != "think" or conversation_compatible(profile, role))
                and (
                    allowed is None
                    or profile.launch_mode is not LaunchMode.CLI
                    or _egress(profile.runtime_network) <= allowed
                )
            ),
            key=lambda profile: (profile.routing_priority, profile.id),
        )
    )


def _egress(policy: NetworkPolicy) -> frozenset[tuple[str, int]]:
    from vuzol.execution.egress import compile_proxy_allowlist

    return frozenset((t.hostname, t.port) for t in compile_proxy_allowlist(policy))


def assignment_snapshot(value: object) -> dict[str, Any]:
    """Validate and copy JSON so later preference edits cannot mutate a run."""
    if not isinstance(value, dict) or any(slot not in SLOT_ROLES for slot in value):
        raise ValueError("invalid project model snapshot")
    return {
        slot: ModelAssignment.model_validate(raw).model_dump(mode="json")
        for slot, raw in value.items()
    }


def pin_is_stale(assignment: ModelAssignment, profiles: ProfileRegistry) -> bool:
    """A saved pin whose profile was removed or disabled can no longer be used."""
    try:
        return not profiles.get(assignment.profile_id).enabled
    except RegistryError:
        return True


def live_assignments(assignments: dict[str, Any], profiles: ProfileRegistry) -> dict[str, Any]:
    """Drop saved pins naming a removed or disabled profile, so the role default applies.

    Only runtime resolution is lenient; choosing a profile in /model still validates it.
    """
    live: dict[str, Any] = {}
    for slot, raw in assignments.items():
        if pin_is_stale(ModelAssignment.model_validate(raw), profiles):
            logger.warning(
                "ignoring stale model pin: slot=%s profile=%s is missing or disabled",
                slot,
                raw.get("profile_id"),
            )
            continue
        live[slot] = raw
    return live


def pinned_assignment(snapshot: dict[str, Any], slot: str | None) -> ModelAssignment | None:
    if slot is None:
        return None
    if slot not in SLOT_ROLES:
        raise ValueError("unknown model role")
    if not isinstance(snapshot, dict):
        raise ValueError("invalid project model snapshot")
    assignments = assignment_snapshot(snapshot.get(MATRIX_KEY, {}))
    return ModelAssignment.model_validate(assignments[slot]) if slot in assignments else None


def assignment_profile(
    assignment: ModelAssignment,
    registries: ConfigurationBundle,
    slot: str,
) -> ProviderProfileConfig:
    profile = next(
        (
            profile
            for profile in eligible_profiles(registries, slot)
            if profile.id == assignment.profile_id
        ),
        None,
    )
    if profile is None:
        raise ExecutorPreferenceError("selected model profile is unavailable; send /model")
    if (
        not assignment_matches(profile, assignment.content_revision)
        or profile.model != assignment.model
        or profile.model_reasoning_effort != assignment.reasoning_effort
    ):
        raise ExecutorPreferenceError("selected model profile configuration changed; send /model")
    return profile


def legacy_executor_preference(snapshot: dict[str, Any]) -> ExecutorPreferenceView | None:
    """Read only the frozen compatibility choice for a pre-matrix executor pin."""
    raw = snapshot.get(LEGACY_EXECUTOR_KEY)
    if raw is None:
        return None
    if not isinstance(raw, dict):
        raise ValueError("invalid executor preference snapshot")
    return ExecutorPreferenceView(
        project_id=raw["project_id"],
        mode=ExecutorPreferenceMode(raw["mode"]),
        worker_key=ExecutorWorkerKey(raw["worker_key"]) if raw["worker_key"] else None,
        profile_id=raw.get("profile_id"),
        reasoning_effort=raw["reasoning_effort"],
        revision=raw["revision"],
    )


async def set_assignment(
    session: AsyncSession,
    *,
    project_id: str,
    slot: str,
    profile_id: str | None,
    expected_revision: int,
    user_id: int,
    registries: ConfigurationBundle,
) -> None:
    chosen = next(
        (
            profile
            for profile in eligible_profiles(registries, slot, project_id=project_id)
            if profile.id == profile_id
        ),
        None,
    )
    if profile_id is not None and chosen is None:
        raise ExecutorPreferenceError("selected model profile is unavailable; send /model")
    row = await ensure_preference_row(session, project_id)
    if row.revision != expected_revision:
        raise ExecutorPreferenceError("model options are stale; send /model again")
    assignments = assignment_snapshot(row.model_assignments or {})
    if chosen is None:
        assignments.pop(slot, None)
    else:
        assignments[slot] = ModelAssignment(
            profile_id=chosen.id,
            model=chosen.model,
            reasoning_effort=chosen.model_reasoning_effort,
            content_revision=assignment_revision(chosen),
        ).model_dump(mode="json")
    row.model_assignments = assignments
    if slot == "executor":
        # Clearing a matrix choice must not revive an older worker preference.
        row.mode = "auto"
        row.worker_key = None
        row.profile_id = None
        row.reasoning_effort = None
    row.revision += 1
    row.updated_by_user_id = user_id
    await session.flush()


async def set_global_assignment(
    session: AsyncSession,
    *,
    slot: str,
    profile_id: str | None,
    user_id: int,
    registries: ConfigurationBundle,
) -> tuple[int, int]:
    """Apply one slot choice to every enabled project; return (updated, skipped).

    Projects for which the profile is ineligible (e.g. network egress policy) are
    skipped rather than failing the whole change. ``None`` clears the pin everywhere.
    """
    if slot not in SLOT_LABELS:
        raise ExecutorPreferenceError("unknown model role")
    updated = skipped = 0
    for project in registries.projects.items():
        if not project.enabled:
            continue
        if profile_id is not None and not any(
            profile.id == profile_id
            for profile in eligible_profiles(registries, slot, project_id=project.id)
        ):
            skipped += 1
            continue
        row = await ensure_preference_row(session, project.id)
        await set_assignment(
            session,
            project_id=project.id,
            slot=slot,
            profile_id=profile_id,
            expected_revision=row.revision,
            user_id=user_id,
            registries=registries,
        )
        updated += 1
    if profile_id is not None and updated == 0:
        raise ExecutorPreferenceError("selected model profile is unavailable; send /model")
    return updated, skipped


async def upgrade_assignment_revisions(session: AsyncSession, profiles: ProfileRegistry) -> int:
    """Re-pin choices made with full profile revisions to assignment revisions.

    Only a pin that still matches its profile exactly is rewritten, so the owner's
    choice keeps its meaning; afterwards edits outside the assignment fields no longer
    invalidate it. Returns the number of rewritten pins.
    """
    from sqlalchemy import select

    from vuzol.storage.models import ProjectExecutorPreference

    rewritten = 0
    rows = await session.scalars(select(ProjectExecutorPreference).with_for_update())
    for row in rows:
        assignments = assignment_snapshot(row.model_assignments or {})
        changed = False
        for slot, raw in assignments.items():
            pin = ModelAssignment.model_validate(raw)
            try:
                profile = profiles.get(pin.profile_id)
            except RegistryError:
                continue
            revision = assignment_revision(profile)
            if (
                pin.content_revision != revision
                and pin.content_revision == content_revision(profile)
                and profile.model == pin.model
                and profile.model_reasoning_effort == pin.reasoning_effort
            ):
                assignments[slot] = pin.model_copy(
                    update={"content_revision": revision}
                ).model_dump(mode="json")
                changed = True
                rewritten += 1
        if changed:
            row.model_assignments = assignments
    await session.flush()
    return rewritten
