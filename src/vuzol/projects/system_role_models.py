"""Owner-chosen profiles of the installation-wide personal roles.

The assistant, the inbox and the news monitor belong to no project, so their choice lives in
one row per role. Workers read it on every model call: a change needs no restart.
"""

import logging

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.config.models import LaunchMode, ProviderProfileConfig, ProviderRole
from vuzol.config.registries import ConfigurationBundle, RegistryError
from vuzol.config.revision import assignment_matches, assignment_revision
from vuzol.config.settings import Settings
from vuzol.projects.executor_preference import ExecutorPreferenceError
from vuzol.providers.catalog import conversation_compatible, supported_profile
from vuzol.storage.models import SystemRoleModelOverride

logger = logging.getLogger(__name__)

SYSTEM_ROLE_LABELS = {
    "assistant": "Ассистент",
    "inbox": "Инбокс",
    "monitor": "Монитор",
}
# The executor's relay carries text only, and the inbox reads photos.
_API_ONLY_ROLES = frozenset({"inbox"})


def default_system_role_profile(settings: Settings, role_key: str) -> str | None:
    """The profile the installation configures for a personal role."""
    if role_key == "assistant":
        return settings.assistant.profile_id
    if role_key == "inbox":
        return settings.inbox.profile_id
    if role_key == "monitor":
        return settings.monitor.profile_ids[0] if settings.monitor.profile_ids else None
    raise ExecutorPreferenceError("unknown model role")


def _serves(profile: ProviderProfileConfig, role_key: str) -> bool:
    """Whether the personal workers can call this profile (see ``build_model_chain``)."""
    if not profile.enabled or not supported_profile(profile):
        return False
    if profile.launch_mode is LaunchMode.CLI:
        # The executor answers it as a read-only conversation in its sandbox.
        return role_key not in _API_ONLY_ROLES and any(
            conversation_compatible(profile, role)
            for role in (ProviderRole.LEAD, ProviderRole.EXECUTOR)
        )
    return (
        profile.credential_reference is not None and ProviderRole.TRANSCRIBER not in profile.roles
    )


def eligible_system_role_profiles(
    registries: ConfigurationBundle, role_key: str
) -> tuple[ProviderProfileConfig, ...]:
    """Enabled profiles the owner may choose for a personal role."""
    if role_key not in SYSTEM_ROLE_LABELS:
        raise ExecutorPreferenceError("unknown model role")
    return tuple(
        sorted(
            (profile for profile in registries.profiles.items() if _serves(profile, role_key)),
            key=lambda profile: (profile.routing_priority, profile.id),
        )
    )


def override_profile(
    row: SystemRoleModelOverride, registries: ConfigurationBundle
) -> ProviderProfileConfig | None:
    """The chosen profile while it still means what the owner chose, else ``None``."""
    try:
        profile = registries.profiles.get(row.profile_id)
    except (RegistryError, LookupError):
        return None
    if not _serves(profile, row.role_key) or not assignment_matches(profile, row.content_revision):
        return None
    return profile


async def get_system_role_overrides(
    session: AsyncSession,
) -> dict[str, SystemRoleModelOverride]:
    """Every saved choice by role, including the ones that went stale."""
    rows = await session.scalars(select(SystemRoleModelOverride))
    return {row.role_key: row for row in rows}


async def set_system_role_override(
    session: AsyncSession,
    *,
    role_key: str,
    profile_id: str | None,
    user_id: int,
    registries: ConfigurationBundle,
) -> None:
    """Save the owner's choice for a personal role; ``None`` returns it to the default."""
    if role_key not in SYSTEM_ROLE_LABELS:
        raise ExecutorPreferenceError("unknown model role")
    chosen = next(
        (
            profile
            for profile in eligible_system_role_profiles(registries, role_key)
            if profile.id == profile_id
        ),
        None,
    )
    if profile_id is not None and chosen is None:
        raise ExecutorPreferenceError("selected model profile is unavailable; send /model")
    row = await session.get(SystemRoleModelOverride, role_key, with_for_update=True)
    if chosen is None:
        if row is not None:
            await session.delete(row)
    else:
        if row is None:
            row = SystemRoleModelOverride(role_key=role_key)
            session.add(row)
        row.profile_id = chosen.id
        row.model = chosen.model
        row.content_revision = assignment_revision(chosen)
        row.updated_by = user_id
    await session.flush()


async def resolve_system_role_profile(
    session: AsyncSession,
    role_key: str,
    *,
    default_profile_id: str,
    registries: ConfigurationBundle,
) -> str:
    """The profile a personal role uses now: the owner's valid choice, else the default."""
    row = await session.get(SystemRoleModelOverride, role_key)
    if row is None:
        return default_profile_id
    profile = override_profile(row, registries)
    if profile is None:
        logger.warning(
            "ignoring stale model override: role=%s profile=%s is changed or unavailable",
            role_key,
            row.profile_id,
        )
        return default_profile_id
    return profile.id
