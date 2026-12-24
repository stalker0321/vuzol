"""Persisted profile snapshots and effective health observations."""

from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.config.models import ProviderProfileConfig
from vuzol.config.revision import content_revision
from vuzol.providers.domain import EffectiveProfileState, ProviderErrorCategory, QuotaState
from vuzol.providers.errors import ProviderFailure
from vuzol.providers.quota_cooldown import (
    DEFAULT_QUOTA_COOLDOWN,
    MAX_QUOTA_COOLDOWN,
    known_quota_reset,
)
from vuzol.storage.models import ProfileHealthObservation, ProviderProfile


async def synchronize_profiles(
    session: AsyncSession,
    profiles: tuple[ProviderProfileConfig, ...],
    *,
    configuration_revision: str,
) -> None:
    if not profiles:
        return
    for configured in profiles:
        metadata = configured.model_dump(mode="json", exclude={"credential_reference"})
        metadata["profile_revision"] = content_revision(configured)
        statement = (
            insert(ProviderProfile)
            .values(
                stable_id=configured.id,
                configuration_revision=configuration_revision,
                enabled=configured.enabled,
                metadata_json=metadata,
            )
            .on_conflict_do_update(
                index_elements=[ProviderProfile.stable_id],
                set_={
                    "configuration_revision": configuration_revision,
                    "enabled": configured.enabled,
                    "metadata": metadata,
                    "updated_at": func.now(),
                },
            )
        )
        await session.execute(statement)


async def effective_health(
    session: AsyncSession,
    profile: ProviderProfileConfig,
    *,
    configuration_revision: str,
    now: datetime | None = None,
) -> EffectiveProfileState:
    stored = await session.scalar(
        select(ProviderProfile).where(ProviderProfile.stable_id == profile.id)
    )
    if stored is None:
        return EffectiveProfileState(healthy=False)
    observation = await _latest_observation(session, stored, configuration_revision)
    if observation is None:
        return EffectiveProfileState()
    current = now or datetime.now(UTC)
    if observation.quota_state == QuotaState.EXHAUSTED.value:
        # A quota comes back. Rows written before exclusions had an end get the default one;
        # otherwise one refusal locked the profile out until the next configuration change.
        until = observation.unhealthy_until or observation.observed_at + DEFAULT_QUOTA_COOLDOWN
        if until <= current:
            return EffectiveProfileState()
        return EffectiveProfileState(
            healthy=False,
            quota_state=QuotaState.EXHAUSTED,
            unhealthy_until=until,
            rate_limit_until=observation.rate_limit_until,
        )
    unhealthy = not observation.healthy and (
        observation.unhealthy_until is None or observation.unhealthy_until > current
    )
    return EffectiveProfileState(
        healthy=not unhealthy,
        quota_state=QuotaState(observation.quota_state),
        unhealthy_until=observation.unhealthy_until,
        rate_limit_until=observation.rate_limit_until,
    )


async def _latest_observation(
    session: AsyncSession, stored: ProviderProfile, configuration_revision: str
) -> ProfileHealthObservation | None:
    observation: ProfileHealthObservation | None = await session.scalar(
        select(ProfileHealthObservation)
        .where(
            ProfileHealthObservation.profile_id == stored.id,
            ProfileHealthObservation.configuration_revision == configuration_revision,
        )
        .order_by(ProfileHealthObservation.observed_at.desc(), ProfileHealthObservation.id.desc())
        .limit(1)
    )
    return observation


async def _quota_exclusion(
    session: AsyncSession,
    stored: ProviderProfile,
    *,
    configuration_revision: str,
    failure: ProviderFailure,
    now: datetime,
) -> tuple[datetime, dict[str, object]]:
    """When to try the exhausted profile again, and the cooldown behind an unknown reset."""
    retry_at = failure.retry_at
    if retry_at is None and failure.retry_after_seconds:
        retry_at = now + timedelta(seconds=failure.retry_after_seconds)
    reset = await known_quota_reset(
        session, profile_ids=(stored.stable_id,), provider_retry_at=retry_at, now=now
    )
    if reset is not None:
        return reset, {}
    cooldown = DEFAULT_QUOTA_COOLDOWN
    previous = await _latest_observation(session, stored, configuration_revision)
    waited = previous.detail.get("quota_cooldown_seconds") if previous is not None else None
    if previous is not None and isinstance(waited, int | float):
        cooldown = timedelta(seconds=waited)
        # A parallel call refused during the same cooldown is not a new refusal.
        if previous.unhealthy_until is None or previous.unhealthy_until <= now:
            cooldown = min(cooldown * 2, MAX_QUOTA_COOLDOWN)
    return now + cooldown, {"quota_cooldown_seconds": cooldown.total_seconds()}


async def record_failure_observation(
    session: AsyncSession,
    profile: ProviderProfileConfig,
    *,
    configuration_revision: str,
    failure: ProviderFailure,
) -> None:
    stored = await session.scalar(
        select(ProviderProfile).where(ProviderProfile.stable_id == profile.id)
    )
    if stored is None:
        raise LookupError(f"profile snapshot is missing: {profile.id}")
    now = datetime.now(UTC)
    unhealthy_until = None
    rate_limit_until = None
    quota_state = QuotaState.UNKNOWN
    healthy = True
    detail: dict[str, object] = {"retryable": failure.retryable}
    if failure.category is ProviderErrorCategory.AUTHENTICATION:
        healthy = False
    elif failure.category is ProviderErrorCategory.QUOTA_EXHAUSTED:
        healthy = False
        quota_state = QuotaState.EXHAUSTED
        unhealthy_until, cooldown = await _quota_exclusion(
            session,
            stored,
            configuration_revision=configuration_revision,
            failure=failure,
            now=now,
        )
        detail.update(cooldown)
    elif failure.category is ProviderErrorCategory.RATE_LIMITED:
        delay = failure.retry_after_seconds if failure.retry_after_seconds is not None else 60.0
        rate_limit_until = now + timedelta(seconds=min(delay, 3_600.0))
    elif failure.category in {
        ProviderErrorCategory.TIMEOUT,
        ProviderErrorCategory.PROVIDER_UNAVAILABLE,
        ProviderErrorCategory.UNKNOWN,
    }:
        unhealthy_until = now + timedelta(seconds=30)
        healthy = False
    session.add(
        ProfileHealthObservation(
            profile_id=stored.id,
            configuration_revision=configuration_revision,
            healthy=healthy,
            category=failure.category.value,
            detail=detail,
            unhealthy_until=unhealthy_until,
            rate_limit_until=rate_limit_until,
            quota_state=quota_state.value,
            last_failure_at=func.now(),
        )
    )
    await session.flush()


async def record_success_observation(
    session: AsyncSession,
    profile: ProviderProfileConfig,
    *,
    configuration_revision: str,
) -> None:
    stored = await session.scalar(
        select(ProviderProfile).where(ProviderProfile.stable_id == profile.id)
    )
    if stored is None:
        raise LookupError(f"profile snapshot is missing: {profile.id}")
    session.add(
        ProfileHealthObservation(
            profile_id=stored.id,
            configuration_revision=configuration_revision,
            healthy=True,
            category=None,
            detail={},
            quota_state=QuotaState.UNKNOWN.value,
            last_success_at=func.now(),
        )
    )
    await session.flush()
