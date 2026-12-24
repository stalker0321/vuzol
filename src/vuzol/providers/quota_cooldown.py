"""When an exhausted provider quota is worth trying again."""

from datetime import UTC, datetime, timedelta

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.storage.models import SubscriptionLimitSnapshotRow

# Without a reset time from the provider or the limits collector, try again after this long.
DEFAULT_QUOTA_COOLDOWN = timedelta(minutes=30)
# Each repeated refusal without a known reset doubles the cooldown up to this bound.
MAX_QUOTA_COOLDOWN = timedelta(hours=4)
_RESET_MARGIN = timedelta(seconds=60)


def _account_prefix(profile_id: str) -> str | None:
    parts = profile_id.split("-")
    if len(parts) >= 2 and parts[0] and parts[1]:
        return f"{parts[0]}-{parts[1]}-"
    return None


async def known_quota_reset(
    session: AsyncSession,
    *,
    profile_ids: tuple[str, ...],
    provider_retry_at: datetime | None = None,
    now: datetime | None = None,
) -> datetime | None:
    """The provider's own reset time, else the collected subscription window, else nothing."""
    now = now or datetime.now(UTC)
    if provider_retry_at is not None and provider_retry_at > now:
        return provider_retry_at + _RESET_MARGIN
    if not profile_ids:
        return None
    prefixes = [p for pid in profile_ids if (p := _account_prefix(pid)) is not None]
    five_hour_resets: list[datetime] = []
    weekly_resets: list[datetime] = []
    for row in await session.scalars(select(SubscriptionLimitSnapshotRow)):
        if row.profile_id not in profile_ids and not any(
            row.profile_id.startswith(prefix) for prefix in prefixes
        ):
            continue
        if row.five_hour_reset_at is not None and row.five_hour_reset_at > now:
            five_hour_resets.append(row.five_hour_reset_at)
        if row.weekly_reset_at is not None and row.weekly_reset_at > now:
            weekly_resets.append(row.weekly_reset_at)
    resets = five_hour_resets or weekly_resets
    return min(resets) + _RESET_MARGIN if resets else None
