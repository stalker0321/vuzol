"""Telegram ``/stats``: one card with limits, outcomes and usage tabs.

The limits tab, weekly subscription spending day by day, is rendered here.
"""

# ruff: noqa: RUF001

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from itertools import pairwise
from typing import Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.config import RuntimeConfiguration
from vuzol.config.models import ProviderProfileConfig
from vuzol.providers.subscription_limits import (
    AMSTERDAM_TZ,
    SubscriptionLimitSnapshot,
    extract_weekly_usage,
    load_subscription_limits,
    short_unavailable_detail,
    subscription_inventory,
    usage_day_for,
)
from vuzol.storage.models import SubscriptionLimitSampleRow
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.domain import ControlUpdate, IngressResult, IngressStatus, MessageUpdate
from vuzol.telegram.model_command import PROJECT_MODEL_PICKER_ROLE
from vuzol.telegram.outcome_stats import format_outcomes_html, load_outcomes
from vuzol.telegram.projections import telegram_html
from vuzol.telegram.usage_stats import format_usage_html, load_usage

_DEFAULT_WINDOW_SECONDS = 7 * 86400
_HISTORY = timedelta(days=35)
_MESSAGE_LIMIT = 4000
_WEEKDAYS = ("Пн", "Вт", "Ср", "Чт", "Пт", "Сб", "Вс")
_MONTHS = ("янв", "фев", "мар", "апр", "мая", "июн", "июл", "авг", "сен", "окт", "ноя", "дек")
_HEADER = "📊 <b>Расход недельных лимитов</b>\n<i>(дни с 04:00 Amsterdam)</i>"

_DEFAULT_TAB = "limits"
_TABS = {
    "limits": "📊 Лимиты",
    "outcomes": "🎯 Эффективность",
    "usage": "⚡ Кэш и расход",
}


class WeeklySampleLike(Protocol):
    """One stored usage observation."""

    @property
    def observed_at(self) -> datetime: ...

    @property
    def weekly_used_percent(self) -> float: ...

    @property
    def weekly_reset_at(self) -> datetime | None: ...


@dataclass(frozen=True, slots=True)
class AccountWeeklyStats:
    days: tuple[tuple[date, float], ...]
    unattributed_percent: float
    # Spent in a longer (monthly) window before the first listed day.
    earlier_percent: float
    remaining_percent: float | None
    reset_at: datetime | None


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _is_reset(prev: WeeklySampleLike, curr: WeeklySampleLike) -> bool:
    if prev.weekly_reset_at is None:
        return False
    previous_reset = _utc(prev.weekly_reset_at)
    # Providers jitter the reset time by seconds; only a real jump counts.
    current_reset = curr.weekly_reset_at
    if current_reset is not None and _utc(current_reset) - previous_reset > timedelta(hours=6):
        return True
    return prev.weekly_used_percent - curr.weekly_used_percent >= 5.0 and _utc(
        curr.observed_at
    ) >= previous_reset - timedelta(minutes=5)


def compute_account_weekly_stats(
    samples: Sequence[WeeklySampleLike],
    *,
    current_used: float | None,
    current_reset_at: datetime | None,
    window_seconds: int | None,
    now: datetime,
) -> AccountWeeklyStats:
    """Split the current cycle's usage into Amsterdam usage days."""

    now = _utc(now)
    reset_at = None if current_reset_at is None else _utc(current_reset_at)
    ordered = sorted(samples, key=lambda sample: _utc(sample.observed_at))
    if reset_at is not None and reset_at <= now:
        # The stored reading belongs to a cycle that has already ended.
        ordered = [sample for sample in ordered if _utc(sample.observed_at) >= reset_at]
        raw_start = max(reset_at, now - timedelta(days=7))
        display_start = raw_start
        reset_at, current_used = None, None
    elif reset_at is not None:
        raw_start = reset_at - timedelta(seconds=window_seconds or _DEFAULT_WINDOW_SECONDS)
        display_start = raw_start
        if reset_at - now > timedelta(days=8):
            display_start = max(raw_start, now - timedelta(days=7))
    else:
        raw_start = now - timedelta(days=7)
        display_start = raw_start

    cycle = [s for s in ordered if _utc(s.observed_at) >= raw_start - timedelta(minutes=5)]
    for index in range(len(cycle) - 1, 0, -1):
        if _is_reset(cycle[index - 1], cycle[index]):
            cycle = cycle[index:]
            break

    daily: dict[date, float] = {}

    def spend(moment: datetime, percent: float) -> None:
        if percent > 0:
            day = usage_day_for(moment)
            daily[day] = daily.get(day, 0.0) + percent

    unattributed = 0.0
    if cycle:
        first = cycle[0]
        if _utc(first.observed_at) <= raw_start + timedelta(minutes=30):
            spend(first.observed_at, first.weekly_used_percent)
        else:
            unattributed = first.weekly_used_percent
        for prev, curr in pairwise(cycle):
            spend(curr.observed_at, curr.weekly_used_percent - prev.weekly_used_percent)
        if current_used is not None:
            spend(now, current_used - cycle[-1].weekly_used_percent)
    elif current_used is not None:
        unattributed = current_used

    first_day = usage_day_for(display_start)
    span = (usage_day_for(now) - first_day).days
    days = tuple(
        (day, daily.get(day, 0.0))
        for day in (first_day + timedelta(days=offset) for offset in range(span + 1))
    )
    return AccountWeeklyStats(
        days=days,
        unattributed_percent=unattributed,
        earlier_percent=sum(value for day, value in daily.items() if day < first_day),
        remaining_percent=None if current_used is None else max(0.0, 100.0 - current_used),
        reset_at=reset_at,
    )


def _percent(value: float) -> str:
    return f"{value:.1f}".removesuffix(".0") + "%"


def _day_label(day: date) -> str:
    return f"{_WEEKDAYS[day.weekday()]} {day.day} {_MONTHS[day.month - 1]}"


def _reset_label(when: datetime) -> str:
    local = _utc(when).astimezone(AMSTERDAM_TZ)
    return f"{local.day} {_MONTHS[local.month - 1]} {local:%H:%M}"


def _account_block(
    snap: SubscriptionLimitSnapshot,
    samples: Sequence[WeeklySampleLike],
    *,
    now: datetime,
) -> str:
    company = "OpenAI / Codex" if snap.plan and snap.plan.service == "codex" else snap.company
    plan_label = snap.plan.label if snap.plan else "тариф неизвестен"
    lines = [
        f"<b>{telegram_html(company)} · {telegram_html(plan_label)}</b> · "
        f"<code>{telegram_html(snap.profile_id)}</code>"
    ]
    usage = extract_weekly_usage(snap)
    if usage is None and not samples:
        reason = (
            "недельный лимит не сообщается" if snap.ok else short_unavailable_detail(snap.detail)
        )
        lines.append(f"  ⚠️ {telegram_html(reason)}")
        return "\n".join(lines)
    if usage is not None:
        current_used, reset_at = usage
    else:
        latest = max(samples, key=lambda sample: _utc(sample.observed_at))
        current_used, reset_at = None, latest.weekly_reset_at
    stats = compute_account_weekly_stats(
        samples,
        current_used=current_used,
        current_reset_at=reset_at,
        window_seconds=snap.weekly.window_seconds,
        now=now,
    )
    summary = (
        "остаток неизвестен"
        if stats.remaining_percent is None
        else f"остаток {_percent(stats.remaining_percent)}"
    )
    if stats.reset_at is not None:
        summary += f" · сброс {_reset_label(stats.reset_at)}"
    lines.append(f"  {summary}")
    if stats.unattributed_percent > 0:
        lines.append(f"  До начала сбора: {_percent(stats.unattributed_percent)}")
    if stats.earlier_percent > 0:
        lines.append(f"  Раньше в этом окне: {_percent(stats.earlier_percent)}")
    for day, used in stats.days:
        sign = "+" if used >= 0.05 else ""
        lines.append(f"  {_day_label(day)}: {sign}{_percent(used)}")
    return "\n".join(lines)


def format_stats_html(
    snapshots: Sequence[SubscriptionLimitSnapshot],
    samples_by_account: dict[str, list[WeeklySampleLike]],
    *,
    now: datetime,
) -> str:
    """Render one card; accounts that do not fit are counted, never cut mid-tag."""

    if not snapshots:
        return f"{_HEADER}\n\nНет подключённых профилей подписки."
    text = _HEADER
    # Room for the closing note about omitted accounts.
    limit = _MESSAGE_LIMIT - 60
    for index, snap in enumerate(snapshots):
        block = _account_block(snap, samples_by_account.get(snap.profile_id, []), now=now)
        if len(text) + len(block) + 2 > limit:
            return f"{text}\n\n… не поместилось аккаунтов: {len(snapshots) - index}"
        text = f"{text}\n\n{block}"
    return text


async def _limits_tab(
    session: AsyncSession,
    profiles: Sequence[ProviderProfileConfig],
    *,
    now: datetime,
) -> str:
    snapshots = subscription_inventory(
        profiles, await load_subscription_limits(session), now=now, max_age=None
    )
    rows = await session.scalars(
        select(SubscriptionLimitSampleRow)
        .where(SubscriptionLimitSampleRow.observed_at >= now - _HISTORY)
        .order_by(SubscriptionLimitSampleRow.observed_at, SubscriptionLimitSampleRow.id)
    )
    # Inventory rows are keyed by account; samples are stored per profile.
    accounts = {profile.id: profile.account_id or profile.id for profile in profiles}
    samples: dict[str, list[WeeklySampleLike]] = {}
    for row in rows:
        account = accounts.get(row.profile_id)
        if account is not None:
            samples.setdefault(account, []).append(row)
    return format_stats_html(snapshots, samples, now=now)


def stats_buttons(tab: str) -> tuple[tuple[tuple[str, str], ...], ...]:
    """The tabs with the open one marked, then refresh and close."""
    return (
        tuple(
            (f"• {label}" if name == tab else label, f"v3:st:t:{name}")
            for name, label in _TABS.items()
        ),
        (("🔄 Обновить", f"v3:st:t:{tab}"), ("❌", "v3:st:close")),
    )


async def _card_payload(
    session: AsyncSession,
    runtime: RuntimeConfiguration,
    tab: str,
    *,
    chat_id: int,
    thread_id: int,
    message_id: int | None,
) -> dict[str, object]:
    """One tab as a delivery payload; with ``message_id`` it edits that card."""
    now = datetime.now(UTC)
    if tab == "outcomes":
        names = {
            project.id: project.display_name for project in runtime.registries.projects.items()
        }
        html = format_outcomes_html(
            await load_outcomes(session, project_names=names, now=now), limit=_MESSAGE_LIMIT
        )
    elif tab == "usage":
        html = format_usage_html(await load_usage(session, now=now), limit=_MESSAGE_LIMIT)
    else:
        html = await _limits_tab(session, tuple(runtime.registries.profiles.items()), now=now)
    return {
        # The model picker role is the existing send-or-edit card with buttons.
        "role": PROJECT_MODEL_PICKER_ROLE,
        "chat_id": chat_id,
        "message_thread_id": thread_id,
        "message_id": message_id,
        "html": html,
        "callback_buttons": stats_buttons(tab),
    }


async def handle_stats_command(
    runtime: RuntimeConfiguration,
    session_factory: async_sessionmaker[AsyncSession],
    update: MessageUpdate,
) -> IngressResult:
    """Send the card with its first tab and delete the command."""

    async with UnitOfWork(session_factory) as uow:
        inbox_id, created = await uow.inbox.receive_once(
            source="telegram",
            consumer=f"bot:{update.bot_id}",
            external_event_id=str(update.update_id),
            payload_hash=hashlib.sha256(
                update.model_dump_json(exclude_none=False).encode()
            ).hexdigest(),
        )
        if not created:
            return IngressResult(status=IngressStatus.DUPLICATE)
        assert uow.session is not None
        await uow.outbox.enqueue(
            destination="telegram",
            operation_type="send_message",
            entity_type="telegram_inbox",
            entity_id=inbox_id,
            idempotency_key=f"telegram:stats_card:{inbox_id}",
            payload=await _card_payload(
                uow.session,
                runtime,
                _DEFAULT_TAB,
                chat_id=update.chat_id,
                thread_id=update.message_thread_id,
                message_id=None,
            ),
        )
        await uow.outbox.enqueue(
            destination="telegram",
            operation_type="delete_message",
            entity_type="telegram_inbox",
            entity_id=inbox_id,
            idempotency_key=f"telegram:delete_command:{update.chat_id}:{update.message_id}",
            payload={
                "role": "user_command_delete",
                "chat_id": update.chat_id,
                "message_thread_id": update.message_thread_id,
                "message_id": update.message_id,
            },
        )
        await uow.inbox.mark_processed(inbox_id, entity_type="telegram_command", entity_id=inbox_id)
    return IngressResult(status=IngressStatus.HANDLED)


async def apply_stats_tab(
    runtime: RuntimeConfiguration,
    session_factory: async_sessionmaker[AsyncSession],
    update: ControlUpdate,
) -> IngressResult:
    """Show a tab, or refresh it, in the pressed card. The caller has authorized the press."""

    assert update.message_thread_id is not None and update.message_id is not None
    assert update.stats_tab is not None
    async with UnitOfWork(session_factory) as uow:
        inbox_id, created = await uow.inbox.receive_once(
            source="telegram_callback",
            consumer=f"bot:{update.bot_id}",
            external_event_id=str(update.update_id),
            payload_hash=hashlib.sha256(update.model_dump_json().encode()).hexdigest(),
        )
        if not created:
            return IngressResult(status=IngressStatus.DUPLICATE)
        assert uow.session is not None
        await uow.outbox.enqueue(
            destination="telegram",
            operation_type="send_message",
            entity_type="telegram_inbox",
            entity_id=inbox_id,
            idempotency_key=f"telegram:stats_tab:{update.callback_query_id}",
            payload=await _card_payload(
                uow.session,
                runtime,
                update.stats_tab,
                chat_id=update.chat_id,
                thread_id=update.message_thread_id,
                message_id=update.message_id,
            ),
        )
        await uow.inbox.mark_processed(inbox_id, entity_type="telegram_command", entity_id=inbox_id)
    return IngressResult(status=IngressStatus.HANDLED, reason="stats_shown")


async def apply_stats_close(
    session_factory: async_sessionmaker[AsyncSession],
    update: ControlUpdate,
) -> IngressResult:
    """Delete the stats card. The caller has authorized the user and the topic."""

    assert update.message_thread_id is not None and update.message_id is not None
    async with UnitOfWork(session_factory) as uow:
        inbox_id, created = await uow.inbox.receive_once(
            source="telegram_callback",
            consumer=f"bot:{update.bot_id}",
            external_event_id=str(update.update_id),
            payload_hash=hashlib.sha256(update.model_dump_json().encode()).hexdigest(),
        )
        if not created:
            return IngressResult(status=IngressStatus.DUPLICATE)
        await uow.outbox.enqueue(
            destination="telegram",
            operation_type="delete_message",
            entity_type="telegram_inbox",
            entity_id=inbox_id,
            idempotency_key=f"telegram:stats_close:{update.callback_query_id}",
            payload={
                "role": "user_command_delete",
                "chat_id": update.chat_id,
                "message_thread_id": update.message_thread_id,
                "message_id": update.message_id,
            },
        )
        await uow.inbox.mark_processed(inbox_id, entity_type="telegram_command", entity_id=inbox_id)
    return IngressResult(status=IngressStatus.HANDLED, reason="stats_closed")
