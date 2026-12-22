"""Best-effort subscription limit snapshots for Codex and Grok profiles.

Codex ChatGPT Plus/Pro limits come from the ChatGPT usage endpoint using the
profile's isolated ``auth.json``. Grok Super limits come from the Grok billing
endpoint when reachable, otherwise the latest local ``billing: fetched credits
config`` log line under the profile state directory.

Network and filesystem failures are non-fatal: the dashboard still renders and
marks the profile as unavailable.
"""
# ruff: noqa: RUF001

from __future__ import annotations

import asyncio
import base64
import html
import json
import os
import re
import subprocess
import urllib.error
import urllib.request
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Final, Literal
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.config.models import LaunchMode, ProviderProfileConfig
from vuzol.config.settings import OpenCodeSnapshotBinding
from vuzol.providers.grok_limit_snapshot import (
    CODE_BINDING_MISMATCH,
    CODE_SNAPSHOT_INVALID,
    CODE_SNAPSHOT_STALE,
    CODE_SNAPSHOT_UNBOUND,
    CODE_SNAPSHOT_UNREADABLE,
    DEFAULT_MAX_AGE,
    GrokLimitEntry,
    load_grok_limit_entry,
)
from vuzol.providers.opencode_usage import GoUsage
from vuzol.providers.quota import QuotaWindow
from vuzol.providers.stream_cli import (
    _events,
    claude_rate_limit_snapshot_path,
    extract_claude_rate_limits,
    record_claude_rate_limits,
)
from vuzol.providers.subscription_plan import SubscriptionPlan, reported_plan
from vuzol.storage.models import SubscriptionLimitSampleRow, SubscriptionLimitSnapshotRow

# Outbox destination claimed by the executor (provider-state ACL for auth/logs).
SUBSCRIPTION_LIMITS_DESTINATION = "subscription_limits"
_GO_USAGE_SOURCES = ("opencode_go_usage_v1", "opencode_go_oauth_v1")
_ACCOUNT_UNUSABLE_DETAILS = frozenset(
    {
        "go_entitlement_missing",
        "auth_expired",
        "reauth_required",
        "auth_invalid",
        "usage_permission_denied",
    }
)

CODEX_USAGE_URL = "https://chatgpt.com/backend-api/wham/usage"
GROK_BILLING_URLS = (
    "https://grok.com/billing?format=credits",
    "https://grok.x.ai/billing?format=credits",
)
_FIVE_HOUR_SECONDS = 5 * 3600
_WEEKLY_SECONDS = 7 * 24 * 3600
_FETCH_TIMEOUT_SECONDS = 4.0
_SUBJECT_SCAN_CHUNK_BYTES = 64 * 1024
_SUBJECT_SCAN_MAX_BYTES = 64 * 1024 * 1024

# The owner's usage day starts at 04:00 local time, not at midnight.
AMSTERDAM_TZ = ZoneInfo("Europe/Amsterdam")
USAGE_DAY_START_HOUR = 4
_SAMPLE_RETENTION = timedelta(days=35)

# API-level Grok source mode (settings wiring is a later slice; default preserves legacy).
GrokLimitSource = Literal["legacy", "snapshot_required"]
GROK_LIMIT_SOURCE_LEGACY: Final = "legacy"
GROK_LIMIT_SOURCE_SNAPSHOT_REQUIRED: Final = "snapshot_required"
CODE_LIMITS_SOURCE_UNKNOWN: Final = "limits_source_unknown"
_SAFE_UNAVAILABLE_DETAILS: Final = {
    "state_directory missing": "Профиль не настроен на сервере.",
    "auth.json unreadable": "Авторизация недоступна сборщику: проверьте путь, доступ и формат.",
    "usage endpoint failed": "Провайдер не ответил. Повторите /update позже.",
    "billing unavailable": "Провайдер не отдаёт данные лимитов.",
    "billing shape unknown": "Формат ответа провайдера изменился.",
    CODE_SNAPSHOT_UNREADABLE: "Снимок лимитов не читается.",
    CODE_SNAPSHOT_INVALID: "Снимок лимитов повреждён.",
    CODE_SNAPSHOT_STALE: "Данные устарели. Повторите /update.",
    CODE_SNAPSHOT_UNBOUND: "Профиль не найден в снимке лимитов.",
    CODE_BINDING_MISMATCH: "Привязка профиля не совпадает.",
    CODE_LIMITS_SOURCE_UNKNOWN: "Источник лимитов настроен неверно.",
    "limits_not_collected": "Остаток неизвестен: данные ещё не получены.",
    "collector_not_supported": "Остаток неизвестен: для этого провайдера сборщик не подключён.",
    "limits_stale": "Остаток неизвестен: данные старше 15 минут. Повторите /update.",
    "billing timestamp unknown": "Остаток неизвестен: у записи провайдера нет времени измерения.",
    "auth_unreadable": "Авторизация недоступна сборщику. Нужна проверка доступа оператора.",
    "auth_permissions": "Небезопасные права файла авторизации.",
    "auth_invalid": "Файл авторизации повреждён или не поддерживается.",
    "auth_method_unsupported": "Этот способ авторизации не поддерживается сборщиком Go.",
    "auth_expired": (
        "OAuth истёк. Обновление — через OpenCode CLI; сборщик сам токены не обновляет."
    ),
    "auth_identity_mismatch": (
        "OAuth account/org не совпадает с привязкой. Оператору нужно проверить настройку."
    ),
    "auth_issuer_mismatch": "OAuth выдан другим сервером. Запрос с этим токеном не отправлен.",
    "auth_store_unsupported": "Версия OAuth-хранилища не соответствует настройке.",
    "auth_store_migrated": (
        "OpenCode мигрировал хранилище. Нужна явная привязка к новой записи OAuth."
    ),
    "auth_store_busy": "OAuth-хранилище занято. Сборщик повторит чтение на следующем обновлении.",
    "auth_store_changed": "OAuth изменился во время чтения. Повтор — на следующем обновлении.",
    "auth_refresh_busy": "OpenCode занят; обновление авторизации ожидает завершения CLI.",
    "auth_refresh_failed": "OpenCode не обновил авторизацию. Нужна проверка входа.",
    "auth_refresh_scope_invalid": "В хранилище несколько аккаунтов. Автообновление остановлено.",
    "auth_cli_version_changed": "Версия OpenCode изменилась. Нужна проверка автообновления.",
    "auth_refresh_owner_changed": "Настройка владельца OAuth изменилась. Нужна проверка.",
    "reauth_required": "Авторизация отклонена. Требуется повторный вход владельца.",
    "go_entitlement_missing": "Сервер не подтвердил подписку Go для этого подключения.",
    "usage_permission_denied": "Нет доступа к usage; наличие подписки не установлено.",
    "usage_rate_limited": "Сборщик получил HTTP 429; повтор после ожидания провайдера.",
    "usage_timeout": "Время чтения лимитов истекло.",
    "usage_unavailable": "Сервис лимитов временно недоступен.",
    "usage_schema_invalid": "Формат usage изменился; остаток неизвестен.",
    "usage_oversized": "Ответ usage превышает безопасный размер.",
    "usage_clock_skew": "Время ответа usage некорректно; остаток неизвестен.",
    "usage_stale": "Ответ usage устарел; остаток неизвестен.",
    "usage_redirect_denied": "Перенаправление usage отклонено; секрет не пересылался.",
    "cli_not_logged_in": "Аккаунт не авторизован в CLI. Нужен вход владельца.",
    "sandbox_image_missing": "Образ sandbox не настроен для проверки лимитов CLI.",
}


_SHORT_UNAVAILABLE_FALLBACK: Final = "нет данных лимитов"
_SHORT_UNAVAILABLE_DETAILS: Final = {
    "state_directory missing": "профиль не настроен",
    "auth.json unreadable": "нет доступа к логину",
    "usage endpoint failed": "провайдер не ответил",
    "billing unavailable": "лимиты недоступны",
    "billing shape unknown": "формат ответа изменился",
    CODE_SNAPSHOT_UNREADABLE: "снимок не читается",
    CODE_SNAPSHOT_INVALID: "снимок повреждён",
    CODE_SNAPSHOT_STALE: "данные устарели",
    CODE_SNAPSHOT_UNBOUND: "нет профиля в снимке",
    CODE_BINDING_MISMATCH: "привязка не совпадает",
    CODE_LIMITS_SOURCE_UNKNOWN: "неверный источник лимитов",
    "limits_not_collected": "данные ещё не получены",
    "collector_not_supported": "нет сборщика лимитов",
    "limits_stale": "данные устарели",
    "billing timestamp unknown": "нет времени замера",
    "auth_unreadable": "нет доступа к логину",
    "auth_permissions": "небезопасные права логина",
    "auth_invalid": "логин повреждён",
    "auth_method_unsupported": "способ входа не поддерживается",
    "auth_expired": "авторизация истекла",
    "auth_identity_mismatch": "аккаунт не совпадает с привязкой",
    "auth_issuer_mismatch": "неверный сервер авторизации",
    "auth_store_unsupported": "хранилище входа не поддерживается",
    "auth_store_migrated": "хранилище входа изменилось",
    "auth_store_busy": "хранилище входа занято",
    "auth_store_changed": "логин изменился при чтении",
    "auth_refresh_busy": "обновление входа ожидает CLI",
    "auth_refresh_failed": "не удалось обновить вход",
    "auth_refresh_scope_invalid": "неоднозначный аккаунт входа",
    "auth_cli_version_changed": "версия OpenCode изменилась",
    "auth_refresh_owner_changed": "владелец входа изменился",
    "reauth_required": "нужен повторный вход",
    "go_entitlement_missing": "подписка Go не подтверждена",
    "usage_permission_denied": "нет доступа к лимитам",
    "usage_rate_limited": "слишком частые запросы лимитов",
    "usage_timeout": "время запроса истекло",
    "usage_unavailable": "сервис лимитов недоступен",
    "usage_schema_invalid": "формат лимитов изменился",
    "cli_not_logged_in": "нужен вход в CLI",
    "sandbox_image_missing": "нет образа sandbox",
    "usage_oversized": "ответ лимитов слишком большой",
    "usage_clock_skew": "неверное время ответа",
    "usage_stale": "данные устарели",
    "usage_redirect_denied": "перенаправление отклонено",
}


@dataclass(frozen=True, slots=True)
class LimitWindow:
    remaining_percent: int | None
    reset_at: datetime | None
    window_seconds: int | None = None
    available: bool = True
    detail: str = ""


@dataclass(frozen=True, slots=True)
class SubscriptionLimitSnapshot:
    profile_id: str
    company: str
    plan_label: str
    five_hour: LimitWindow
    weekly: LimitWindow
    observed_at: datetime | None
    ok: bool
    detail: str = ""
    windows: tuple[QuotaWindow, ...] = ()
    attempted_at: datetime | None = None
    source: str = ""
    quota_scope_id: str | None = None
    use_balance: bool | None = None
    plan: SubscriptionPlan | None = None

    def fingerprint(self, *, now: datetime | None = None) -> str:
        """Visible content identity; observation/attempt timestamps are not content."""
        return "\n".join(
            format_subscription_limits_html(
                (self,), html_escape=lambda value: html.escape(str(value)), now=now
            )
        )


def subscription_account_unusable(row: SubscriptionLimitSnapshotRow, *, now: datetime) -> bool:
    """Fresh account failures or exhausted windows justify account substitution."""
    if row.observed_at is None or not now - timedelta(hours=2) <= row.observed_at <= now:
        return False
    if not row.ok:
        return row.detail in _ACCOUNT_UNUSABLE_DETAILS
    if any(
        remaining == 0 and reset is not None and reset > now
        for remaining, reset in (
            (row.five_hour_remaining_percent, row.five_hour_reset_at),
            (row.weekly_remaining_percent, row.weekly_reset_at),
        )
    ):
        return True
    payload = row.payload if isinstance(row.payload, dict) else {}
    try:
        windows = tuple(QuotaWindow.model_validate(raw) for raw in payload.get("windows", []))
    except (ValueError, TypeError):
        return False
    return any(window.remaining_percent == 0 and window.reset_at > now for window in windows)


def subscription_profiles(
    profiles: Iterable[ProviderProfileConfig],
    *,
    grok_limit_source: str = GROK_LIMIT_SOURCE_LEGACY,
) -> tuple[ProviderProfileConfig, ...]:
    """Discover visible enabled CLI accounts, including unsupported collectors.

    A missing state directory is a visible configuration error, not a missing
    subscription. Multiple model profiles of one explicit account share a row.
    """

    del grok_limit_source  # Discovery is independent of how limits are collected.
    configured = tuple(profiles)
    # Keep legacy display order, but explicit descriptors choose a deterministic
    # representative independently of profile/model declaration order.
    profiles = (
        *(profile for profile in configured if profile.account is None),
        *sorted(
            (profile for profile in configured if profile.account is not None),
            key=lambda profile: (profile.account_id or profile.id, profile.id),
        ),
    )
    selected: list[ProviderProfileConfig] = []
    seen: set[str] = set()
    for profile in profiles:
        if (
            not profile.enabled
            or not profile.subscription_limits_visible
            or profile.launch_mode is not LaunchMode.CLI
        ):
            continue
        account = profile.account_id or profile.id
        if account not in seen:
            selected.append(profile)
            seen.add(account)
    return tuple(selected)


def subscription_inventory(
    profiles: Sequence[ProviderProfileConfig],
    snapshots: Sequence[SubscriptionLimitSnapshot],
    *,
    now: datetime | None = None,
    max_age: timedelta | None = timedelta(minutes=15),
) -> tuple[SubscriptionLimitSnapshot, ...]:
    """Reconcile stored observations against today's account inventory.

    Disabled/deleted/hidden profiles cannot leave ghost dashboard rows. Stale data
    becomes unknown by default; max_age=None retains the last observation for
    the dashboard's explicit stale marker.
    """
    observed = now or datetime.now(UTC)
    visible = {
        profile.id: profile
        for profile in profiles
        if profile.enabled
        and profile.subscription_limits_visible
        and profile.launch_mode is LaunchMode.CLI
    }
    by_account: dict[str, list[SubscriptionLimitSnapshot]] = {}
    for snap in snapshots:
        profile = visible.get(snap.profile_id)
        if profile is not None:
            if (
                profile.account is not None
                and snap.quota_scope_id != profile.account.quota_scope_id
            ):
                continue  # A changed meter binding cannot inherit another scope's observation.
            if (
                profile.account
                and profile.account.quota_oauth
                and snap.source != "opencode_go_oauth_v1"
            ):
                continue  # Legacy key observations are not verified OAuth-org evidence.
            by_account.setdefault(profile.account_id or profile.id, []).append(snap)
    result = []
    for profile in subscription_profiles(profiles):
        account = profile.account_id or profile.id
        candidates = by_account.get(account, [])
        latest = (
            max(candidates, key=lambda item: _utc(item.attempted_at or item.observed_at))
            if candidates
            else None
        )
        if latest is None:
            latest = _unavailable(profile, observed, "limits_not_collected")
        elif (
            latest.ok
            and max_age is not None
            and (
                observed - _utc(latest.observed_at) > max_age
                or _utc(latest.observed_at) > observed + timedelta(minutes=2)
            )
        ):
            latest = replace(
                latest,
                ok=False,
                windows=(),
                detail="limits_stale",
                five_hour=LimitWindow(None, None, available=False),
                weekly=LimitWindow(None, None, available=False),
            )
        if latest.plan is not None:
            stale = (
                not -timedelta(minutes=2)
                <= observed - _utc(latest.plan.observed_at)
                <= timedelta(minutes=15)
            )
            latest = replace(latest, plan=latest.plan.model_copy(update={"stale": stale}))
        result.append(replace(latest, profile_id=account))
    return tuple(result)


def _utc(value: datetime | None) -> datetime:
    if value is None:
        return datetime.min.replace(tzinfo=UTC)
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


async def collect_subscription_limits(
    profiles: Sequence[ProviderProfileConfig],
    *,
    now: datetime | None = None,
    grok_limit_source: str = GROK_LIMIT_SOURCE_LEGACY,
    grok_limit_snapshot_file: Path | None = None,
    grok_limit_snapshot_max_age: timedelta | None = None,
    opencode_snapshots: tuple[OpenCodeSnapshotBinding, ...] = (),
    sandbox_image: str | None = None,
    force_claude_probe: bool = False,
) -> tuple[SubscriptionLimitSnapshot, ...]:
    """Fetch limit snapshots for every configured subscription profile."""

    observed = now or datetime.now(UTC)
    selected = subscription_profiles(profiles, grok_limit_source=grok_limit_source)
    semaphore = asyncio.Semaphore(4)

    async def collect(profile: ProviderProfileConfig) -> SubscriptionLimitSnapshot:
        async with semaphore:
            return await asyncio.to_thread(
                collect_profile_limits,
                profile,
                now=observed,
                grok_limit_source=grok_limit_source,
                grok_limit_snapshot_file=grok_limit_snapshot_file,
                grok_limit_snapshot_max_age=grok_limit_snapshot_max_age,
                opencode_snapshots=opencode_snapshots,
                sandbox_image=sandbox_image,
                force_claude_probe=force_claude_probe,
            )

    return tuple(await asyncio.gather(*(collect(profile) for profile in selected)))


def usage_day_for(ts: datetime) -> date:
    """Calendar day a moment is accounted to; naive timestamps are UTC."""

    local = _utc(ts).astimezone(AMSTERDAM_TZ)
    if local.hour < USAGE_DAY_START_HOUR:
        return (local - timedelta(days=1)).date()
    return local.date()


def extract_weekly_usage(
    snap: SubscriptionLimitSnapshot,
) -> tuple[float, datetime | None] | None:
    """Return ``(used percent, reset time)`` of the weekly window, if it was measured."""

    if not snap.ok:
        return None
    if snap.weekly.available and snap.weekly.remaining_percent is not None:
        used = float(max(0, min(100, 100 - snap.weekly.remaining_percent)))
        return used, snap.weekly.reset_at
    for window in snap.windows:
        if window.id == "weekly" and window.status == "ok" and window.used_percent is not None:
            return float(max(0.0, min(100.0, window.used_percent))), window.reset_at
    return None


def _measured_at(snap: SubscriptionLimitSnapshot) -> datetime:
    return snap.observed_at or snap.attempted_at or datetime.now(UTC)


async def _record_weekly_sample(session: AsyncSession, snap: SubscriptionLimitSnapshot) -> None:
    """Append a sample only when usage, the usage day, or the weekly cycle changed."""

    usage = extract_weekly_usage(snap)
    if usage is None:
        return
    used, reset_at = usage
    observed_at = _utc(_measured_at(snap))
    latest = await session.scalar(
        select(SubscriptionLimitSampleRow)
        .where(SubscriptionLimitSampleRow.profile_id == snap.profile_id)
        .order_by(
            SubscriptionLimitSampleRow.observed_at.desc(),
            SubscriptionLimitSampleRow.id.desc(),
        )
        .limit(1)
    )
    if (
        latest is None
        or abs(latest.weekly_used_percent - used) >= 0.01
        or usage_day_for(observed_at) != usage_day_for(latest.observed_at)
        or (
            reset_at is not None
            and latest.weekly_reset_at is not None
            and _utc(reset_at) - _utc(latest.weekly_reset_at) > timedelta(hours=1)
        )
    ):
        session.add(
            SubscriptionLimitSampleRow(
                profile_id=snap.profile_id,
                observed_at=observed_at,
                weekly_used_percent=used,
                weekly_reset_at=reset_at,
            )
        )


async def persist_subscription_limits(
    session: AsyncSession,
    snapshots: Sequence[SubscriptionLimitSnapshot],
) -> None:
    """Upsert the latest observation per profile and keep the weekly usage history."""

    for snap in snapshots:
        row = await session.get(SubscriptionLimitSnapshotRow, snap.profile_id)
        if row is None:
            row = SubscriptionLimitSnapshotRow(profile_id=snap.profile_id)
            session.add(row)
        row.company = snap.company
        row.plan_label = snap.plan_label
        row.five_hour_remaining_percent = (
            snap.five_hour.remaining_percent if snap.five_hour.available else None
        )
        row.five_hour_reset_at = snap.five_hour.reset_at if snap.five_hour.available else None
        row.weekly_remaining_percent = (
            snap.weekly.remaining_percent if snap.weekly.available else None
        )
        row.weekly_reset_at = snap.weekly.reset_at if snap.weekly.available else None
        row.ok = snap.ok
        row.detail = snap.detail or None
        row.payload = {
            "five_hour": {
                "remaining_percent": snap.five_hour.remaining_percent,
                "reset_at": (
                    snap.five_hour.reset_at.isoformat() if snap.five_hour.reset_at else None
                ),
                "available": snap.five_hour.available,
                "window_seconds": snap.five_hour.window_seconds,
                "detail": snap.five_hour.detail,
            },
            "weekly": {
                "remaining_percent": snap.weekly.remaining_percent,
                "reset_at": snap.weekly.reset_at.isoformat() if snap.weekly.reset_at else None,
                "available": snap.weekly.available,
                "window_seconds": snap.weekly.window_seconds,
                "detail": snap.weekly.detail,
            },
        }
        if snap.source:
            row.payload.update(
                {
                    "schema_version": 2,
                    "windows": [window.model_dump(mode="json") for window in snap.windows],
                    "attempted_at": snap.attempted_at.isoformat() if snap.attempted_at else None,
                    "source": snap.source,
                    "quota_scope_id": snap.quota_scope_id,
                    "use_balance": snap.use_balance,
                    "measurement_available": snap.ok,
                }
            )
        if snap.plan is not None:
            row.payload["plan"] = snap.plan.model_dump(mode="json")
        # Existing SQL column is NOT NULL. v2 explicitly distinguishes a failed
        # attempt with no measurement; loader restores None, not a fresh quota.
        row.observed_at = _measured_at(snap)
    await session.flush()

    for snap in snapshots:
        await _record_weekly_sample(session, snap)
    newest = max((_utc(_measured_at(snap)) for snap in snapshots), default=datetime.now(UTC))
    await session.execute(
        delete(SubscriptionLimitSampleRow).where(
            SubscriptionLimitSampleRow.observed_at < newest - _SAMPLE_RETENTION
        )
    )


async def load_subscription_limits(
    session: AsyncSession,
) -> tuple[SubscriptionLimitSnapshot, ...]:
    """Load the latest persisted snapshots for dashboard rendering."""

    rows = list(
        (
            await session.scalars(
                select(SubscriptionLimitSnapshotRow).order_by(
                    SubscriptionLimitSnapshotRow.profile_id.asc()
                )
            )
        ).all()
    )
    snapshots: list[SubscriptionLimitSnapshot] = []
    for row in rows:
        payload = row.payload if isinstance(row.payload, dict) else {}
        five_payload = payload.get("five_hour", {})
        week_payload = payload.get("weekly", {})
        five = LimitWindow(
            remaining_percent=row.five_hour_remaining_percent,
            reset_at=row.five_hour_reset_at,
            available=row.five_hour_remaining_percent is not None,
            window_seconds=five_payload.get("window_seconds")
            if isinstance(five_payload, dict)
            else None,
        )
        weekly = LimitWindow(
            remaining_percent=row.weekly_remaining_percent,
            reset_at=row.weekly_reset_at,
            available=row.weekly_remaining_percent is not None or row.weekly_reset_at is not None,
            window_seconds=week_payload.get("window_seconds")
            if isinstance(week_payload, dict)
            else None,
        )
        if not row.ok:
            five = LimitWindow(None, None, available=False, detail=row.detail or "unavailable")
            weekly = LimitWindow(None, None, available=False, detail=row.detail or "unavailable")
        invalid_windows = False
        try:
            windows = tuple(
                QuotaWindow.model_validate(value) for value in payload.get("windows", [])
            )
            if payload.get("source") in _GO_USAGE_SOURCES and row.ok:
                if {window.id for window in windows} != {"rolling", "weekly", "monthly"} or len(
                    windows
                ) != 3:
                    raise ValueError("invalid quota windows")
                if any(window.scope_id != payload.get("quota_scope_id") for window in windows):
                    raise ValueError("invalid quota scope")
        except (ValueError, TypeError):
            invalid_windows = True
            windows = ()
        try:
            plan = SubscriptionPlan.model_validate(payload["plan"]) if "plan" in payload else None
        except (ValueError, TypeError):
            plan = None  # Invalid plan evidence must not poison another account's quota.
        snapshots.append(
            SubscriptionLimitSnapshot(
                profile_id=row.profile_id,
                company=row.company,
                plan_label=row.plan_label,
                five_hour=five,
                weekly=weekly,
                observed_at=None
                if payload.get("measurement_available") is False
                else row.observed_at,
                ok=row.ok and not invalid_windows,
                detail="usage_schema_invalid" if invalid_windows else row.detail or "",
                windows=windows,
                attempted_at=_parse_datetime(payload.get("attempted_at")),
                source=payload.get("source", ""),
                quota_scope_id=payload.get("quota_scope_id"),
                use_balance=payload.get("use_balance"),
                plan=plan,
            )
        )
    return tuple(snapshots)


async def refresh_and_store_subscription_limits(
    session: AsyncSession,
    profiles: Sequence[ProviderProfileConfig],
    *,
    grok_limit_source: str = GROK_LIMIT_SOURCE_LEGACY,
    grok_limit_snapshot_file: Path | None = None,
    grok_limit_snapshot_max_age: timedelta | None = None,
    opencode_snapshots: tuple[OpenCodeSnapshotBinding, ...] = (),
    sandbox_image: str | None = None,
    force_claude_probe: bool = False,
) -> tuple[SubscriptionLimitSnapshot, ...]:
    """Collect limits (legacy host and/or Grok snapshot) and persist for delivery."""

    snapshots = await collect_subscription_limits(
        profiles,
        grok_limit_source=grok_limit_source,
        grok_limit_snapshot_file=grok_limit_snapshot_file,
        grok_limit_snapshot_max_age=grok_limit_snapshot_max_age,
        opencode_snapshots=opencode_snapshots,
        sandbox_image=sandbox_image,
        force_claude_probe=force_claude_probe,
    )
    await persist_subscription_limits(session, snapshots)
    return snapshots


def collect_profile_limits(
    profile: ProviderProfileConfig,
    *,
    now: datetime | None = None,
    grok_limit_source: str = GROK_LIMIT_SOURCE_LEGACY,
    grok_limit_snapshot_file: Path | None = None,
    grok_limit_snapshot_max_age: timedelta | None = None,
    opencode_snapshots: tuple[OpenCodeSnapshotBinding, ...] = (),
    sandbox_image: str | None = None,
    force_claude_probe: bool = False,
) -> SubscriptionLimitSnapshot:
    """Collect one profile's limits.

    ``grok_limit_source`` defaults to ``legacy`` (current in-process Grok path).
    ``snapshot_required`` uses the S1a file snapshot by ``profile.id`` only and
    never opens auth/logs or calls Grok billing HTTP. Codex always uses legacy
    host collection and ignores Grok source options.
    """

    observed = now or datetime.now(UTC)
    try:
        binding = next(
            (b for b in opencode_snapshots if b.account_id == (profile.account_id or profile.id)),
            None,
        )
        if binding is not None:
            from vuzol.providers.opencode_snapshot import load_usage_snapshot

            usage = load_usage_snapshot(binding, profile=profile, now=observed)
            return _go_snapshot(profile, usage, oauth=True, scope_id=binding.scope_id)
        if profile.account is not None and profile.account.quota_collector == "opencode_go":
            from vuzol.providers.opencode_usage import go_usage_collector

            usage = go_usage_collector.collect(profile.account)
            return _go_snapshot(
                profile,
                usage,
                oauth=profile.account.quota_oauth is not None,
                scope_id=profile.account.quota_scope_id,
            )
        if profile.account is not None and profile.account.quota_collector == "none":
            return _unavailable(profile, observed, "collector_not_supported")
        if profile.provider == "codex":
            if profile.state_directory is None:
                return _unavailable(profile, observed, "state_directory missing")
            return _collect_codex(profile, observed)
        if profile.provider == "grok":
            return _collect_grok_with_source(
                profile,
                observed,
                grok_limit_source=grok_limit_source,
                grok_limit_snapshot_file=grok_limit_snapshot_file,
                grok_limit_snapshot_max_age=grok_limit_snapshot_max_age,
            )
        if profile.provider == "agy":
            return _collect_agy(profile, observed, sandbox_image=sandbox_image)
        if profile.provider == "claude":
            return _collect_claude(
                profile,
                observed,
                sandbox_image=sandbox_image,
                force_claude_probe=force_claude_probe,
            )
    except Exception as error:  # pragma: no cover - defensive boundary
        return _unavailable(profile, observed, type(error).__name__)
    return _unavailable(profile, observed, "collector_not_supported")


def _go_snapshot(
    profile: ProviderProfileConfig,
    usage: GoUsage,
    *,
    oauth: bool,
    scope_id: str | None,
) -> SubscriptionLimitSnapshot:
    plan = None
    if not usage.detail and usage.observed_at is not None:
        plan = reported_plan(
            "opencode", "go", source="opencode_go_usage", observed_at=usage.observed_at
        )
    elif usage.detail == "go_entitlement_missing" and usage.entitlement_observed_at:
        plan = SubscriptionPlan(
            service="opencode",
            status="not_entitled",
            source="opencode_go_usage",
            observed_at=usage.entitlement_observed_at,
        )
    empty = LimitWindow(None, None, available=False)
    return SubscriptionLimitSnapshot(
        profile_id=profile.id,
        company="OpenCode",
        plan_label=plan.label if plan else "тариф неизвестен",
        five_hour=empty,
        weekly=empty,
        observed_at=usage.observed_at,
        ok=not usage.detail,
        detail=usage.detail,
        windows=usage.windows,
        attempted_at=usage.attempted_at,
        source="opencode_go_oauth_v1" if oauth else "opencode_go_usage_v1",
        quota_scope_id=scope_id,
        use_balance=usage.use_balance,
        plan=plan,
    )


def _collect_grok_with_source(
    profile: ProviderProfileConfig,
    observed: datetime,
    *,
    grok_limit_source: str,
    grok_limit_snapshot_file: Path | None,
    grok_limit_snapshot_max_age: timedelta | None,
) -> SubscriptionLimitSnapshot:
    if grok_limit_source == GROK_LIMIT_SOURCE_LEGACY:
        # Byte-compatible with pre-S1c: ignore snapshot options entirely.
        if profile.state_directory is None:
            return _unavailable(profile, observed, "state_directory missing")
        return _collect_grok(profile, observed)
    if grok_limit_source == GROK_LIMIT_SOURCE_SNAPSHOT_REQUIRED:
        return _collect_grok_from_snapshot(
            profile,
            observed,
            snapshot_file=grok_limit_snapshot_file,
            max_age=grok_limit_snapshot_max_age,
        )
    return _unavailable(profile, observed, CODE_LIMITS_SOURCE_UNKNOWN)


def _collect_grok_from_snapshot(
    profile: ProviderProfileConfig,
    observed: datetime,
    *,
    snapshot_file: Path | None,
    max_age: timedelta | None,
) -> SubscriptionLimitSnapshot:
    """Grok limits from S1a snapshot only — zero host auth/log/HTTP/JWT access."""

    if snapshot_file is None:
        return _unavailable(profile, observed, CODE_SNAPSHOT_UNREADABLE)
    age = DEFAULT_MAX_AGE if max_age is None else max_age
    try:
        result = load_grok_limit_entry(
            snapshot_file,
            profile.id,
            now=observed,
            max_age=age,
        )
    except Exception:  # pragma: no cover - defensive fixed-code boundary
        return _unavailable(profile, observed, CODE_SNAPSHOT_INVALID)
    if not result.ok or result.entry is None:
        detail = result.code or CODE_SNAPSHOT_INVALID
        return _unavailable(profile, observed, detail)
    return _snapshot_entry_to_subscription(profile, result.entry)


def _snapshot_entry_to_subscription(
    profile: ProviderProfileConfig,
    entry: GrokLimitEntry,
) -> SubscriptionLimitSnapshot:
    company, _default_plan = _company_and_default_plan("grok")
    five = LimitWindow(
        remaining_percent=None,
        reset_at=None,
        available=False,
        detail="no 5h data",
    )
    weekly = LimitWindow(
        remaining_percent=entry.remaining_percent,
        reset_at=entry.reset_at,
        window_seconds=_WEEKLY_SECONDS,
        available=True,
    )
    return SubscriptionLimitSnapshot(
        profile_id=profile.id,
        company=company,
        plan_label=_human_plan("grok", entry.plan_label),
        five_hour=five,
        weekly=weekly,
        observed_at=entry.observed_at,
        ok=True,
        detail="",
    )


def format_subscription_limits_html(
    snapshots: Sequence[SubscriptionLimitSnapshot],
    *,
    html_escape: Callable[[object], str],
    now: datetime | None = None,
    rich: bool = False,
) -> list[str]:
    """Render used quota and compact errors using the ordinary or rich HTML subset."""

    if not snapshots:
        return ["Нет подключённых профилей подписки."]
    observed = now or datetime.now(UTC)
    lines: list[str] = []
    for snap in sorted(snapshots, key=lambda item: not item.ok):
        if not snap.ok:
            detail = short_unavailable_detail(snap.detail)
            line = (
                f"• {html_escape(snap.company)} · <code>{html_escape(snap.profile_id)}</code>"
                f" — ⚠️ {html_escape(detail)}"
            )
            lines.append(f"<p>{line}</p>" if rich else line)
            continue
        # Old plan_label values may contain fabricated defaults; require evidence.
        plan_label = snap.plan.label if snap.plan else "тариф неизвестен"
        company = "OpenAI / Codex" if snap.plan and snap.plan.service == "codex" else snap.company
        title = (
            f"• <b>{html_escape(company)} · {html_escape(plan_label)}</b> · "
            f"<code>{html_escape(snap.profile_id)}</code>"
        )
        if snap.observed_at is None or observed - _utc(snap.observed_at) > timedelta(minutes=30):
            title += " · <i>данные устарели</i>"
        if lines and not rich:
            lines.append("")
        lines.append(f"<p>{title}</p>" if rich else title)
        rows: list[str] = []
        if snap.source in _GO_USAGE_SOURCES:
            labels = {"rolling": "5h", "weekly": "7d", "monthly": "1mo"}
            for window in snap.windows:
                rows.append(
                    _format_usage_window(
                        labels[window.id],
                        window.used_percent,
                        window.reset_at,
                        rate_limited=window.status == "rate-limited",
                        rich=rich,
                    )
                )
        else:
            long_label = "1d" if snap.weekly.window_seconds == 24 * 3600 else "7d"
            for label, legacy in (("5h", snap.five_hour), (long_label, snap.weekly)):
                if legacy.available and legacy.remaining_percent is not None:
                    rows.append(
                        _format_usage_window(
                            label, 100 - legacy.remaining_percent, legacy.reset_at, rich=rich
                        )
                    )
        if rows and rich:
            # Owner 2026-11-25: no header row, the columns speak for themselves.
            lines.append("<table>" + "".join(rows) + "</table>")
        elif rows:
            lines.extend(rows)
        else:
            warning = "⚠️ Провайдер не сообщил данные по лимитам."
            lines.append(f"<p>{warning}</p>" if rich else f"  {warning}")
        if snap.source in _GO_USAGE_SOURCES and snap.use_balance:
            warning = "⚠️ Провайдер сообщает включённый платный перерасход. Вузол его не менял."
            lines.append(f"<p>{warning}</p>" if rich else f"  {warning}")
    return lines


def short_unavailable_detail(detail: str | None) -> str:
    """A few owner-facing words for a collector detail code."""

    return _SHORT_UNAVAILABLE_DETAILS.get(detail or "", _SHORT_UNAVAILABLE_FALLBACK)


def _safe_unavailable_detail(detail: str) -> str:
    """Map internal detail to fixed user text; never render arbitrary diagnostics."""

    return _SAFE_UNAVAILABLE_DETAILS.get(
        detail, "Не удалось получить данные. Проверьте состояние профиля."
    )


def _format_usage_window(
    label: str,
    used_percent: float,
    reset_at: datetime | None,
    *,
    rate_limited: bool = False,
    rich: bool = False,
) -> str:
    used = max(0.0, min(100.0, used_percent))
    filled = int(used / 10 + 0.5)
    bar = "█" * filled + "░" * (10 - filled)
    percent = f"{used:g}%"
    marker = " ⛔" if rate_limited else ""
    reset = _format_reset(reset_at) if reset_at is not None else "—"
    if rich:
        return (
            f"<tr><td>{label}</td><td><code>{bar}  {percent:>4}</code>{marker}</td>"
            f"<td>{reset}</td></tr>"
        )
    line = f"  <code>{label:<3}  {bar}  {percent:>4}</code>{marker}"
    return f"{line} · сброс {reset}" if reset_at is not None else line


def _format_reset(when: datetime) -> str:
    local = _utc(when).astimezone(ZoneInfo("Europe/Amsterdam"))
    return local.strftime("%d.%m %H:%M")


def _unavailable(
    profile: ProviderProfileConfig, observed: datetime, detail: str
) -> SubscriptionLimitSnapshot:
    company, default_plan = _company_and_default_plan(profile.provider)
    empty = LimitWindow(remaining_percent=None, reset_at=None, available=False, detail="—")
    return SubscriptionLimitSnapshot(
        profile_id=profile.id,
        company=company,
        plan_label=default_plan,
        five_hour=empty,
        weekly=empty,
        observed_at=observed,
        ok=False,
        detail=detail,
    )


def _company_and_default_plan(provider: str) -> tuple[str, str]:
    if provider == "codex":
        return "OpenAI", "тариф неизвестен"
    if provider == "grok":
        return "xAI", "тариф неизвестен"
    if provider == "pi":
        # Owner 2026-11-25: every Go account reads «OpenCode», whether its limits are read or not.
        return "OpenCode", "тариф неизвестен"
    if provider == "claude":
        return "Anthropic / Claude", "тариф неизвестен"
    if provider == "agy":
        return "Google / Antigravity", "тариф неизвестен"
    return provider, "тариф неизвестен"


def _run_sandbox_cli(
    sandbox_image: str,
    *,
    state_directory: Path,
    mount_target: str,
    env_vars: dict[str, str],
    argv: tuple[str, ...],
    network_none: bool = False,
    timeout: float = 25.0,
    input_text: str | None = None,
    workspace_tmpfs: bool = False,
) -> subprocess.CompletedProcess[str]:
    cmd = [
        "docker",
        "run",
        "--rm",
        *(["-i"] if input_text is not None else ()),
        "--read-only",
        "--memory",
        "512m",
        "--pids-limit",
        "64",
        "--tmpfs",
        "/tmp:size=64m",  # noqa: S108 - bounded container tmpfs
    ]
    if workspace_tmpfs:
        cmd.extend(["--tmpfs", "/workspace:size=1m", "-w", "/workspace"])
    if network_none:
        cmd.extend(["--network", "none"])
    cmd.extend(["-v", f"{state_directory}:{mount_target}"])
    for key, value in env_vars.items():
        cmd.extend(["-e", f"{key}={value}"])
    cmd.append(sandbox_image)
    cmd.extend(argv)
    env = dict(os.environ)
    env.setdefault("DOCKER_HOST", f"unix:///run/user/{os.getuid()}/docker.sock")
    return subprocess.run(  # noqa: S603 - fixed docker sandbox CLI command
        cmd,
        input=input_text,
        capture_output=True,
        text=True,
        timeout=timeout,
        env=env,
        check=False,
    )


def parse_agy_usage_tsv(
    profile: ProviderProfileConfig, stdout: str, observed: datetime
) -> SubscriptionLimitSnapshot | None:
    """Parse tab-separated output of the official ``agy usage`` CLI command."""
    groups: dict[str, dict[str, LimitWindow]] = {}
    for line in stdout.splitlines():
        parts = [part.strip() for part in line.split("\t")]
        if len(parts) < 3:
            continue
        group, metric, pct_raw = parts[0], parts[1].lower(), parts[2]
        reset_raw = parts[3] if len(parts) > 3 else ""
        match = re.fullmatch(r"(\d+(?:\.\d+)?)%", pct_raw)
        if not match:
            continue
        remaining = max(0, min(100, round(float(match.group(1)))))
        reset_at: datetime | None = None
        if reset_raw:
            try:
                reset_at = _utc(datetime.fromisoformat(reset_raw.replace("Z", "+00:00")))
            except ValueError:
                reset_at = None
        bucket = groups.setdefault(group, {})
        if "five hour" in metric:
            bucket["five_hour"] = LimitWindow(
                remaining_percent=remaining,
                reset_at=reset_at,
                window_seconds=_FIVE_HOUR_SECONDS,
                available=True,
            )
        elif "weekly" in metric:
            bucket["weekly"] = LimitWindow(
                remaining_percent=remaining,
                reset_at=reset_at,
                window_seconds=_WEEKLY_SECONDS,
                available=True,
            )
    if not groups:
        return None
    preferred = next(
        (windows for name, windows in groups.items() if "gemini" in name.lower()),
        next(iter(groups.values())),
    )
    empty = LimitWindow(None, None, available=False, detail="—")
    plan = reported_plan("agy", "antigravity", source="agy_cli", observed_at=observed)
    return SubscriptionLimitSnapshot(
        profile_id=profile.id,
        company="Google / Antigravity",
        plan_label=plan.label,
        five_hour=preferred.get("five_hour", empty),
        weekly=preferred.get("weekly", empty),
        observed_at=observed,
        ok=True,
        plan=plan,
    )


def _collect_agy(
    profile: ProviderProfileConfig, observed: datetime, *, sandbox_image: str | None
) -> SubscriptionLimitSnapshot:
    if profile.state_directory is None:
        return _unavailable(profile, observed, "state_directory missing")
    if not sandbox_image:
        return _unavailable(profile, observed, "sandbox_image_missing")
    try:
        proc = _run_sandbox_cli(
            sandbox_image,
            state_directory=profile.state_directory,
            mount_target="/agy-home",
            env_vars={"HOME": "/agy-home", "XDG_CONFIG_HOME": "/agy-home/.config"},
            argv=("agy", "usage"),
            timeout=25.0,
        )
    except subprocess.TimeoutExpired:
        return _unavailable(profile, observed, "usage_timeout")
    except OSError:
        return _unavailable(profile, observed, "usage_unavailable")
    if proc.returncode != 0:
        err = (proc.stderr + "\n" + proc.stdout).lower()
        if "not signed in" in err or "sign in" in err or "login" in err:
            return _unavailable(profile, observed, "cli_not_logged_in")
        return _unavailable(profile, observed, "usage_unavailable")
    parsed = parse_agy_usage_tsv(profile, proc.stdout, observed)
    return parsed if parsed is not None else _unavailable(profile, observed, "usage_schema_invalid")


def _window_from_claude_cache(
    entry: object, *, window_seconds: int, observed: datetime
) -> LimitWindow:
    if not isinstance(entry, dict):
        return LimitWindow(None, None, available=False, detail="—")
    remaining = entry.get("remaining_percent")
    if isinstance(remaining, bool) or not isinstance(remaining, int):
        return LimitWindow(None, None, available=False, detail="—")
    reset_at: datetime | None = None
    raw_reset = entry.get("reset_at")
    if isinstance(raw_reset, str) and raw_reset:
        try:
            reset_at = _utc(datetime.fromisoformat(raw_reset.replace("Z", "+00:00")))
        except ValueError:
            reset_at = None
    # Once the reset time passes, the window has refilled to 100%.
    if reset_at is not None and reset_at <= observed:
        return LimitWindow(
            remaining_percent=100,
            reset_at=None,
            window_seconds=window_seconds,
            available=True,
        )
    return LimitWindow(
        remaining_percent=max(0, min(100, remaining)),
        reset_at=reset_at,
        window_seconds=window_seconds,
        available=True,
    )


_CLAUDE_PROBE_MAX_AGE = timedelta(minutes=60)


def _probe_claude_rate_limits(
    profile: ProviderProfileConfig,
    observed: datetime,
    *,
    sandbox_image: str,
) -> dict[str, Any] | None:
    if profile.state_directory is None:
        return None
    try:
        proc = _run_sandbox_cli(
            sandbox_image,
            state_directory=profile.state_directory,
            mount_target="/claude-home",
            env_vars={"HOME": "/claude-home", "CLAUDE_CONFIG_DIR": "/claude-home"},
            argv=(
                "claude",
                "-p",
                "--output-format",
                "stream-json",
                "--disable-slash-commands",
                "--verbose",
                "--model",
                "haiku",
                "--effort",
                "low",
                "--permission-mode",
                "plan",
                "--max-turns",
                "1",
            ),
            network_none=False,
            timeout=25.0,
            input_text="Reply with: ok\n",
            workspace_tmpfs=True,
        )
    except (subprocess.TimeoutExpired, OSError):
        return None
    events = _events(proc.stdout)
    obs = extract_claude_rate_limits(events, observed_at=observed)
    if obs is not None:
        record_claude_rate_limits(profile.state_directory, profile.account_id or profile.id, obs)
    return obs


def _collect_claude(
    profile: ProviderProfileConfig,
    observed: datetime,
    *,
    sandbox_image: str | None,
    force_claude_probe: bool = False,
    claude_probe_max_age: timedelta = _CLAUDE_PROBE_MAX_AGE,
) -> SubscriptionLimitSnapshot:
    if profile.state_directory is None:
        return _unavailable(profile, observed, "state_directory missing")
    if not sandbox_image:
        return _unavailable(profile, observed, "sandbox_image_missing")
    try:
        proc = _run_sandbox_cli(
            sandbox_image,
            state_directory=profile.state_directory,
            mount_target="/claude-home",
            env_vars={"HOME": "/claude-home", "CLAUDE_CONFIG_DIR": "/claude-home"},
            argv=("claude", "auth", "status"),
            network_none=True,
            timeout=15.0,
        )
    except subprocess.TimeoutExpired:
        return _unavailable(profile, observed, "usage_timeout")
    except OSError:
        return _unavailable(profile, observed, "usage_unavailable")
    try:
        status = json.loads(proc.stdout)
    except ValueError:
        return _unavailable(profile, observed, "usage_schema_invalid")
    if not isinstance(status, dict) or not status.get("loggedIn"):
        return _unavailable(profile, observed, "cli_not_logged_in")
    raw_tier = status.get("planTier") or status.get("subscriptionType")
    plan = reported_plan("claude", raw_tier, source="claude_cli", observed_at=observed)
    empty = LimitWindow(None, None, available=False, detail="—")
    five_hour, weekly = empty, empty
    cached_observed_at: datetime | None = None
    cache_path = claude_rate_limit_snapshot_path(
        profile.state_directory, profile.account_id or profile.id
    )
    if cache_path.is_file():
        try:
            cached = json.loads(cache_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            cached = None
        if isinstance(cached, dict):
            cached_observed_at = _parse_datetime(cached.get("observed_at"))
            five_hour = _window_from_claude_cache(
                cached.get("five_hour"), window_seconds=_FIVE_HOUR_SECONDS, observed=observed
            )
            weekly = _window_from_claude_cache(
                cached.get("weekly"), window_seconds=_WEEKLY_SECONDS, observed=observed
            )
    effective_observed = cached_observed_at or observed
    needs_probe = (
        force_claude_probe
        or (not five_hour.available and not weekly.available)
        or cached_observed_at is None
        or (observed - cached_observed_at >= claude_probe_max_age)
    )
    if needs_probe:
        probed = _probe_claude_rate_limits(profile, observed, sandbox_image=sandbox_image)
        if isinstance(probed, dict):
            five_hour = _window_from_claude_cache(
                probed.get("five_hour"), window_seconds=_FIVE_HOUR_SECONDS, observed=observed
            )
            weekly = _window_from_claude_cache(
                probed.get("weekly"), window_seconds=_WEEKLY_SECONDS, observed=observed
            )
            effective_observed = observed
    return SubscriptionLimitSnapshot(
        profile_id=profile.id,
        company="Anthropic / Claude",
        plan_label=plan.label,
        five_hour=five_hour,
        weekly=weekly,
        observed_at=effective_observed,
        ok=True,
        plan=plan,
    )


def _collect_codex(profile: ProviderProfileConfig, observed: datetime) -> SubscriptionLimitSnapshot:
    company, _default_plan = _company_and_default_plan("codex")
    auth_path = Path(profile.state_directory) / "auth.json"  # type: ignore[arg-type]
    token = _codex_access_token(auth_path)
    if token is None:
        return _unavailable(profile, observed, "auth.json unreadable")
    payload = _http_json(
        CODEX_USAGE_URL,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "User-Agent": "vuzol-subscription-limits",
        },
    )
    if payload is None:
        return _unavailable(profile, observed, "usage endpoint failed")
    plan = reported_plan(
        "codex", payload.get("plan_type"), source="codex_usage", observed_at=observed
    )
    raw_rate = payload.get("rate_limit")
    rate: dict[str, Any] = raw_rate if isinstance(raw_rate, dict) else {}
    five, weekly = _windows_from_codex_rate_limit(rate, observed)
    return SubscriptionLimitSnapshot(
        profile_id=profile.id,
        company=company,
        plan_label=plan.label,
        five_hour=five,
        weekly=weekly,
        observed_at=observed,
        ok=True,
        plan=plan,
    )


def _collect_grok(profile: ProviderProfileConfig, observed: datetime) -> SubscriptionLimitSnapshot:
    company, _default_plan = _company_and_default_plan("grok")
    state = Path(profile.state_directory)  # type: ignore[arg-type]
    token = _grok_access_token(state)
    payload = None
    if token is not None:
        for url in GROK_BILLING_URLS:
            payload = _http_json(
                url,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/json",
                    "User-Agent": "GrokBuild/0.2.93",
                    "x-grok-client-version": "0.2.93",
                },
            )
            if payload is not None and not _looks_like_html(payload):
                break
            payload = None
    if payload is None:
        payload = _latest_grok_billing_from_logs(state)
        if payload is not None:
            measured_at = _parse_datetime(payload.get("_vuzol_observed_at"))
            if measured_at is None:
                return _unavailable(profile, observed, "billing timestamp unknown")
            if not -timedelta(minutes=1) <= observed - measured_at <= timedelta(minutes=15):
                return _unavailable(profile, measured_at, "limits_stale")
            observed = measured_at
    if payload is None:
        return _unavailable(profile, observed, "billing unavailable")
    config = payload.get("config") if isinstance(payload.get("config"), dict) else payload
    if not isinstance(config, dict):
        return _unavailable(profile, observed, "billing shape unknown")
    tier = (
        payload.get("subscriptionTier")
        or payload.get("subscription_tier")
        or config.get("subscriptionTier")
    )
    plan = reported_plan("grok", tier, source="grok_billing", observed_at=observed)
    weekly = _weekly_from_grok_config(config, observed)
    five = LimitWindow(
        remaining_percent=None,
        reset_at=None,
        available=False,
        detail="no 5h data",
    )
    # Optional short window fields if upstream starts exposing them.
    for key in ("fiveHour", "five_hour", "primaryWindow", "primary_window", "shortPeriod"):
        raw = config.get(key)
        if isinstance(raw, dict):
            five = _window_from_generic(raw, observed, default_seconds=_FIVE_HOUR_SECONDS)
            break
    return SubscriptionLimitSnapshot(
        profile_id=profile.id,
        company=company,
        plan_label=plan.label,
        five_hour=five,
        weekly=weekly,
        observed_at=observed,
        ok=True,
        plan=plan,
    )


def _human_plan(provider: str, raw: str) -> str:
    value = raw.strip()
    lowered = value.lower().replace(" ", "").replace("_", "")
    if provider == "codex":
        mapping = {
            "plus": "Plus",
            "pro": "Pro",
            "free": "Free",
            "team": "Team",
            "enterprise": "Enterprise",
        }
        return mapping.get(lowered, value.title() if value else "тариф неизвестен")
    mapping = {
        "supergrok": "Super",
        "super": "Super",
        "supergrokheavy": "Super Heavy",
        "supergroklite": "Super Lite",
        "xpremiumplus": "Premium+",
        "xpremium": "Premium",
        "xbasic": "Basic",
    }
    return mapping.get(lowered, value or "тариф неизвестен")


def _windows_from_codex_rate_limit(
    rate: dict[str, Any], observed: datetime
) -> tuple[LimitWindow, LimitWindow]:
    primary = rate.get("primary_window") if isinstance(rate.get("primary_window"), dict) else None
    secondary = (
        rate.get("secondary_window") if isinstance(rate.get("secondary_window"), dict) else None
    )
    windows = [w for w in (primary, secondary) if w is not None]
    five = LimitWindow(None, None, available=False, detail="no 5h data")
    weekly = LimitWindow(None, None, available=False, detail="no data")
    for raw in windows:
        classified = _classify_codex_window(raw, observed)
        if classified is None:
            continue
        kind, window = classified
        if kind == "five_hour":
            five = window
        elif kind == "weekly":
            weekly = window
    return five, weekly


def _classify_codex_window(
    raw: dict[str, Any], observed: datetime
) -> tuple[str, LimitWindow] | None:
    seconds = raw.get("limit_window_seconds")
    try:
        window_seconds = int(seconds) if seconds is not None else None
    except (TypeError, ValueError):
        window_seconds = None
    window = _window_from_generic(raw, observed, default_seconds=window_seconds)
    if window_seconds is None:
        return None
    if abs(window_seconds - _FIVE_HOUR_SECONDS) <= 300 or window_seconds <= 6 * 3600:
        return "five_hour", window
    if abs(window_seconds - _WEEKLY_SECONDS) <= 3600 or window_seconds >= 3 * 24 * 3600:
        return "weekly", window
    return None


def _window_from_generic(
    raw: dict[str, Any], observed: datetime, *, default_seconds: int | None
) -> LimitWindow:
    used = raw.get("used_percent")
    remaining = raw.get("remaining_percent")
    remaining_percent: int | None = None
    try:
        if remaining is not None:
            remaining_percent = max(0, min(100, round(float(remaining))))
        elif used is not None:
            remaining_percent = max(0, min(100, round(100.0 - float(used))))
    except (TypeError, ValueError):
        remaining_percent = None
    reset_at = _parse_reset(raw, observed)
    return LimitWindow(
        remaining_percent=remaining_percent,
        reset_at=reset_at,
        window_seconds=default_seconds,
        available=True,
    )


def _weekly_from_grok_config(config: dict[str, Any], observed: datetime) -> LimitWindow:
    used = config.get("creditUsagePercent")
    remaining_percent: int | None = None
    try:
        if used is not None:
            remaining_percent = max(0, min(100, round(100.0 - float(used))))
    except (TypeError, ValueError):
        remaining_percent = None
    reset_at = None
    for key in ("billingPeriodEnd", "end"):
        raw = config.get(key)
        if raw is None and isinstance(config.get("currentPeriod"), dict):
            raw = config["currentPeriod"].get("end")
        if raw is not None:
            reset_at = _parse_datetime(raw)
            if reset_at is not None:
                break
    if remaining_percent is None and reset_at is None:
        return LimitWindow(None, None, available=False, detail="no data")
    window_seconds = config.get("rollingWindowSeconds", _WEEKLY_SECONDS)
    try:
        normalized_window_seconds = max(1, int(window_seconds))
    except (TypeError, ValueError):
        normalized_window_seconds = _WEEKLY_SECONDS
    return LimitWindow(
        remaining_percent=remaining_percent,
        reset_at=reset_at,
        window_seconds=normalized_window_seconds,
        available=True,
    )


def _parse_reset(raw: dict[str, Any], observed: datetime) -> datetime | None:
    if raw.get("reset_at") is not None:
        try:
            return datetime.fromtimestamp(int(raw["reset_at"]), tz=UTC)
        except (TypeError, ValueError, OSError, OverflowError):
            parsed = _parse_datetime(raw.get("reset_at"))
            if parsed is not None:
                return parsed
    if raw.get("reset_after_seconds") is not None:
        try:
            return observed + timedelta(seconds=max(0, int(raw["reset_after_seconds"])))
        except (TypeError, ValueError):
            return None
    for key in ("end", "resetAt", "resets_at"):
        parsed = _parse_datetime(raw.get(key))
        if parsed is not None:
            return parsed
    return None


def _parse_datetime(value: object) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        try:
            return datetime.fromtimestamp(int(value), tz=UTC)
        except (OSError, OverflowError, ValueError):
            return None
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip().replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _codex_access_token(auth_path: Path) -> str | None:
    try:
        data = json.loads(auth_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    tokens = data.get("tokens")
    if not isinstance(tokens, dict):
        return None
    token = tokens.get("access_token") or tokens.get("accessToken")
    return token if isinstance(token, str) and token else None


def _grok_access_token(state_directory: Path) -> str | None:
    for _scope, token in _grok_auth_entries(state_directory):
        return token
    return None


def _grok_auth_entries(state_directory: Path) -> tuple[tuple[str, str], ...]:
    """Return ``(scope, access_token)`` pairs from a Grok state directory."""

    candidates = (
        state_directory / "auth.json",
        state_directory / ".grok" / "auth.json",
    )
    found: list[tuple[str, str]] = []
    for path in candidates:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if not isinstance(data, dict):
            continue
        for key, value in data.items():
            if isinstance(value, dict):
                token = value.get("key") or value.get("access_token")
                if isinstance(token, str) and token:
                    found.append((str(key), token))
        token = data.get("key") or data.get("access_token")
        if isinstance(token, str) and token:
            found.append(("", token))
    return tuple(found)


def _jwt_subject(token: str) -> str | None:
    """Best-effort JWT ``sub`` / ``principal_id`` without signature verification."""

    parts = token.split(".")
    if len(parts) < 2:
        return None
    padded = parts[1] + "=" * (-len(parts[1]) % 4)
    try:
        payload = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
    except (ValueError, json.JSONDecodeError, UnicodeDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    for key in ("sub", "principal_id"):
        value = payload.get(key)
        if isinstance(value, str) and value:
            return value
    return None


def _host_grok_billing_log_paths(state_directory: Path) -> tuple[Path, ...]:
    """Interactive host Grok profiles that share the same OAuth subject.

    Sandboxed provider state rarely records ``billing: fetched credits config``
    lines. Interactive CLI sessions under ``~/.grok-profiles`` do. Match by JWT
    subject from provider auth.json, then either host auth.json (when readable)
    or the presence of that subject string in the host log (logs are usually
    world-readable even when auth.json is 0600).
    """

    subjects = {
        sub
        for _scope, token in _grok_auth_entries(state_directory)
        if (sub := _jwt_subject(token)) is not None
    }
    if not subjects:
        return ()
    roots = (Path.home() / ".grok-profiles",)
    matched: list[Path] = []
    seen: set[Path] = set()
    for root in roots:
        if not root.is_dir():
            continue
        try:
            accounts = list(root.iterdir())
        except OSError:
            continue
        for account in accounts:
            if not account.is_dir():
                continue
            log_paths = tuple(
                path
                for rel in ("logs/unified.jsonl", ".grok/logs/unified.jsonl")
                if (path := account / rel).is_file()
            )
            if not log_paths:
                continue
            if not _host_account_matches_subjects(account, log_paths, subjects):
                continue
            for path in log_paths:
                if path not in seen:
                    seen.add(path)
                    matched.append(path)
    return tuple(matched)


def _host_account_matches_subjects(
    account: Path, log_paths: Sequence[Path], subjects: set[str]
) -> bool:
    """True when host auth or logs prove ownership of one of ``subjects``."""

    account_subjects = {
        sub
        for _scope, token in _grok_auth_entries(account)
        if (sub := _jwt_subject(token)) is not None
    }
    if subjects.intersection(account_subjects):
        return True
    # Fallback: host auth.json is often mode 0600 (executor cannot read it), but
    # interactive logs mention the principal id and are usually readable.
    return any(_log_contains_any_subject(path, subjects) for path in log_paths)


def _log_contains_any_subject(path: Path, subjects: set[str]) -> bool:
    needles = tuple(subject.encode("utf-8") for subject in subjects if subject)
    if not needles:
        return False
    overlap = max(len(needle) for needle in needles) - 1
    try:
        with path.open("rb") as handle:
            # AuthManager lines are not guaranteed to stay near either edge of a
            # long-running log. Stream the bounded file instead of sampling only
            # its head and tail; keep overlap so a subject split across chunks is
            # still found without loading the whole log into memory.
            scanned = 0
            suffix = b""
            while scanned < _SUBJECT_SCAN_MAX_BYTES:
                chunk = handle.read(
                    min(_SUBJECT_SCAN_CHUNK_BYTES, _SUBJECT_SCAN_MAX_BYTES - scanned)
                )
                if not chunk:
                    return False
                scanned += len(chunk)
                haystack = suffix + chunk
                if any(needle in haystack for needle in needles):
                    return True
                suffix = haystack[-overlap:] if overlap > 0 else b""
    except OSError:
        return False
    return False


def _latest_grok_billing_from_logs(state_directory: Path) -> dict[str, Any] | None:
    log_candidates = (
        state_directory / "logs" / "unified.jsonl",
        state_directory / ".grok" / "logs" / "unified.jsonl",
        *_host_grok_billing_log_paths(state_directory),
    )
    for path in log_candidates:
        ctx = _billing_ctx_from_log_file(path)
        if ctx is not None:
            return ctx
    return None


def _billing_ctx_from_log_file(path: Path) -> dict[str, Any] | None:
    """Scan a Grok unified log for the latest credits-config payload.

    Interactive logs can be multi-MB; scan a large tail rather than the whole
    file, but far enough back that billing lines are not lost among shell noise.
    """

    if not path.is_file():
        return None
    try:
        # ~4 MiB tail is enough for days of interactive noise while staying cheap.
        with path.open("rb") as handle:
            handle.seek(0, 2)
            size = handle.tell()
            handle.seek(max(0, size - 4_000_000))
            raw = handle.read()
    except OSError:
        return None
    text = raw.decode("utf-8", errors="ignore")
    for line in reversed(text.splitlines()):
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            event = {}
        if not isinstance(event, dict):
            event = {}
        measured_at = event.get("ts") or event.get("timestamp") or event.get("time")
        exhausted = re.search(
            r"tokens \(actual/limit\):\s*(\d+)\s*/\s*(\d+)",
            line,
            flags=re.IGNORECASE,
        )
        if "free-usage-exhausted" in line and exhausted is not None:
            actual, limit = (int(value) for value in exhausted.groups())
            if limit > 0:
                return {
                    "_vuzol_observed_at": measured_at,
                    "subscriptionTier": "free",
                    "config": {
                        "creditUsagePercent": actual * 100.0 / limit,
                        "rollingWindowSeconds": 24 * 3600,
                    },
                }
        if "billing: fetched credits config" not in line:
            continue
        ctx = event.get("ctx")
        if isinstance(ctx, dict):
            return {**ctx, "_vuzol_observed_at": measured_at}
    return None


def _http_json(url: str, *, headers: dict[str, str]) -> dict[str, Any] | None:
    scheme = urlparse(url).scheme
    if scheme not in {"http", "https"}:
        return None
    request = urllib.request.Request(url, headers=headers, method="GET")  # noqa: S310
    try:
        with urllib.request.urlopen(request, timeout=_FETCH_TIMEOUT_SECONDS) as response:  # noqa: S310
            body = response.read()
    except (urllib.error.URLError, TimeoutError, OSError):
        return None
    try:
        parsed = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _looks_like_html(payload: dict[str, Any]) -> bool:
    # HTML error pages occasionally parse as invalid/empty structures; treat non-billing shapes.
    return not any(
        key in payload
        for key in (
            "config",
            "creditUsagePercent",
            "currentPeriod",
            "subscriptionTier",
            "rate_limit",
            "plan_type",
        )
    )
