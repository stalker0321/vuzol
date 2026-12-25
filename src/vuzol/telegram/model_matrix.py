"""Project role picker over configured profiles, independent of model families."""

import hashlib
import uuid
from collections.abc import Sequence
from datetime import UTC, datetime

from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.config import RegistryError, RuntimeConfiguration
from vuzol.config.models import ProviderProfileConfig
from vuzol.config.revision import assignment_matches, content_revision
from vuzol.projects.executor_preference import ExecutorPreferenceError, ensure_preference_row
from vuzol.projects.model_matrix import (
    SLOT_LABELS,
    ModelAssignment,
    assignment_snapshot,
    eligible_profiles,
    set_assignment,
    set_global_assignment,
)
from vuzol.projects.system_role_models import (
    SYSTEM_ROLE_LABELS,
    default_system_role_profile,
    eligible_system_role_profiles,
    get_system_role_overrides,
    override_profile,
    set_system_role_override,
)
from vuzol.providers.domain import QuotaState
from vuzol.providers.health import effective_health
from vuzol.providers.subscription_limits import (
    SubscriptionLimitSnapshot,
    extract_weekly_usage,
    load_subscription_limits,
    subscription_inventory,
)
from vuzol.storage.models import SystemRoleModelOverride, TransactionalOutbox
from vuzol.telegram.domain import ControlUpdate
from vuzol.telegram.projections import enqueue_project_status_dashboard, telegram_html


def profile_token(profile: ProviderProfileConfig) -> str:
    # Long profile IDs still fit Telegram's 64-byte callback limit. Include the
    # revision so a catalog edit cannot silently change a displayed choice.
    return hashlib.sha256(f"{profile.id}:{content_revision(profile)}".encode()).hexdigest()[:16]


def profile_label(profile: ProviderProfileConfig) -> str:
    account = profile.account_id or profile.runtime_identity or profile.id
    return (
        f"{profile.provider}/{profile.model} · {profile.id} · "
        f"{account} · {profile.launch_mode.value}"
    )


def _quota_badge(snapshot: SubscriptionLimitSnapshot | None, *, now: datetime) -> str:
    """Weekly quota left, or 0% while any measured window is used up; empty when unknown."""
    if snapshot is None or not snapshot.ok:
        return ""
    windows: list[tuple[float | None, datetime | None]] = [
        (window.remaining_percent, window.reset_at)
        for window in (snapshot.five_hour, snapshot.weekly)
    ]
    windows += [(window.remaining_percent, window.reset_at) for window in snapshot.windows]
    if any(
        remaining is not None and remaining <= 0 and (reset_at is None or reset_at > now)
        for remaining, reset_at in windows
    ):
        return "0%"
    usage = extract_weekly_usage(snapshot)
    if usage is None:
        return ""
    used, reset_at = usage
    if reset_at is not None and reset_at <= now:
        return ""  # The reading belongs to a week that has ended.
    # Rounding must not call a nearly used up account exhausted.
    return f"{max(1, round(100 - used))}%"


async def profile_badges(
    session: AsyncSession,
    runtime: RuntimeConfiguration,
    profiles: Sequence[ProviderProfileConfig],
) -> dict[str, str]:
    """Live state by profile id: an active quota cooldown, else the quota left."""
    now = datetime.now(UTC)
    limits = {
        # Inventory rows are keyed by account: its profiles share one quota.
        snapshot.profile_id: snapshot
        for snapshot in subscription_inventory(
            runtime.registries.profiles.items(), await load_subscription_limits(session), now=now
        )
    }
    badges: dict[str, str] = {}
    for profile in profiles:
        health = await effective_health(
            session, profile, configuration_revision=runtime.registries.revision, now=now
        )
        if health.quota_state is QuotaState.EXHAUSTED:
            badges[profile.id] = "⏳ кулдаун"
            continue
        badge = _quota_badge(limits.get(profile.account_id or profile.id), now=now)
        if badge:
            badges[profile.id] = badge
    return badges


def _option_label(profile: ProviderProfileConfig, badges: dict[str, str]) -> str:
    badge = badges.get(profile.id)
    return f"{profile_label(profile)} · {badge}" if badge else profile_label(profile)


def _eligible(
    runtime: RuntimeConfiguration, slot: str, *, project_id: str | None = None
) -> tuple[ProviderProfileConfig, ...]:
    if slot in SYSTEM_ROLE_LABELS:
        return eligible_system_role_profiles(runtime.registries, slot)
    return eligible_profiles(runtime.registries, slot, project_id=project_id)


def default_label(runtime: RuntimeConfiguration, slot: str) -> str:
    if slot in SYSTEM_ROLE_LABELS:
        configured = default_system_role_profile(runtime.settings, slot)
        if configured is None:
            return "не настроен"
        return _configured_label(runtime, slot, configured)
    configured = {
        "think": runtime.settings.chat.profile_id,
        "lead": runtime.settings.project_lead.profile_id,
        "goal_reviewer": runtime.settings.project_lead.reviewer_profile_id,
        "reviewer_light": runtime.settings.execution.reviewer_profile_id,
        "reviewer_strong": runtime.settings.execution.reviewer_profile_id,
        "executor": runtime.settings.execution.default_executor_profile_id,
    }.get(slot)
    if isinstance(configured, str):
        return _configured_label(runtime, slot, configured)
    return "автоматический выбор по политике"


def _configured_label(runtime: RuntimeConfiguration, slot: str, profile_id: str) -> str:
    try:
        profile = runtime.registries.profiles.get(profile_id)
    except (RegistryError, LookupError):
        return f"{profile_id} · недоступен"
    label = profile_label(profile)
    if profile not in _eligible(runtime, slot):
        label += " · недоступен для роли"
    return label


async def enqueue_matrix(
    session: AsyncSession,
    *,
    runtime: RuntimeConfiguration,
    project_id: str,
    chat_id: int,
    thread_id: int,
    identity: uuid.UUID,
    slot: str | None = None,
    entity_type: str = "telegram_control_action",
    message_id: int | None = None,
) -> None:
    """Show the project's roles; with ``message_id``, edit that card in place."""
    if slot is not None and slot not in SLOT_LABELS:
        raise ExecutorPreferenceError("unknown model role")
    row = await ensure_preference_row(session, project_id)
    assignments = assignment_snapshot(row.model_assignments or {})
    text = [f"<b>Модели проекта</b> · {telegram_html(project_id)}"]
    buttons: list[tuple[tuple[str, str], ...]] = []
    for name, label in SLOT_LABELS.items():
        selected = assignments.get(name)
        if selected:
            pinned = ModelAssignment.model_validate(selected)
            try:
                profile = runtime.registries.profiles.get(pinned.profile_id)
                current = assignment_matches(profile, pinned.content_revision)
            except (RegistryError, LookupError):
                current = False
            value = (
                profile_label(profile)
                if current
                else f"{pinned.model} · {pinned.profile_id} · профиль изменён или недоступен"
            )
        else:
            value = f"по умолчанию: {default_label(runtime, name)}"
        text.append(f"{label}: <b>{telegram_html(value)}</b>")
        if slot is None:
            buttons.append(((label, f"v3:pm:s:{row.revision}:{name}"),))
    if slot is not None:
        text.extend(["", f"Выберите: {SLOT_LABELS[slot]}"])
        buttons.append((("По умолчанию", f"v3:pm:p:{row.revision}:{slot}:auto"),))
        options = _eligible(runtime, slot, project_id=project_id)
        badges = await profile_badges(session, runtime, options)
        for profile in options:
            buttons.append(
                (
                    (
                        _option_label(profile, badges),
                        f"v3:pm:p:{row.revision}:{slot}:{profile_token(profile)}",
                    ),
                )
            )
        buttons.append((("Назад", f"v3:pm:b:{row.revision}"),))
    text.extend(
        ["", "Light/strong выбирает система. Изменения применяются к новым запускам и обращениям."]
    )
    session.add(
        TransactionalOutbox(
            destination="telegram",
            operation_type="send_message",
            linked_entity_type=entity_type,
            linked_entity_id=identity,
            idempotency_key=f"telegram:model_matrix:{identity}:{row.revision}:{slot or 'menu'}",
            payload={
                "role": "project_model_picker",
                "chat_id": chat_id,
                "message_thread_id": thread_id,
                "message_id": message_id,
                "project_id": project_id,
                "revision": row.revision,
                "html": "\n".join(text),
                "callback_buttons": buttons,
            },
        )
    )


async def apply_matrix(
    session: AsyncSession,
    *,
    runtime: RuntimeConfiguration,
    update: ControlUpdate,
    project_id: str,
    identity: uuid.UUID,
) -> None:
    if update.preference_revision is None or update.message_thread_id is None:
        raise ExecutorPreferenceError("model preference target is incomplete")
    if (
        update.action_kind != "project_model_matrix_menu"
        and update.preference_slot not in SLOT_LABELS
    ):
        raise ExecutorPreferenceError("model role is missing")
    row = await ensure_preference_row(session, project_id)
    if row.revision != update.preference_revision:
        raise ExecutorPreferenceError("model options are stale; send /model again")
    slot = update.preference_slot
    if update.action_kind == "project_model_matrix_pick":
        assert slot is not None
        profile_id = None
        if update.preference_profile_token is not None:
            matches = [
                profile
                for profile in eligible_profiles(runtime.registries, slot, project_id=project_id)
                if profile_token(profile) == update.preference_profile_token
            ]
            if len(matches) != 1:
                raise ExecutorPreferenceError("model options changed; send /model again")
            profile_id = matches[0].id
        await set_assignment(
            session,
            project_id=project_id,
            slot=slot,
            profile_id=profile_id,
            expected_revision=update.preference_revision,
            user_id=update.user_id,
            registries=runtime.registries,
        )
        slot = None
    await enqueue_matrix(
        session,
        runtime=runtime,
        project_id=project_id,
        chat_id=update.chat_id,
        thread_id=update.message_thread_id,
        identity=identity,
        slot=slot,
        message_id=update.message_id,
    )


def _system_role_value(
    runtime: RuntimeConfiguration, role_key: str, row: SystemRoleModelOverride | None
) -> str:
    """One display line: the owner's choice while it works, else the default."""
    default = f"по умолчанию: {default_label(runtime, role_key)}"
    if row is None:
        return default
    profile = override_profile(row, runtime.registries)
    if profile is not None:
        return profile_label(profile)
    return f"{row.model} · {row.profile_id} · профиль изменён или недоступен, {default}"


def _global_value(runtime: RuntimeConfiguration, slot: str, rows: list[dict[str, object]]) -> str:
    """One display line: common pin, all default, or mixed across enabled projects."""
    pins = [ModelAssignment.model_validate(r[slot]) if r.get(slot) else None for r in rows]
    default = default_label(runtime, slot)
    if all(pin is None for pin in pins):
        return f"по умолчанию: {default}"
    first = pins[0]
    if first is not None and all(pin == first for pin in pins):
        try:
            profile = runtime.registries.profiles.get(first.profile_id)
            if assignment_matches(profile, first.content_revision):
                return profile_label(profile)
        except (RegistryError, LookupError):
            pass
    return f"разные по проектам (по умолч.: {default})"


async def enqueue_global_matrix(
    session: AsyncSession,
    *,
    runtime: RuntimeConfiguration,
    chat_id: int,
    thread_id: int,
    identity: uuid.UUID,
    slot: str | None = None,
    entity_type: str = "telegram_inbox",
    note: str | None = None,
    message_id: int | None = None,
) -> None:
    """Show every role of the installation; with ``message_id``, edit that card in place."""
    labels = SLOT_LABELS | SYSTEM_ROLE_LABELS
    if slot is not None and slot not in labels:
        raise ExecutorPreferenceError("unknown model role")
    projects = [p for p in runtime.registries.projects.items() if p.enabled]
    rows = [
        assignment_snapshot((await ensure_preference_row(session, p.id)).model_assignments or {})
        for p in projects
    ]
    overrides = await get_system_role_overrides(session)
    text = ["<b>Модели системы</b> · все проекты"]
    buttons: list[tuple[tuple[str, str], ...]] = []
    for name, label in labels.items():
        value = (
            _system_role_value(runtime, name, overrides.get(name))
            if name in SYSTEM_ROLE_LABELS
            else _global_value(runtime, name, rows)
        )
        text.append(f"{label}: <b>{telegram_html(value)}</b>")
        if slot is None:
            buttons.append(((label, f"v3:gm:s:{name}"),))
    if slot is not None:
        text.extend(["", f"Выберите: {labels[slot]}"])
        buttons.append((("По умолчанию", f"v3:gm:p:{slot}:auto"),))
        options = _eligible(runtime, slot)
        badges = await profile_badges(session, runtime, options)
        for profile in options:
            buttons.append(
                ((_option_label(profile, badges), f"v3:gm:p:{slot}:{profile_token(profile)}"),)
            )
        buttons.append((("Назад", "v3:gm:b"),))
    else:
        buttons.append((("❌", "v3:gm:close"),))
    if note:
        text.extend(["", telegram_html(note)])
    text.extend(
        [
            "",
            "Light/strong выбирает система. Изменения применяются к новым запускам "
            "во всех включённых проектах. Ассистент, инбокс и монитор меняют "
            "модель при следующем обращении.",
        ]
    )
    session.add(
        TransactionalOutbox(
            destination="telegram",
            operation_type="send_message",
            linked_entity_type=entity_type,
            linked_entity_id=identity,
            idempotency_key=f"telegram:global_model_matrix:{identity}:{slot or 'menu'}",
            payload={
                "role": "project_model_picker",
                "chat_id": chat_id,
                "message_thread_id": thread_id,
                "message_id": message_id,
                "html": "\n".join(text),
                "callback_buttons": buttons,
            },
        )
    )


async def _close_global_matrix(
    session: AsyncSession, update: ControlUpdate, identity: uuid.UUID
) -> None:
    if update.message_id is None:
        raise ExecutorPreferenceError("model preference target is incomplete")
    session.add(
        TransactionalOutbox(
            destination="telegram",
            operation_type="delete_message",
            linked_entity_type="telegram_control_action",
            linked_entity_id=identity,
            idempotency_key=f"telegram:global_model_close:{update.callback_query_id}",
            payload={
                "role": "user_command_delete",
                "chat_id": update.chat_id,
                "message_thread_id": update.message_thread_id,
                "message_id": update.message_id,
            },
        )
    )


async def apply_global_matrix(
    session: AsyncSession,
    *,
    runtime: RuntimeConfiguration,
    update: ControlUpdate,
    identity: uuid.UUID,
) -> None:
    """Apply one press on the global card: open a role, choose a profile, go back or close."""
    if update.message_thread_id is None:
        raise ExecutorPreferenceError("model preference target is incomplete")
    if update.action_kind == "global_model_matrix_close":
        await _close_global_matrix(session, update, identity)
        return
    is_menu = update.action_kind == "global_model_matrix_menu"
    if not is_menu and update.preference_slot not in SLOT_LABELS | SYSTEM_ROLE_LABELS:
        raise ExecutorPreferenceError("model role is missing")
    slot = None if is_menu else update.preference_slot
    note = None
    projects_changed = False
    if update.action_kind == "global_model_matrix_pick":
        assert slot is not None
        profile_id = None
        if update.preference_profile_token is not None:
            matches = [
                profile
                for profile in _eligible(runtime, slot)
                if profile_token(profile) == update.preference_profile_token
            ]
            if len(matches) != 1:
                raise ExecutorPreferenceError("model options changed; send /model again")
            profile_id = matches[0].id
        if slot in SYSTEM_ROLE_LABELS:
            await set_system_role_override(
                session,
                role_key=slot,
                profile_id=profile_id,
                user_id=update.user_id,
                registries=runtime.registries,
            )
        else:
            _, skipped = await set_global_assignment(
                session,
                slot=slot,
                profile_id=profile_id,
                user_id=update.user_id,
                registries=runtime.registries,
            )
            if skipped:
                note = f"Пропущено проектов по сетевой политике: {skipped}"
            projects_changed = True
        slot = None
    await enqueue_global_matrix(
        session,
        runtime=runtime,
        chat_id=update.chat_id,
        thread_id=update.message_thread_id,
        identity=identity,
        slot=slot,
        entity_type="telegram_control_action",
        note=note,
        message_id=update.message_id,
    )
    if projects_changed:
        await enqueue_project_status_dashboard(session, update.chat_id)
