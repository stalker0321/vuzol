"""System-topic /model: global role matrix callbacks, rendering and routing."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from vuzol.config.models import TopicConfig, TopicKind
from vuzol.projects.executor_preference import ExecutorPreferenceError
from vuzol.providers.domain import EffectiveProfileState, QuotaState
from vuzol.providers.quota import QuotaWindow
from vuzol.providers.subscription_limits import LimitWindow, SubscriptionLimitSnapshot
from vuzol.telegram.adapter import control_update
from vuzol.telegram.domain import ControlUpdate, IngressStatus
from vuzol.telegram.model_matrix import (
    apply_global_matrix,
    enqueue_global_matrix,
    profile_token,
)

from .projects.test_model_matrix import assignment, bundle, configured
from .test_telegram_model_command import _Update


def test_control_update_parses_global_callbacks() -> None:
    menu = control_update(_Update("v3:gm:b"), "bot")  # type: ignore[arg-type]
    assert isinstance(menu, ControlUpdate) and menu.action_kind == "global_model_matrix_menu"
    slot = control_update(_Update("v3:gm:s:reviewer_strong"), "bot")  # type: ignore[arg-type]
    assert isinstance(slot, ControlUpdate)
    assert slot.action_kind == "global_model_matrix_slot"
    assert slot.preference_slot == "reviewer_strong"
    sample = "0123456789abcdef"
    pick = control_update(_Update(f"v3:gm:p:reviewer_strong:{sample}"), "bot")  # type: ignore[arg-type]
    assert isinstance(pick, ControlUpdate)
    assert pick.action_kind == "global_model_matrix_pick"
    assert pick.preference_profile_token == sample and pick.preference_revision is None
    auto = control_update(_Update("v3:gm:p:lead:auto"), "bot")  # type: ignore[arg-type]
    assert isinstance(auto, ControlUpdate) and auto.preference_profile_token is None
    assert control_update(_Update("v3:gm:s"), "bot") is None  # type: ignore[arg-type]
    assert control_update(_Update("v3:gm:p:lead"), "bot") is None  # type: ignore[arg-type]
    assert len(f"v3:gm:p:reviewer_strong:{sample}".encode()) <= 64


def _runtime(profile, rows):
    runtime = MagicMock()
    runtime.registries = bundle(profile)
    runtime.registries.projects.items.return_value = tuple(
        SimpleNamespace(id=pid, enabled=True) for pid in rows
    )
    runtime.settings.chat.profile_id = None
    runtime.settings.project_lead.profile_id = None
    runtime.settings.project_lead.reviewer_profile_id = None
    runtime.settings.execution.reviewer_profile_id = None
    runtime.settings.execution.default_executor_profile_id = None
    return runtime


def _patch_rows(monkeypatch, rows, *, overrides=None, badges=None):
    monkeypatch.setattr(
        "vuzol.telegram.model_matrix.get_system_role_overrides",
        AsyncMock(return_value=overrides or {}),
    )
    monkeypatch.setattr(
        "vuzol.telegram.model_matrix.profile_badges", AsyncMock(return_value=badges or {})
    )
    monkeypatch.setattr(
        "vuzol.telegram.model_matrix.ensure_preference_row",
        AsyncMock(side_effect=lambda _s, pid: rows[pid]),
    )


@pytest.mark.anyio
async def test_enqueue_global_matrix_shows_common_default_and_mixed(monkeypatch) -> None:
    profile = configured()
    pin = assignment(profile).model_dump(mode="json")
    rows = {
        "a": SimpleNamespace(model_assignments={"lead": pin, "think": pin}),
        "b": SimpleNamespace(model_assignments={"lead": pin}),
    }
    _patch_rows(monkeypatch, rows)
    session = MagicMock()
    await enqueue_global_matrix(
        session, runtime=_runtime(profile, rows), chat_id=-1, thread_id=5, identity=uuid4()
    )
    payload = session.add.call_args.args[0].payload
    html = payload["html"]
    assert "<b>Модели системы</b> · все проекты" in html
    assert f"Ведущий: <b>{profile.provider}/{profile.model}" in html.replace("&#x2F;", "/")
    assert "Обсуждение: <b>разные по проектам" in html
    assert "Исполнитель: <b>по умолчанию" in html
    assert "во всех включённых проектах" in html
    assert payload["role"] == "project_model_picker"
    data = [b[1] for row in payload["callback_buttons"] for b in row]
    assert "v3:gm:s:lead" in data and all(len(d.encode()) <= 64 for d in data)


@pytest.mark.anyio
async def test_apply_global_pick_updates_projects_and_refreshes(monkeypatch) -> None:
    profile = configured()
    rows = {
        pid: SimpleNamespace(model_assignments={}, revision=1, updated_by_user_id=None, mode="auto")
        for pid in ("a", "b")
    }
    _patch_rows(monkeypatch, rows)
    monkeypatch.setattr(
        "vuzol.projects.model_matrix.ensure_preference_row",
        AsyncMock(side_effect=lambda _s, pid: rows[pid]),
    )
    dashboard = AsyncMock()
    monkeypatch.setattr("vuzol.telegram.model_matrix.enqueue_project_status_dashboard", dashboard)
    set_global = AsyncMock(return_value=(2, 1))
    monkeypatch.setattr("vuzol.telegram.model_matrix.set_global_assignment", set_global)
    session = MagicMock()
    update = ControlUpdate(
        bot_id="b",
        update_id=1,
        callback_query_id="cb",
        chat_id=-1,
        user_id=7,
        message_thread_id=5,
        action_kind="global_model_matrix_pick",
        preference_slot="lead",
        preference_profile_token=profile_token(profile),
    )
    await apply_global_matrix(
        session, runtime=_runtime(profile, rows), update=update, identity=uuid4()
    )
    assert set_global.await_args is not None
    assert set_global.await_args.kwargs["profile_id"] == profile.id
    assert set_global.await_args.kwargs["slot"] == "lead"
    assert (
        "Пропущено проектов по сетевой политике: 1" in session.add.call_args.args[0].payload["html"]
    )
    dashboard.assert_awaited_once_with(session, -1)

    stale = update.model_copy(update={"preference_profile_token": "f" * 16})
    with pytest.raises(ExecutorPreferenceError, match="changed"):
        await apply_global_matrix(
            session, runtime=_runtime(profile, rows), update=stale, identity=uuid4()
        )


@pytest.mark.anyio
async def test_apply_global_slot_shows_profile_buttons(monkeypatch) -> None:
    profile = configured()
    rows = {"a": SimpleNamespace(model_assignments={})}
    _patch_rows(monkeypatch, rows)
    session = MagicMock()
    update = ControlUpdate(
        bot_id="b",
        update_id=1,
        callback_query_id="cb",
        chat_id=-1,
        user_id=7,
        message_thread_id=5,
        action_kind="global_model_matrix_slot",
        preference_slot="lead",
    )
    await apply_global_matrix(
        session, runtime=_runtime(profile, rows), update=update, identity=uuid4()
    )
    data = [b[1] for r in session.add.call_args.args[0].payload["callback_buttons"] for b in r]
    assert data[0] == "v3:gm:p:lead:auto"
    assert f"v3:gm:p:lead:{profile_token(profile)}" in data
    assert data[-1] == "v3:gm:b"


@pytest.mark.anyio
async def test_model_command_allowed_in_system_topic(monkeypatch) -> None:
    from vuzol.telegram.domain import MessageUpdate
    from vuzol.telegram.ingress import TelegramIngressService

    update = MessageUpdate(
        bot_id="main",
        update_id=12,
        chat_id=-100,
        message_thread_id=5,
        message_id=31,
        user_id=42,
        text="/model",
    )
    topic = TopicConfig(
        chat_id=-100,
        message_thread_id=5,
        kind=TopicKind.SYSTEM,
        accepts_new_tasks=False,
        default_workflow="simple_model_task",
        enabled=True,
    )
    runtime = MagicMock()
    runtime.registries.topics.resolve.return_value = topic
    service = TelegramIngressService(runtime, MagicMock())
    handled = AsyncMock(return_value=MagicMock(status=IngressStatus.HANDLED))
    monkeypatch.setattr(service, "_handle_model_command", handled)
    monkeypatch.setattr("vuzol.telegram.ingress.authorize", lambda *a, **k: None)
    monkeypatch.setattr("vuzol.telegram.ingress.validate_message", lambda *a, **k: None)
    result = await service.accept_message(update)
    assert result.status is IngressStatus.HANDLED
    handled.assert_awaited_once_with(update, topic)


def _press(action: str, **fields: object) -> ControlUpdate:
    return ControlUpdate.model_validate(
        {
            "bot_id": "b",
            "update_id": 1,
            "callback_query_id": "cb",
            "chat_id": -1,
            "user_id": 7,
            "message_thread_id": 5,
            "message_id": 77,
            "action_kind": f"global_model_matrix_{action}",
            **fields,
        }
    )


@pytest.mark.parametrize("role", ["assistant", "inbox", "monitor"])
def test_personal_roles_and_close_fit_the_callback_format(role) -> None:
    pick = control_update(_Update(f"v3:gm:p:{role}:0123456789abcdef"), "bot")  # type: ignore[arg-type]
    assert isinstance(pick, ControlUpdate) and pick.preference_slot == role
    close = control_update(_Update("v3:gm:close"), "bot")  # type: ignore[arg-type]
    assert isinstance(close, ControlUpdate)
    assert close.action_kind == "global_model_matrix_close" and close.preference_slot is None
    assert control_update(_Update("v3:gm:close:x"), "bot") is None  # type: ignore[arg-type]


@pytest.mark.anyio
async def test_close_deletes_the_pressed_card(monkeypatch) -> None:
    session = MagicMock()
    runtime = MagicMock()
    await apply_global_matrix(session, runtime=runtime, update=_press("close"), identity=uuid4())
    item = session.add.call_args.args[0]
    assert item.operation_type == "delete_message"
    assert item.payload == {
        "role": "user_command_delete",
        "chat_id": -1,
        "message_thread_id": 5,
        "message_id": 77,
    }
    with pytest.raises(ExecutorPreferenceError):
        await apply_global_matrix(
            session, runtime=runtime, update=_press("close", message_id=None), identity=uuid4()
        )


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("kind", "enabled", "allowed"),
    [
        (TopicKind.SYSTEM, True, True),
        (TopicKind.TASK_DASHBOARD, True, True),
        (TopicKind.TASK_DASHBOARD, False, False),
        (TopicKind.APPROVALS, True, False),
    ],
)
async def test_global_buttons_work_only_in_system_topics(kind, enabled, allowed) -> None:
    from vuzol.telegram.model_command import ProjectModelController

    runtime, session = MagicMock(), MagicMock()
    runtime.registries.topics.resolve.return_value = SimpleNamespace(kind=kind, enabled=enabled)
    controller = ProjectModelController(runtime)
    if allowed:
        await controller.apply(session, _press("close"), action_id=uuid4())
        session.add.assert_called_once()
        return
    with pytest.raises(ExecutorPreferenceError, match="only available"):
        await controller.apply(session, _press("close"), action_id=uuid4())
    session.add.assert_not_called()


@pytest.mark.anyio
async def test_menu_shows_personal_roles_and_edits_the_pressed_card(monkeypatch) -> None:
    profile = configured()
    stale = SimpleNamespace(
        role_key="inbox", profile_id="gone", model="old", content_revision="0" * 64
    )
    chosen = SimpleNamespace(
        role_key="assistant",
        profile_id=profile.id,
        content_revision=assignment(profile).content_revision,
        model=profile.model,
    )
    rows = {"a": SimpleNamespace(model_assignments={})}
    _patch_rows(monkeypatch, rows, overrides={"assistant": chosen, "inbox": stale})
    runtime = _runtime(profile, rows)
    runtime.settings.inbox.profile_id = None
    runtime.settings.monitor.profile_ids = (profile.id,)
    session = MagicMock()
    await apply_global_matrix(session, runtime=runtime, update=_press("menu"), identity=uuid4())
    payload = session.add.call_args.args[0].payload
    assert payload["message_id"] == 77
    html = payload["html"].replace("&#x2F;", "/")
    assert f"Ассистент: <b>{profile.provider}/{profile.model}" in html
    assert "Инбокс: <b>old · gone · профиль изменён" in html and "не настроен" in html
    assert f"Монитор: <b>по умолчанию: {profile.provider}/{profile.model}" in html
    data = [button[1] for row in payload["callback_buttons"] for button in row]
    assert {"v3:gm:s:assistant", "v3:gm:s:inbox", "v3:gm:s:monitor"} <= set(data)
    assert payload["callback_buttons"][-1] == (("❌", "v3:gm:close"),)


@pytest.mark.anyio
@pytest.mark.parametrize("reset", [False, True])
async def test_personal_role_pick_saves_one_override_and_touches_no_project(
    monkeypatch, reset
) -> None:
    profile = configured()
    rows = {"a": SimpleNamespace(model_assignments={})}
    _patch_rows(monkeypatch, rows)
    save, projects, dashboard = AsyncMock(), AsyncMock(), AsyncMock()
    monkeypatch.setattr("vuzol.telegram.model_matrix.set_system_role_override", save)
    monkeypatch.setattr("vuzol.telegram.model_matrix.set_global_assignment", projects)
    monkeypatch.setattr("vuzol.telegram.model_matrix.enqueue_project_status_dashboard", dashboard)
    update = _press(
        "pick",
        preference_slot="assistant",
        preference_profile_token=None if reset else profile_token(profile),
    )
    session = MagicMock()
    await apply_global_matrix(
        session, runtime=_runtime(profile, rows), update=update, identity=uuid4()
    )
    assert save.await_args is not None
    assert save.await_args.kwargs["role_key"] == "assistant"
    assert save.await_args.kwargs["profile_id"] == (None if reset else profile.id)
    assert save.await_args.kwargs["user_id"] == 7
    projects.assert_not_awaited()
    dashboard.assert_not_awaited()
    assert session.add.call_args.args[0].payload["message_id"] == 77


@pytest.mark.anyio
async def test_picker_options_carry_live_badges(monkeypatch) -> None:
    profile = configured()
    rows = {"a": SimpleNamespace(model_assignments={})}
    _patch_rows(monkeypatch, rows, badges={profile.id: "72%"})
    session = MagicMock()
    await apply_global_matrix(
        session,
        runtime=_runtime(profile, rows),
        update=_press("slot", preference_slot="monitor"),
        identity=uuid4(),
    )
    labels = [
        b[0] for row in session.add.call_args.args[0].payload["callback_buttons"] for b in row
    ]
    assert labels[0] == "По умолчанию" and labels[1].endswith(" · 72%")


def _limits(profile_id: str, left: int | None, five_hour: int | None = 50, **changes: object):
    now = datetime.now(UTC)
    ahead = now + timedelta(hours=3)
    snapshot = SubscriptionLimitSnapshot(
        profile_id=profile_id,
        company="c",
        plan_label="p",
        five_hour=LimitWindow(five_hour, ahead, available=five_hour is not None),
        weekly=LimitWindow(left, ahead, available=left is not None),
        observed_at=now,
        ok=True,
    )
    return replace(snapshot, **changes)  # type: ignore[arg-type]


@pytest.mark.anyio
async def test_badges_show_cooldown_then_exhaustion_then_weekly_rest(monkeypatch) -> None:
    from vuzol.telegram.model_matrix import profile_badges

    now = datetime.now(UTC)
    ids = ("cooling", "spent", "healthy", "nearly", "unknown", "stale", "last-week")
    profiles = [configured(profile_id=profile_id) for profile_id in ids]
    # Another model of the same account shares its quota.
    profiles.append(configured(profile_id="sibling").model_copy(update={"account_id": "healthy"}))
    ended = LimitWindow(40, now - timedelta(minutes=1))
    monkeypatch.setattr(
        "vuzol.telegram.model_matrix.load_subscription_limits",
        AsyncMock(
            return_value=(
                _limits("cooling", 90),
                _limits("spent", 60, five_hour=0),
                _limits("healthy", 72),
                _limits("nearly", None, windows=(_window(99.8),)),
                _limits("stale", 50, observed_at=now - timedelta(hours=2)),
                _limits("last-week", None, weekly=ended),
            )
        ),
    )
    health = AsyncMock(
        side_effect=lambda _s, profile, **_k: EffectiveProfileState(
            quota_state=QuotaState.EXHAUSTED if profile.id == "cooling" else QuotaState.UNKNOWN
        )
    )
    monkeypatch.setattr("vuzol.telegram.model_matrix.effective_health", health)
    runtime = MagicMock()
    runtime.registries = bundle(*profiles)
    assert await profile_badges(MagicMock(), runtime, profiles) == {
        "cooling": "⏳ кулдаун",
        "spent": "0%",
        "healthy": "72%",
        "sibling": "72%",
        "nearly": "1%",
    }


def _window(used: float) -> QuotaWindow:
    return QuotaWindow(
        id="weekly",
        used_percent=used,
        reset_at=datetime.now(UTC) + timedelta(days=2),
        status="ok",
        scope_id="go",
    )


@pytest.mark.anyio
async def test_model_command_in_dashboard_opens_global_card_and_deletes_command(
    monkeypatch,
) -> None:
    from vuzol.telegram.domain import MessageUpdate
    from vuzol.telegram.ingress import TelegramIngressService

    from .telegram.test_limit_stats import _Uow

    uow = _Uow()
    monkeypatch.setattr("vuzol.telegram.ingress.UnitOfWork", lambda _factory: uow)
    monkeypatch.setattr("vuzol.telegram.ingress.authorize", lambda *a, **k: None)
    monkeypatch.setattr("vuzol.telegram.ingress.validate_message", lambda *a, **k: None)
    card = AsyncMock()
    monkeypatch.setattr("vuzol.telegram.ingress.enqueue_global_matrix", card)
    runtime = MagicMock()
    runtime.registries.topics.resolve.return_value = TopicConfig(
        chat_id=-100,
        message_thread_id=5,
        kind=TopicKind.TASK_DASHBOARD,
        accepts_new_tasks=False,
        default_workflow="simple_model_task",
    )
    update = MessageUpdate(
        bot_id="main",
        update_id=12,
        chat_id=-100,
        message_thread_id=5,
        message_id=31,
        user_id=42,
        text="/model",
    )
    result = await TelegramIngressService(runtime, MagicMock()).accept_message(update)
    assert result.status is IngressStatus.HANDLED
    assert card.await_args is not None and card.await_args.kwargs["thread_id"] == 5
    (delete,) = uow.enqueued()
    assert delete["operation_type"] == "delete_message"
    assert delete["payload"]["message_id"] == 31
