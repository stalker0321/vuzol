"""System-topic /model: global role matrix callbacks, rendering and routing."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest

from vuzol.config.models import TopicConfig, TopicKind
from vuzol.projects.executor_preference import ExecutorPreferenceError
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


def _patch_rows(monkeypatch, rows):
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
