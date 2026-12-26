"""The card of a detached run and who may press its stop button."""
# ruff: noqa: RUF001

import uuid
from datetime import timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from telegram.error import BadRequest

from tests.unit.execution.test_detached_runs import START, make_run
from vuzol.config.models import TopicConfig, TopicKind
from vuzol.storage.models import DetachedRun, TransactionalOutbox
from vuzol.telegram.adapter import _callback_answer, control_update
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.delivery import DeliveryAction, TelegramDeliveryService, _prepare_delivery
from vuzol.telegram.detached_runs import card_html, stop_buttons
from vuzol.telegram.domain import ControlUpdate, IngressStatus

NOW = START + timedelta(hours=1)


def test_running_card_shows_progress_errors_and_eta() -> None:
    run = make_run(
        title="Разбор <архива>",
        node="gcp",
        done_count=2100,
        total_count=5000,
        error_count=3,
        progress_note="файл & 7",
        last_progress_at=NOW,
        last_seen_at=NOW,
    )
    assert card_html(run, NOW).splitlines() == [
        "🏃 <b>Разбор &lt;архива&gt;</b>",
        "Работает",
        "▓▓▓▓░░░░░░ 42% · 2100 из 5000",
        "Ошибок: 3 · осталось примерно 1 ч 23 мин",
        "Где: gcp",
        "<i>файл &amp; 7</i>",
    ]
    assert stop_buttons(run) == ((("⏹ Остановить", f"v3:dr:stop:{run.id.hex}"),),)
    assert len(stop_buttons(run)[0][0][1].encode()) <= 64


def test_card_shows_what_the_model_was_used_for() -> None:
    usage = {
        "batch_requests": 7520,
        "batch_input_tokens": 17_240_000,
        "batch_output_tokens": 2_400,
        "batch_unmetered": 3,
    }
    run = make_run(batch_profile="pi-opencode-go-a", max_requests=10_000, last_seen_at=NOW, **usage)
    line = (
        "Модель pi-opencode-go-a: запросов 7520 из 10000, токенов: 17,2 млн на входе, "
        "2 тыс. на выходе (ещё 3 ответов без счёта токенов)"
    )
    assert line in card_html(run, NOW).splitlines()
    assert "Модель" not in card_html(make_run(), NOW)


@pytest.mark.parametrize(
    ("changes", "status"),
    [
        ({"state": "queued"}, "Ждёт очереди"),
        ({"container_id": None}, "Готовлю запуск"),
        ({"last_seen_at": NOW - timedelta(minutes=30)}, "Нет связи с узлом 30 мин"),
        ({"outcome": "completed"}, "Программа закончила, сохраняю результаты"),
        ({"outcome": "cancelled"}, "Останавливаю и сохраняю результаты"),
        ({"state": "completed", "finished_at": NOW}, "Готово · работал 1 ч"),
        ({"state": "stalled", "finished_at": NOW}, "Остановлен: завис · работал 1 ч"),
        ({"state": "failed", "finished_at": NOW}, "Не удалось · работал 1 ч"),
        ({"state": "cancelled", "started_at": None}, "Остановлен"),
    ],
)
def test_status_and_button_follow_the_state(changes: dict[str, Any], status: str) -> None:
    run = make_run(**{"last_seen_at": NOW, **changes})
    assert card_html(run, NOW).splitlines()[1] == status
    active = changes.get("state") in {None, "queued"} and "outcome" not in changes
    assert bool(stop_buttons(run)) is active


def test_failed_card_shows_the_reason_without_the_log() -> None:
    run = make_run(
        state="failed",
        error_summary="Программа завершилась с кодом 1\nTraceback: secret details",
        checkpoint_path="/data/outputs/ck",
        outputs_collected_at=NOW,
    )
    card = card_html(run, NOW)
    assert "Причина: Программа завершилась с кодом 1" in card and "Traceback" not in card
    assert "Можно продолжить" in card


def test_callback_is_parsed() -> None:
    def parse(data: str) -> object:
        message = SimpleNamespace(chat=SimpleNamespace(id=-100), message_thread_id=5, message_id=77)
        update = SimpleNamespace(
            update_id=1,
            callback_query=SimpleNamespace(id="cb", data=data, message=message),
            effective_user=SimpleNamespace(id=42),
        )
        return control_update(update, "main")  # type: ignore[arg-type]

    key = uuid.uuid4()
    parsed = parse(f"v3:dr:stop:{key.hex}")
    assert isinstance(parsed, ControlUpdate)
    assert (parsed.action_kind, parsed.detached_run_id) == ("detached_run_stop", key)
    for data in ("v3:dr", "v3:dr:stop", "v3:dr:stop:x", f"v3:dr:go:{key.hex}"):
        assert parse(data) is None


def _press(run: DetachedRun, **changes: Any) -> ControlUpdate:
    return ControlUpdate(
        **{
            "bot_id": "main",
            "update_id": 13,
            "callback_query_id": "cb",
            "chat_id": -100,
            "user_id": 42,
            "message_thread_id": 5,
            "message_id": 77,
            "action_kind": "detached_run_stop",
            "detached_run_id": run.id,
            **changes,
        }
    )


def _service(project: str | None = "demo") -> TelegramControlService:
    runtime = MagicMock()
    runtime.settings.allowed_chat_ids = {-100}
    runtime.settings.allowed_user_ids = {42, 43}
    runtime.registries.topics.resolve.return_value = TopicConfig(
        chat_id=-100,
        message_thread_id=5,
        kind=TopicKind.PROJECT if project else TopicKind.SYSTEM,
        project_id=project,
        default_workflow="simple_model_task",
    )
    return TelegramControlService(runtime, MagicMock())


def _use(monkeypatch: pytest.MonkeyPatch, run: DetachedRun | None, *, new: bool = True) -> Any:
    session = MagicMock(
        get=AsyncMock(return_value=run), scalar=AsyncMock(return_value=None), flush=AsyncMock()
    )
    uow = MagicMock(session=session)
    uow.inbox.receive_once = AsyncMock(return_value=(uuid.uuid4(), new))
    uow.inbox.mark_processed = AsyncMock()
    uow.__aenter__ = AsyncMock(return_value=uow)
    uow.__aexit__ = AsyncMock(return_value=None)
    monkeypatch.setattr("vuzol.telegram.detached_runs.UnitOfWork", lambda _factory: uow)
    return session


@pytest.mark.anyio
async def test_stop_decides_once_and_a_second_press_changes_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run = make_run()
    session = _use(monkeypatch, run)
    result = await _service().accept(_press(run))
    assert (result.status, result.reason) == (IngressStatus.HANDLED, "detached_run_stopping")
    assert _callback_answer(result)[0] == "⏹ Останавливаю прогон."
    # The poller stops the container; until then the run still owns the outputs.
    assert (run.state, run.outcome, run.card_message_id) == ("running", "cancelled", 77)
    (card,) = [call.args[0] for call in session.add.call_args_list]
    assert card.payload["role"] == "detached_run_card"

    session.add.reset_mock()
    again = await _service().accept(_press(run, update_id=14))
    assert (again.status, again.reason) == (IngressStatus.DUPLICATE, "detached_run_ended")
    assert _callback_answer(again)[0] == "Прогон уже остановлен или закончился."
    session.add.assert_not_called()


@pytest.mark.anyio
async def test_stop_of_a_queued_run_ends_it_and_wakes_the_lead(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run = make_run(state="queued", container_id=None, started_at=None)
    session = _use(monkeypatch, run)
    await _service().accept(_press(run))
    assert run.state == "cancelled" and run.finished_at is not None
    added = [call.args[0] for call in session.add.call_args_list]
    outbox = [item for item in added if isinstance(item, TransactionalOutbox)]
    assert sorted(item.destination for item in outbox) == ["project_lead", "telegram"]


@pytest.mark.anyio
async def test_redelivered_press_is_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    run = make_run()
    _use(monkeypatch, run, new=False)
    assert (await _service().accept(_press(run))).status is IngressStatus.DUPLICATE
    assert run.outcome is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    "case",
    ["stranger", "other_allowed_user", "other_chat", "other_thread", "system", "other", "no_row"],
)
async def test_presses_out_of_scope_are_refused(monkeypatch: pytest.MonkeyPatch, case: str) -> None:
    run = make_run(**({"thread_id": 6} if case == "other_thread" else {}))
    session = _use(monkeypatch, None if case == "no_row" else run)
    changes = {
        "stranger": {"user_id": 7},
        "other_allowed_user": {"user_id": 43},
        "other_chat": {"chat_id": -200},
    }.get(case, {})
    service = _service({"system": None, "other": "other"}.get(case, "demo"))
    result = await service.accept(_press(run, **changes))
    assert result.status is IngressStatus.REJECTED
    assert run.outcome is None
    session.add.assert_not_called()


@pytest.mark.anyio
async def test_card_is_sent_once_edited_after_and_reposted_when_deleted() -> None:
    run = make_run(card_message_id=None)
    session = MagicMock(get=AsyncMock(return_value=run))
    item = TransactionalOutbox(
        destination="telegram",
        operation_type="send_message",
        linked_entity_type="detached_run",
        linked_entity_id=run.id,
        payload={"role": "detached_run_card"},
    )
    first = await _prepare_delivery(session, item)
    assert (first.action, first.detached_run_id) == (DeliveryAction.SEND_MODEL_PICKER, run.id)
    run.card_message_id = 77
    later = await _prepare_delivery(session, item)
    assert (later.action, later.message_id) == (DeliveryAction.EDIT_MESSAGE, 77)

    client = MagicMock(
        edit_message=AsyncMock(side_effect=BadRequest("Message to edit not found")),
        send_message=AsyncMock(return_value=88),
    )
    service = TelegramDeliveryService.__new__(TelegramDeliveryService)
    service._client = client
    assert await service._call_telegram(later) == 88
    client.edit_message.side_effect = BadRequest("Can't parse entities")
    with pytest.raises(BadRequest):
        await service._call_telegram(later)
    assert client.send_message.await_count == 1
