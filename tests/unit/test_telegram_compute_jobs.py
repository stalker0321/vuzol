"""The approval card of an external billed job and who may press its buttons."""

import uuid
from datetime import timedelta
from decimal import Decimal
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from sqlalchemy.exc import IntegrityError

from tests.unit.execution.test_compute_runs import NOW, make_job
from tests.unit.test_telegram_detached_runs import _press, _service, _use
from vuzol.storage.models import DetachedRun, TransactionalOutbox
from vuzol.telegram.adapter import _callback_answer, control_update
from vuzol.telegram.detached_runs import card_buttons, card_html
from vuzol.telegram.domain import ControlUpdate, IngressStatus

GO, NO = "compute_job_go", "compute_job_cancel"


def proposal(**changes: Any) -> DetachedRun:
    return make_job(
        **{
            "state": "proposed",
            "approved_at": None,
            "approved_by_user_id": None,
            "started_at": None,
            "last_progress_at": None,
            "last_seen_at": None,
            **changes,
        }
    )


def test_card_states_every_fact_of_the_request() -> None:
    run = proposal(title="LoRA <стиль>", command=["python", "-c", "print(1 < 2)"])
    assert card_html(run, NOW).splitlines() == [
        "💳 <b>Платный запуск: LoRA &lt;стиль&gt;</b>",
        "Ждёт твоего решения",
        "",
        "<b>Где:</b> Hugging Face Jobs",
        "<b>Железо:</b> a10g-small · 4 CPU · 15 ГБ памяти · A10G 24 ГБ, $1.00 в час",
        "<b>Предел расходов:</b> $1.00, хватит на 59 мин",
        "<b>Предельный срок:</b> 2 ч",
        "<b>Разрешённые сайты:</b> huggingface.co, hf.co",
        "⚠️ Исполнитель сам не ограничивает сеть: программа технически может открыть и другие.",
        "<b>Секреты:</b> hf_token",
        "<b>Образ:</b> <code>python:3.12</code>",
        "<b>Команда:</b> <code>python -c &#x27;print(1 &lt; 2)&#x27;</code>",
        "",
        "<b>Зачем, по словам лида:</b> Обучить стиль",
    ]
    ((go, no),) = card_buttons(run)
    assert go == ("✅ Запустить", f"v3:cj:go:{run.id.hex}")
    assert no == ("❌ Отмена", f"v3:cj:no:{run.id.hex}")
    assert len(go[1].encode()) <= 64


def test_a_long_command_says_how_much_is_hidden() -> None:
    card = card_html(proposal(command=["x" * 5000]), NOW)
    assert "⚠️ Показано не всё: скрыто символов 4100." in card and len(card) < 4096


def test_running_and_ended_cards_show_the_spend() -> None:
    run = make_job(
        container_id="1" * 24,
        spent_usd=Decimal("0.4167"),
        last_seen_at=NOW,
        done_count=3,
        total_count=10,
    )
    card = card_html(run, NOW)
    assert "Где: Hugging Face Jobs · a10g-small" in card
    assert "Потрачено примерно $0.42 из $1.00" in card and "30% · 3 из 10" in card
    ((stop,),) = card_buttons(run)
    assert stop[1] == f"v3:dr:stop:{run.id.hex}"
    run.state, run.finished_at = "completed", NOW + timedelta(minutes=25)
    run.artifacts = {"total_files": 4}
    assert "Получено файлов: 4" in card_html(run, NOW) and card_buttons(run) == ()


def test_callbacks_are_parsed() -> None:
    def parse(data: str) -> object:
        message = SimpleNamespace(chat=SimpleNamespace(id=-100), message_thread_id=5, message_id=77)
        update = SimpleNamespace(
            update_id=1,
            callback_query=SimpleNamespace(id="cb", data=data, message=message),
            effective_user=SimpleNamespace(id=42),
        )
        return control_update(update, "main")  # type: ignore[arg-type]

    key = uuid.uuid4()
    for word, action in (("go", GO), ("no", NO)):
        parsed = parse(f"v3:cj:{word}:{key.hex}")
        assert isinstance(parsed, ControlUpdate)
        assert (parsed.action_kind, parsed.detached_run_id) == (action, key)
    for data in ("v3:cj", "v3:cj:go", "v3:cj:go:x", f"v3:cj:stop:{key.hex}"):
        assert parse(data) is None


@pytest.mark.anyio
async def test_one_press_approves_and_later_ones_change_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run = proposal()
    session = _use(monkeypatch, run)
    result = await _service().accept(_press(run, action_kind=GO))
    assert (result.status, result.reason) == (IngressStatus.HANDLED, "compute_job_approved")
    assert _callback_answer(result)[0] == "✅ Запускаю."
    # Ingress only records the decision; the executor starts the job.
    assert (run.state, run.approved_by_user_id, run.container_id) == ("queued", 42, None)
    approved_at = run.approved_at
    assert approved_at is not None

    session.add.reset_mock()
    for action in (GO, NO):
        again = await _service().accept(_press(run, action_kind=action, update_id=14))
        assert (again.status, again.reason) == (IngressStatus.DUPLICATE, "compute_job_decided")
    assert _callback_answer(again)[0] == "По этому запуску решение уже принято."
    assert (run.state, run.approved_at) == ("queued", approved_at)
    session.add.assert_not_called()


@pytest.mark.anyio
async def test_a_refusal_ends_the_proposal_and_wakes_the_lead(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run = proposal()
    session = _use(monkeypatch, run)
    result = await _service().accept(_press(run, action_kind=NO))
    assert result.reason == "compute_job_declined"
    assert run.state == "cancelled" and run.approved_at is None
    added = [call.args[0] for call in session.add.call_args_list]
    outbox = [item for item in added if isinstance(item, TransactionalOutbox)]
    assert sorted(item.destination for item in outbox) == ["project_lead", "telegram"]
    late = await _service().accept(_press(run, action_kind=GO, update_id=14))
    assert late.status is IngressStatus.DUPLICATE and run.state == "cancelled"


@pytest.mark.anyio
async def test_a_busy_project_keeps_the_proposal(monkeypatch: pytest.MonkeyPatch) -> None:
    run = proposal()
    session = _use(monkeypatch, run)
    session.flush = AsyncMock(side_effect=IntegrityError("", {}, Exception()))
    session.begin_nested.return_value.__aexit__ = AsyncMock(return_value=False)
    result = await _service().accept(_press(run, action_kind=GO))
    assert (result.status, result.reason) == (IngressStatus.REJECTED, "compute_job_busy")
    session.add.assert_not_called()


@pytest.mark.anyio
async def test_the_stop_button_cannot_decide_a_proposal(monkeypatch: pytest.MonkeyPatch) -> None:
    run = proposal()
    _use(monkeypatch, run)
    assert (await _service().accept(_press(run))).status is IngressStatus.DUPLICATE
    assert run.state == "proposed"


@pytest.mark.anyio
async def test_the_stop_button_stops_a_running_job(monkeypatch: pytest.MonkeyPatch) -> None:
    run = make_job(container_id="1" * 24)
    _use(monkeypatch, run)
    assert (await _service().accept(_press(run))).reason == "detached_run_stopping"
    assert (run.state, run.outcome) == ("running", "cancelled")


@pytest.mark.anyio
async def test_a_redelivered_approval_is_ignored(monkeypatch: pytest.MonkeyPatch) -> None:
    run = proposal()
    _use(monkeypatch, run, new=False)
    result = await _service().accept(_press(run, action_kind=GO))
    assert result.status is IngressStatus.DUPLICATE and run.state == "proposed"


@pytest.mark.anyio
@pytest.mark.parametrize("action", [GO, NO])
@pytest.mark.parametrize(
    "case",
    ["stranger", "other_allowed_user", "other_chat", "other_thread", "system", "other", "no_row"],
)
async def test_only_the_owner_in_the_projects_topic_decides(
    monkeypatch: pytest.MonkeyPatch, case: str, action: str
) -> None:
    run = proposal(**({"thread_id": 6} if case == "other_thread" else {}))
    session = _use(monkeypatch, None if case == "no_row" else run)
    changes = {
        "stranger": {"user_id": 7},
        "other_allowed_user": {"user_id": 43},
        "other_chat": {"chat_id": -200},
    }.get(case, {})
    service = _service({"system": None, "other": "other"}.get(case, "demo"))
    result = await service.accept(_press(run, action_kind=action, **changes))
    assert result.status is IngressStatus.REJECTED
    assert (run.state, run.approved_at) == ("proposed", None)
    session.add.assert_not_called()
