# ruff: noqa: RUF001 - owner-facing Russian text
from vuzol.leadership.card import reason_text
from vuzol.leadership.service import evidence_question

CRITERIA = [
    {"id": "requested-outcome", "description": "Добавь в README раздел про лицензию."},
    {"id": "tests", "description": "Тесты проходят."},
]


def test_one_missing_criterion_is_quoted_by_its_description() -> None:
    question = evidence_question(CRITERIA, ["requested-outcome"])
    assert question == (
        "Не нашёл подтверждения, что выполнено: «Добавь в README раздел про лицензию.». "
        "Что делаем дальше?"
    )
    assert "requested-outcome" not in question


def test_several_are_listed_and_an_unknown_id_still_shows() -> None:
    question = evidence_question(CRITERIA, ["tests", "ghost"])
    assert question.splitlines() == [
        "Не нашёл подтверждения, что выполнено:",
        "• Тесты проходят.",
        "• ghost",
        "Что делаем дальше?",
    ]
    assert evidence_question(None, ["x"]).count("«x»") == 1


def test_lead_reply_and_review_notes_replace_generic_template() -> None:
    question = evidence_question(
        CRITERIA,
        ["requested-outcome"],
        lead_reply="Первый этап готов, Android SDK в среде отсутствует.",
        review_notes=["Сборка Android не проверялась без JDK."],
    )
    assert "Первый этап готов, Android SDK в среде отсутствует." in question
    assert "Проверка не подтвердила: Сборка Android не проверялась без JDK." in question
    assert "Принять результат в таком виде или доработать?" in question
    assert "requested-outcome" not in question


def test_evidence_not_recorded_reason_text_is_explicit() -> None:
    text = reason_text("evidence_not_recorded")
    assert text != "Руководитель остановился: следующее действие не прошло."
    assert "автоматическая проверка" in text


def test_lead_inference_reconciliation_text_is_human_readable(monkeypatch) -> None:
    import asyncio
    import uuid
    from unittest.mock import AsyncMock

    from vuzol.leadership.persistence import ManagedGoal
    from vuzol.leadership.service import request_owner_recovery

    text = reason_text("lead_inference_reconciliation")
    assert "прервался" in text
    assert "исход прошлого обращения" not in text.lower()

    goal = ManagedGoal(
        id=uuid.uuid4(),
        project_id="demo",
        lifecycle="waiting",
        scope_revision=1,
        version=2,
        fence_epoch=1,
        constraints={},
        criteria=[],
    )
    monkeypatch.setattr("vuzol.leadership.service._enqueue_owner_question", AsyncMock())
    asyncio.run(request_owner_recovery(AsyncMock(), goal, "lead_inference_reconciliation"))
    assert goal.wakeup_condition is not None
    question = str(goal.wakeup_condition["question"])
    assert "продолжай" in question
    assert "запусти следующий шаг" not in question
