"""Which plans start by themselves, and why the others ask. No database."""
# ruff: noqa: RUF001

import uuid
from types import SimpleNamespace

import pytest

from vuzol.config.settings import ProjectLeadSettings
from vuzol.leadership.auto_start import (
    BLOCKED_KEY,
    BLOCKER_TEXT,
    _sent_by_owner,
    asks_to_see_plan,
    blocker_line,
    is_cleared,
    mandate_is_policy,
    plan_blockers,
    recorded_blockers,
)


def body(title="Отчёт по меткам", **item):
    return {"title": title, "items": [{"summary": "Собрать отчёт", **item}]}


def test_production_starts_ordinary_plans_unless_switched_off():
    assert ProjectLeadSettings().auto_start_plans is True


@pytest.mark.parametrize("risk", ["low", "medium"])
@pytest.mark.parametrize("kind", [None, "code", "data", "experiment"])
def test_ordinary_project_work_has_no_blockers(risk, kind):
    plan = body(suggested_risk=risk, work_kind=kind)
    plan["items"] *= 5
    assert plan_blockers(plan) == ()


@pytest.mark.parametrize(
    ("plan", "reason"),
    [
        (body(suggested_risk="high"), "risk"),
        (body(suggested_risk="privileged"), "risk"),
        (body(suggested_risk="novel-level"), "risk"),
        (body(needs_approval=True), "risk"),
        ({"title": "Пусто", "items": []}, "risk"),
        (body(work_kind="ops"), "server_operation"),
        (body(batch_profile="deepseek"), "paid_model_calls"),
        ({**body(), "environment_delta": {"upsert_components": []}, "x": 1}, None),
        ({**body(), "environment_delta": {"upsert_components": [{"key": "redis"}]}}, "environment"),
        (
            body(summary="Нужно решение владельца: какая лицензия?", needs_approval=True),
            "owner_choice",
        ),
        (body(summary="Задеплоить новую версию"), "external_effect"),
        (body(summary="Выкатить в прод"), "external_effect"),
        (body(summary="Сделать git push в main"), "external_effect"),
        (body(summary="Опубликовать пакет"), "external_effect"),
        (body(summary="Удалить базу заказов"), "external_effect"),
        (body(summary="Заменить токен бота"), "external_effect"),
        (body(title="Запустить обучение на HF Jobs"), "external_effect"),
        (body(summary="Арендовать сервер"), "external_effect"),
        (body(summary="Разослать письма клиентам"), "external_effect"),
    ],
)
def test_risky_paid_server_and_unclear_plans_ask(plan, reason):
    if reason is None:
        # A present delta asks even when it looks empty: the server cannot vouch for it.
        reason = "environment"
    assert reason in plan_blockers(plan)


def test_one_risky_step_holds_the_whole_plan():
    plan = body()
    plan["items"].append({"summary": "Очистить диск", "work_kind": "ops"})
    assert plan_blockers(plan) == ("server_operation",)


@pytest.mark.parametrize(
    "text",
    [
        "Сначала покажи план",
        "Пришли мне план на согласование",
        "Не запускай без меня",
        "Без моего подтверждения не начинать",
        "Show me the plan first",
    ],
)
def test_a_request_to_see_the_plan_is_recognised(text):
    assert asks_to_see_plan(text)


@pytest.mark.parametrize(
    "text",
    ["Добавь раздел в README", "Сделай план тренировок на неделю", "Почини тест парсера"],
)
def test_ordinary_requests_do_not_ask_for_the_plan(text):
    assert not asks_to_see_plan(text)


@pytest.mark.parametrize(
    ("event", "owner"),
    [
        ({"message_id": 5}, True),
        ({"request_origin": {"channel": "telegram"}}, True),
        ({"request_origin": {"channel": "think"}}, True),
        ({"request_origin": {"channel": "mcp"}}, False),
        ({"request_origin": {"channel": "mcp"}, "message_id": 5}, False),
        ({"request_origin": "telegram"}, False),
        ({}, False),
    ],
)
def test_only_the_owners_own_message_counts(event, owner):
    assert _sent_by_owner(event) is owner


def test_the_card_names_reasons_without_internal_terms():
    line = blocker_line(["risk", "paid_model_calls", "from_a_newer_version"])
    assert line == (
        "Почему спрашиваю: есть действия с повышенным риском; нужны платные обращения к модели."
    )
    assert blocker_line([]) is None and blocker_line(None) is None
    assert blocker_line(["unknown"]) is None
    assert all("_" not in text for text in BLOCKER_TEXT.values())


def test_a_verdict_belongs_to_one_revision():
    revision, later = uuid.uuid4(), uuid.uuid4()
    goal = SimpleNamespace(
        constraints={
            "auto_start_revision": str(revision),
            BLOCKED_KEY: {"revision_id": str(revision), "reasons": ["risk"]},
            "owner_mandate": {"auto_start": True},
        }
    )
    assert is_cleared(goal, revision) and not is_cleared(goal, later)
    assert recorded_blockers(goal, revision) == ["risk"]
    assert recorded_blockers(goal, later) == []
    assert mandate_is_policy(goal)
    goal.constraints["owner_mandate"] = {"user_id": 42}
    assert not mandate_is_policy(goal)
