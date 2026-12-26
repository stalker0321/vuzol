"""When two todo titles are the same task, and which records are todos."""

from datetime import UTC, datetime
from zoneinfo import ZoneInfo

import pytest

from vuzol.assistant.ingress import _SHOW_MEMORY, _SHOW_TODOS
from vuzol.inbox.todos import due_text, is_todo, same_todo


@pytest.mark.parametrize(
    ("one", "other"),
    [
        ("Купить хлеб", "купить хлеб!"),
        ("Купить хлеб", "Купить  хлеба"),
        ("Записаться к стоматологу", "записаться стоматолог"),
        ("Счёт за свет оплатить", "Оплатить счет за свет"),
        ("🎁", "🎁"),
    ],
)
def test_near_identical_titles(one, other):
    assert same_todo(one, other) and same_todo(other, one)


@pytest.mark.parametrize(
    ("one", "other"),
    [
        ("Купить билет в Берлин", "Купить билет в Дублин"),
        ("Оплатить счёт 1", "Оплатить счёт 2"),
        ("Продлить VPN в UA", "Продлить VPN в NL"),
        ("Позвонить маме", "Позвонить папе"),
        ("Купить хлеб", "Купить хлеб и молоко"),
        ("🎁", "🎂"),
    ],
)
def test_different_tasks(one, other):
    assert not same_todo(one, other) and not same_todo(other, one)


def test_a_birthday_rule_is_not_a_todo():
    assert is_todo("Купить лампу", ["дом", " TODO "]) and is_todo("Купить лампу", ["туду"])
    assert not is_todo("ДР Маши", ["todo"]) and not is_todo("Купить лампу", ["дом"])


def test_the_end_of_a_day_is_shown_as_the_day():
    tz = ZoneInfo("Europe/Amsterdam")
    assert due_text(datetime(2026, 12, 27, 22, 59, tzinfo=UTC), tz) == "27.12"
    assert due_text(datetime(2026, 12, 27, 17, tzinfo=UTC), tz) == "27.12 18:00"


@pytest.mark.parametrize(
    "text", ["покажи туду", "Туду", "покажи мои ту-ду.", "открой ту ду лист", "/todo", "/todo@bot"]
)
def test_words_that_open_the_list(text):
    assert _SHOW_TODOS.match(text) and not _SHOW_MEMORY.match(text)


@pytest.mark.parametrize("text", ["добавь в туду хлеб", "покажи туду и погоду", "/todos", "дай"])
def test_anything_more_goes_to_the_model(text):
    assert not _SHOW_TODOS.match(text)


@pytest.mark.parametrize("text", ["/memory", "/lead_memory@bot", "покажи память"])
def test_words_that_open_the_memory(text):
    assert _SHOW_MEMORY.match(text) and not _SHOW_TODOS.match(text)
