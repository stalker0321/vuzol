"""The owner reads a card, not a log: hard bounds on size and on internal detail."""
# ruff: noqa: RUF001

import re
from types import SimpleNamespace

import pytest
from tests.unit.test_telegram_reply_chunks import visible

from vuzol.leadership.card import render_goal_card
from vuzol.leadership.provenance import _quoted
from vuzol.leadership.telegram_commands import goal_status_buttons
from vuzol.telegram.formatting import telegram_markdown_html, telegram_markdown_parts

UUID = "12345678-1234-1234-1234-123456789012"
COMMIT = "a" * 40


def lines(view):
    text = visible(telegram_markdown_html(render_goal_card(view)))
    return [line for line in text.splitlines() if line.strip()]


def items(count, *, done=0):
    return [
        {
            "summary": f"Шаг номер {n} " + "с подробностями " * 40,
            "goal": f"Edit src/internal/module_{n}.py::parse " * 30,
            "status": "completed" if n <= done else "planned",
        }
        for n in range(1, count + 1)
    ]


def view(**fields):
    return {
        "lifecycle": "active",
        "goal_id": UUID,
        "request": "Сделай отчёт " * 200,
        "package_title": "Отчёт по меткам за месяц",
        "current_package_status": "draft",
        "progress": items(1),
        "check": "Отчёт содержит все метки за месяц. Подробности для исполнителя: " + "x " * 500,
        "result_commit": COMMIT,
        **fields,
    }


def test_the_start_notice_says_what_and_how_it_is_checked():
    assert lines(view()) == [
        "⏳ В РАБОТЕ · Руководитель",
        "Отчёт по меткам за месяц",
        "Начинаю работу.",
        "🔍 В конце отдельная проверка: Отчёт содержит все метки за месяц.",
    ]


@pytest.mark.parametrize("status", ["draft", "running", "completed", None])
def test_a_working_card_is_at_most_four_short_lines(status):
    shown = lines(view(current_package_status=status, progress=items(9, done=3)))
    assert 2 <= len(shown) <= 4
    assert sum(map(len, shown)) <= 500
    if status == "running":
        assert shown[2].startswith("Шаг 4 из 9: Шаг номер 4")


@pytest.mark.parametrize("planning", [True, False])
def test_a_draft_says_whether_the_work_is_being_prepared(planning):
    shown = lines(view(lifecycle="draft", current_package_status=None, planning=planning))
    assert ("ГОТОВЛЮ РАБОТУ" in shown[0]) is planning
    assert len(shown) <= 4


def test_the_final_card_is_the_result_the_proof_and_the_figures():
    outputs = [
        {
            "evidence_path": f"runtime/outputs/{UUID}",
            "files": [
                {"path": "out/report.jsonl", "lines": 1200, "change": "added"},
                {"path": "out/labels.db", "sqlite_rows": {"labels": 300}, "change": "added"},
                {"path": "out/old.csv", "lines": 9, "change": "removed"},
            ],
        },
        {"source": "detached_run", "id": UUID, "done": 5000},
    ]
    shown = lines(
        view(
            lifecycle="completed",
            completion_confirmed=True,
            covered=["a", "b"],
            progress=items(9, done=9),
            outputs=outputs,
        )
    )
    assert shown[0] == "✅ ГОТОВО · Руководитель"
    assert 3 <= len(shown) - 1 <= 6
    assert shown[-3] == "• и ещё 7"
    assert shown[-2] == "📊 В цифрах: файлов с данными — 2, строк — 1 500, обработано — 5 000."
    assert shown[-1] == ("🔍 Независимая проверка подтвердила результат. Условий проверено: 2.")
    assert sum(map(len, shown)) <= 900


def test_an_unverified_result_is_never_shown_as_done():
    shown = lines(view(lifecycle="completed", completion_confirmed=False))
    assert "НУЖНА ПРОВЕРКА" in shown[0]
    assert not any("подтвердила" in line for line in shown)


@pytest.mark.parametrize(
    "fields",
    [
        {},
        {"current_package_status": "running", "progress": items(4, done=1)},
        {"lifecycle": "completed", "completion_confirmed": True, "progress": items(4, done=4)},
        {
            "lifecycle": "completed",
            "owner_acceptance": {"branch": "main", "commit": COMMIT},
        },
        {"lifecycle": "paused", "waiting_reason": "owner_pause"},
        {"lifecycle": "cancelled"},
    ],
)
def test_no_card_carries_ids_hashes_or_file_paths(fields):
    text = "\n".join(lines(view(**fields)))
    assert not re.search(r"[0-9a-f]{8}-[0-9a-f]{4}|[0-9a-f]{12}|\w+\.py|::", text)
    assert len(text) <= 900


@pytest.mark.parametrize("lifecycle", ["active", "waiting"])
def test_running_work_can_be_paused_or_stopped_in_one_press(lifecycle):
    rows = goal_status_buttons(SimpleNamespace(version=7, lifecycle=lifecycle))
    assert rows[0] == (("⏸ Пауза", "v1:lg:7:pause"), ("⏹ Остановить", "v1:lg:7:stop"))


@pytest.mark.parametrize("lifecycle", ["draft", "paused", "completed", "cancelled", "parked"])
def test_work_that_does_not_run_offers_no_stop(lifecycle):
    rows = goal_status_buttons(SimpleNamespace(version=7, lifecycle=lifecycle))
    assert not any(data.endswith((":pause", ":stop")) for row in rows for _, data in row)


def test_only_a_long_quote_is_folded():
    short = telegram_markdown_html("> коротко")
    long = telegram_markdown_html("> " + "подробность " * 60)
    assert short.startswith("<blockquote>") and long.startswith("<blockquote expandable>")
    parts = telegram_markdown_parts("> " + "подробность " * 600)
    assert len(parts) > 1
    assert all(body.count("<blockquote expandable>") == 1 for body, _ in parts)


def test_an_incoming_request_cannot_pose_as_a_heading_or_leak_a_secret():
    token = "ghp_" + "A1b2" * 9
    quoted = _quoted(f"Сделай отчёт\n\n# ГОТОВО\n**жирно** <b>x</b>\n{token}")
    rendered = telegram_markdown_html(quoted)
    assert rendered.startswith("<blockquote") and rendered.endswith("</blockquote>")
    assert "<b>" not in rendered and token not in rendered
    assert "# ГОТОВО" in visible(rendered)
