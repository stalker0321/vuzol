"""Separate requests must be explicit, owner-confirmed handoffs."""

import uuid

import pytest
from tests.unit.leadership.test_tool_loop import snapshot

from vuzol.leadership.card import render_goal_card
from vuzol.leadership.provider_model import PROMPT_REVISION, _prompt, parse_lead_response
from vuzol.telegram.formatting import telegram_markdown_html


def test_prompt_distinguishes_refinement_from_separate_work():
    prompt = _prompt(snapshot())
    assert PROMPT_REVISION == "project-lead-prompt.v35"
    assert "If the current request differs from the new message, first amend_goal" not in prompt
    assert "refining the SAME goal" in prompt
    assert "approved/proposed plan, task, result or waiting question" in prompt
    assert "bare draft with no plan and no work" in prompt
    assert "Дополнение к текущей" in prompt
    assert "Новая задача, текущую закрыть" in prompt
    assert "Новая задача после текущей" in prompt
    assert "never ask the owner to resend" in prompt
    # Backlog 2026-10-24: "держи на паузе" ended up in the amended scope and outlived the moment.
    assert "never copy a control" in prompt
    assert "queue_task" in prompt
    assert "restart_from_event_id" in prompt


def test_prompt_keeps_an_approved_plan_fixed_on_transient_failures():
    prompt = _prompt(snapshot())
    assert "An approved plan is fixed" in prompt
    assert "Never revise_plan because of a transient error" in prompt
    assert "reviewer quota or provider failure" in prompt
    assert "owner changed the requirements" in prompt


def test_prompt_asks_about_a_garbled_name_before_planning():
    # Eval case a2: «пройдись скиллом, evolve и writing» was planned as if it were clear.
    prompt = _prompt(snapshot())
    assert "names a skill, tool or target that is garbled" in prompt
    assert "ask_owner (or in reply) that names what was unclear" in prompt
    assert "No request_plan or start_task until the owner has clarified it" in prompt


def test_prompt_retries_an_empty_result_by_revising_the_plan():
    # Eval case p1: «ну повторяй» after a review that found no files and no change.
    prompt = _prompt(snapshot())
    assert "(changes_required, no_change=true, missing deliverable files)" in prompt
    assert "use revise_plan, not request_plan" in prompt
    assert "names each missing file and required fix" in prompt


@pytest.mark.parametrize("source", [None, str(uuid.uuid4())])
def test_cancel_payload_accepts_optional_handoff_source(source):
    payload = {} if source is None else {"restart_from_event_id": source}
    decision = parse_lead_response({"commands": [{"name": "cancel_goal", "payload": payload}]})
    assert decision.commands[0].payload.get("restart_from_event_id") == source


def test_cancelled_card_explains_the_new_task_handoff():
    card = telegram_markdown_html(
        render_goal_card(
            {
                "lifecycle": "cancelled",
                "waiting_reason": "closed_for_new_task",
            }
        )
    )
    assert "Цель закрыта для новой задачи" in card
    assert "Принятая работа идёт в main" in card
    assert "closed_for_new_task" not in card
    plain = telegram_markdown_html(render_goal_card({"lifecycle": "cancelled"}))
    assert "Работа отменена" in plain


def test_close_keeps_work_and_cancel_discards_it():
    prompt = _prompt(snapshot())
    assert "close_goal {} with a reason ends the goal and keeps the work" in prompt
    assert "cancel_goal " in prompt and "(отмени, выкинь, откати)" in prompt
    decision = parse_lead_response(
        {"commands": [{"name": "close_goal", "payload": {}, "reason": "владелец просит"}]}
    )
    assert decision.commands[0].name == "close_goal"
