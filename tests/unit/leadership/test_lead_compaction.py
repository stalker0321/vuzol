"""Long goals compact their lead context instead of freezing on lead_context_limit."""

import copy
import json
import uuid
from dataclasses import replace
from decimal import Decimal
from unittest.mock import AsyncMock

import pytest

from vuzol.config.models import LaunchMode, ProviderProfileConfig, ProviderRole
from vuzol.config.settings import HardLimits
from vuzol.discussion.context_budget import CHAT_INPUT_CHARS
from vuzol.leadership.model import LeadModelUnavailable, LeadSnapshot
from vuzol.leadership.provider_model import (
    LEAD_PROMPT_SOFT_CHARS,
    ProviderLeadModel,
    _bounded_prompt,
    _compact_result_context,
    _compacted_prompt,
    _prompt,
    lead_request,
    prepare_request,
)
from vuzol.providers.domain import NormalizedUsage, ProviderResult, ProviderResultStatus

PLAN_ID = "11111111-1111-4111-8111-111111111111"
SOURCE_EVENT = "22222222-2222-4222-8222-222222222222"
START_SPEC = {
    "ordinal": 31,
    "scope_revision": 4,
    "plan_hash": "a" * 64,
    "plan_revision_id": PLAN_ID,
}
NEXT_ITEM = {
    "ordinal": 31,
    "local_id": "pharos-31",
    "title": "Подключить маяк к шине событий",
    "contract": "Маяк публикует heartbeat каждые 5 секунд. " * 20,
    "plan_approved": True,
}
ACTIVE_ACCEPT = {
    "task_id": "active-task",
    "scope_revision": 4,
    "plan_revision_id": PLAN_ID,
    "spec_revision": "spec-30",
    "result_commit": "c" * 40,
    "report_hash": "d" * 64,
}
BULK = "Подробный журнал выполнения: тесты, сборка, линтер. " * 40  # ~2k chars


@pytest.fixture
def anyio_backend():
    return "asyncio"


def profile(context_limit=262_000):
    return ProviderProfileConfig(
        id="pi-opencode-go-a",
        provider="openai-compatible",
        model="test",
        launch_mode=LaunchMode.API,
        context_limit=context_limit,
        output_limit=2000,
        concurrency_limit=1,
        roles=frozenset({ProviderRole.LEAD}),
        sandbox_required=False,
        capabilities=frozenset(),
        cost_class="cheap",
        supported_task_types=frozenset({"project_lead"}),
        api_base_url="https://example.com/v1",
        credential_reference="env:TEST_TOKEN",
    )


def active_task():
    return {"task_id": "active-task", "status": "waiting_approval", "accept_spec": ACTIVE_ACCEPT}


def terminal_task(index):
    return {
        "task_id": f"done-{index}",
        "status": ["completed", "failed", "cancelled", "blocked", "rolled_back"][index % 5],
        "no_change": True,
        "no_change_reason": BULK,
        "no_change_reason_untrusted": True,
        "accept_spec": {
            "task_id": f"done-{index}",
            "scope_revision": 4,
            "plan_revision_id": PLAN_ID,
            "spec_revision": f"spec-{index}",
            "result_commit": f"{index:040d}",
        },
    }


def step(index, status="completed"):
    return {
        "step_id": f"step-{index}",
        "run_id": f"run-{index}",
        "task_id": f"done-{index}",
        "ordinal": index,
        "type": "review",
        "status": status,
        "run_status": status,
        "implementation_summary": BULK,
        "summary": f"step summary {index}",
        "failure": {"category": None, "summary": None, "unknown_effects": False},
        "review": {"verdict": "pass", "summary": BULK, "findings": [{"title": BULK}]},
        "report": {"text": BULK},
        "report_hash": "e" * 64,
    }


def job(index, state="succeeded"):
    return {
        "id": f"{index:08d}-0000-4000-8000-000000000000",
        "kind": "research",
        "state": state,
        "question": f"Вопрос исследования {index}",
        "pinned_commit": "f" * 40,
        "result_text": BULK * 2,
        "failure_reason": None,
    }


def turn(index):
    return {"role": "owner" if index % 2 else "lead", "text": f"turn-{index}: " + BULK[:1900]}


def review(index, verdict):
    return {
        "evidence_id": f"ev-{index}",
        "criterion_id": f"c{index}",
        "verdict": verdict,
        "explanation": BULK[:1200],  # feedback.py caps explanations at 1200 chars
        "evidence_paths": ["a.py"],
    }


def large_snapshot(turns=20):
    result_context = {
        "binding": {"goal_id": "g", "scope_revision": 4, "package_id": "p", "result_commit": "h"},
        "plan": {"revision_id": PLAN_ID, "content_hash": "b" * 64, "plan": {"items": ["..."]}},
        "criterion_reviews": [review(i, "pass" if i % 3 else "fail") for i in range(12)],
        "steps": [step(i, "running" if i == 0 else "completed") for i in range(40)],
        "truncated": False,
        "owner_answer": {"text": "Да, продолжай", "restart_from_event_id": SOURCE_EVENT},
        "work_limits": {"max_cost": 50},
        "conversation": [turn(i) for i in range(turns)],
        "task_control": {
            "start_spec": START_SPEC,
            "next_item": NEXT_ITEM,
            "tasks": [active_task(), *(terminal_task(i) for i in range(30))],
        },
        "jobs": [*(job(i) for i in range(10)), job(99, "running")],
        "event": {"kind": "task_finished", "task_id": "active-task"},
        "pending_amendment": {"scope": "PENDING-AMENDMENT-MARKER"},
        "queued_amendment": None,
        "task_queue": [{"queue_id": "q1", "summary": "QUEUED-TASK-MARKER"}],
    }
    return LeadSnapshot(
        goal_id=uuid.uuid4(),
        project_id="pharos",
        lifecycle="active",
        version=7,
        fence_epoch=1,
        scope_revision=4,
        criteria=({"id": "c1", "description": "Маяк работает"},),
        satisfied_criteria=(),
        integration_branch="vuzol/pharos",
        current_package_id="p",
        current_package_status="running",
        integration_head_commit="h" * 40,
        request="PHAROS-REQUEST: построить маяк",
        scope_text="PHAROS-SCOPE",
        waiting_reason=None,
        owner_event={"kind": "owner_message", "text": "OWNER-EVENT-MARKER как дела?"},
        invocation_id=uuid.uuid4(),
        result_context=result_context,
        project_notebook=({"id": "n1", "text": "PROJECT-NOTE-MARKER", "created_at": "2026"},),
        global_notebook=({"id": "n2", "text": "GLOBAL-NOTE-MARKER", "created_at": "2026"},),
    )


def result_context_of(prompt):
    line = next(line for line in prompt.splitlines() if line.startswith("result_context: "))
    return json.loads(line.removeprefix("result_context: "))


def assert_essentials(prompt):
    for marker in (
        "PHAROS-REQUEST",
        "PHAROS-SCOPE",
        "OWNER-EVENT-MARKER",
        "PROJECT-NOTE-MARKER",
        "GLOBAL-NOTE-MARKER",
        "Маяк работает",
    ):
        assert marker in prompt
    context = result_context_of(prompt)
    control = context["task_control"]
    assert control["start_spec"] == START_SPEC
    assert control["next_item"] == NEXT_ITEM
    assert control["tasks"][0] == active_task()
    original = large_snapshot().result_context
    for key in (
        "binding",
        "plan",
        "owner_answer",
        "work_limits",
        "event",
        "pending_amendment",
        "queued_amendment",
        "task_queue",
    ):
        assert context[key] == original[key]
    # Active step and job stay whole.
    assert original["steps"][0] in context["steps"]
    assert original["jobs"][-1] in context["jobs"]
    # The most recent owner turn is always verbatim.
    assert original["conversation"][-1] in context["conversation"]
    return context


def assert_compacted(prompt, state):
    # Well under the provider input cap with room for the nudge/final appendix,
    # and far smaller than the raw snapshot.
    assert len(prompt) + 1_000 <= CHAT_INPUT_CHARS
    assert len(prompt) < len(_prompt(state)) // 2
    assert result_context_of(prompt)["context_compaction"]["stage"] in {1, 2, 3}


def test_full_snapshot_is_large_enough_to_need_compaction():
    state = large_snapshot()
    assert len(_prompt(state)) > 60_000
    assert len(json.dumps(state.result_context, ensure_ascii=False)) > 60_000


def test_lead_request_compacts_under_budget_and_prepares_without_context_limit():
    state = large_snapshot()
    limits = HardLimits()
    request = lead_request(state, uuid.uuid4(), profile=profile(), limits=limits)
    prepared = prepare_request(request, profile(), limits, timeout_seconds=60)
    assert_compacted(prepared.original_input, state)
    assert prepared.max_input_tokens <= limits.provider_call_input_tokens
    context = assert_essentials(prepared.original_input)
    assert context["context_compaction"]["stage"] >= 1
    # Terminal tasks are concise: no bulky reasons or nested specs.
    done = [task for task in context["task_control"]["tasks"] if task["task_id"] != "active-task"]
    assert done and all("accept_spec" not in task for task in done)
    assert all("no_change_reason" not in task for task in done)
    assert done[0]["result_commit"] == f"{0:040d}"


def test_stage_one_summarizes_finished_work_and_keeps_counts():
    context = _compact_result_context(large_snapshot().result_context, 1)
    tasks = context["task_control"]["tasks"]
    assert len(tasks) == 31  # all tasks kept, terminal ones summarized
    assert "compacted_task_count" not in context["task_control"]
    assert len(context["steps"]) == 1 + 6
    assert context["steps_compacted_count"] == 33
    assert all("report" not in item for item in context["steps"][1:])
    assert context["steps"][1]["review_verdict"] == "pass"
    assert len(context["jobs"]) == 4 + 1
    assert context["jobs_compacted_count"] == 6
    # Jobs stay oldest-first and the latest finished ones are retained.
    assert [item["id"][:8] for item in context["jobs"]] == [
        "00000006",
        "00000007",
        "00000008",
        "00000009",
        "00000099",
    ]
    assert context["jobs"][-1] == job(99, "running")
    assert len(context["conversation"]) == 20  # conversation untouched in stage 1


def test_stage_two_keeps_recent_turns_and_marks_omitted_ones():
    turns = large_snapshot().result_context["conversation"]
    context = _compact_result_context(large_snapshot().result_context, 2)
    conversation = context["conversation"]
    assert conversation[0] == {"omitted_earlier_turns": 12}
    assert [t["text"][:8] for t in conversation[1:]] == [t["text"][:8] for t in turns[-8:]]
    assert conversation[-4:] == turns[-4:]
    assert all(len(t["text"]) <= 500 for t in conversation[1:5])


def test_stage_three_keeps_only_the_latest_and_failing_items():
    original = large_snapshot().result_context
    context = _compact_result_context(original, 3)
    control = context["task_control"]
    assert [task["task_id"] for task in control["tasks"]] == [
        "active-task",
        "done-0",
        "done-1",
        "done-2",
    ]
    assert control["compacted_task_count"] == 27
    assert control["start_spec"] == START_SPEC and control["next_item"] == NEXT_ITEM
    assert context["conversation"] == [
        {"omitted_earlier_turns": 18},
        *original["conversation"][-2:],
    ]
    assert len(context["steps"]) == 1 + 2
    assert len(context["jobs"]) == 2 + 1
    verdicts = [item["verdict"] for item in context["criterion_reviews"]]
    assert verdicts.count("fail") == 4  # every failing review survives
    assert len(verdicts) == 5
    assert context["criterion_reviews_compacted_count"] == 7
    assert all(len(item["explanation"]) <= 400 for item in context["criterion_reviews"])


def test_compaction_is_pure_and_deterministic():
    state = large_snapshot()
    before = copy.deepcopy(state.result_context)
    first = _bounded_prompt(state, profile(), HardLimits())
    assert _bounded_prompt(state, profile(), HardLimits()) == first
    assert state.result_context == before


def test_small_snapshot_prompt_is_unchanged():
    state = large_snapshot(turns=2)
    small = replace(
        state,
        result_context={
            **state.result_context,
            "steps": [],
            "jobs": [],
            "criterion_reviews": [],
            "task_control": {"start_spec": START_SPEC, "next_item": NEXT_ITEM, "tasks": []},
        },
    )
    assert _bounded_prompt(small, profile(), HardLimits()) == _prompt(small)
    assert "context_compaction" not in _bounded_prompt(small, profile(), HardLimits())


def tokens_with_reserve(prompt, limits):
    # Mirrors _prompt_fits: prompt + appendix reserve + tool-round bytes, plus output.
    input_bytes = len(prompt.encode()) + 2_000 + limits.lead_tool_total_bytes
    return (input_bytes + 2) // 3 + 1500 + 2000


def test_tight_model_context_falls_back_to_maximal_compaction():
    state = large_snapshot()
    limits = HardLimits()
    stage_two = tokens_with_reserve(_compacted_prompt(state, 2), limits)
    stage_three = tokens_with_reserve(_compacted_prompt(state, 3), limits)
    assert stage_three < stage_two
    tight = profile(context_limit=stage_three)
    request = lead_request(state, uuid.uuid4(), profile=tight, limits=limits)
    prepared = prepare_request(request, tight, limits, timeout_seconds=60)
    context = assert_essentials(prepared.original_input)
    assert context["context_compaction"]["stage"] == 3


def test_oversized_essentials_still_fail_with_lead_context_limit():
    # A 40k-char Cyrillic request is ~27k tokens on its own: no compaction helps.
    state = replace(large_snapshot(), request="я" * 40_000)
    limits = HardLimits()
    small = profile(context_limit=20_000)
    request = lead_request(state, uuid.uuid4(), profile=small, limits=limits)
    assert result_context_of(request.original_input)["context_compaction"]["stage"] == 3
    with pytest.raises(LeadModelUnavailable, match="lead_context_limit"):
        prepare_request(request, small, limits, timeout_seconds=60)


@pytest.mark.anyio
async def test_provider_lead_model_reports_context_limit_for_oversized_essentials(monkeypatch):
    script = Scripted()
    monkeypatch.setattr("vuzol.leadership.provider_model.invoke", script.invoke)
    model = ProviderLeadModel(
        AsyncMock(), profile(context_limit=20_000), AsyncMock(), limits=HardLimits()
    )
    with pytest.raises(LeadModelUnavailable, match="lead_context_limit"):
        await model.decide(replace(large_snapshot(), request="я" * 40_000))
    assert not script.requests


class Scripted:
    def __init__(self):
        self.requests = []

    async def invoke(self, factory, profile, adapter, request, *, purpose, limits, round=0):
        self.requests.append(request)
        return ProviderResult(
            status=ProviderResultStatus.SUCCEEDED,
            structured_output={"reply": "Работаю дальше", "commands": []},
            usage=NormalizedUsage(
                input_tokens=2, output_tokens=3, duration_ms=4, cost_units=Decimal("0.1")
            ),
            adapter_version="scripted",
        )


@pytest.mark.anyio
async def test_provider_lead_model_decides_on_a_long_goal(monkeypatch):
    script = Scripted()
    monkeypatch.setattr("vuzol.leadership.provider_model.invoke", script.invoke)
    model = ProviderLeadModel(AsyncMock(), profile(), AsyncMock(), limits=HardLimits())
    # A waiting_approval task is not terminal, so no nudge round is triggered.
    state = large_snapshot()
    decision = await model.decide(state)
    assert decision.reply == "Работаю дальше"
    assert len(script.requests) == 1
    request = script.requests[0]
    assert_compacted(request.original_input, state)
    assert_essentials(request.original_input)
    assert request.max_input_tokens <= HardLimits().provider_call_input_tokens


def test_soft_target_is_used_when_stage_one_is_enough():
    # Only finished work is bulky here, so summarizing it reaches the soft target.
    state = large_snapshot(turns=2)
    state = replace(
        state,
        result_context={
            **state.result_context,
            "criterion_reviews": [],
            "steps": [step(i) for i in range(1, 40)],
            "jobs": [job(i) for i in range(10)],
        },
    )
    assert len(_prompt(state)) > 60_000
    prompt = _bounded_prompt(state, profile(), HardLimits())
    assert len(prompt) <= LEAD_PROMPT_SOFT_CHARS
    context = result_context_of(prompt)
    assert context["context_compaction"]["stage"] == 1
    assert context["task_control"]["start_spec"] == START_SPEC
    assert context["task_control"]["next_item"] == NEXT_ITEM
    assert context["task_control"]["tasks"][0] == active_task()
    assert context["conversation"] == state.result_context["conversation"]
