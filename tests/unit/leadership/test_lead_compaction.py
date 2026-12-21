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
    LEAD_INSTRUCTION_SOURCE,
    LEAD_SNAPSHOT_SOURCE,
    LEAD_SOFT_TARGET_RATIO,
    ProviderLeadModel,
    _bounded_prompt,
    _compact_result_context,
    _compacted_prompt,
    _input_tokens,
    _prompt,
    final_request,
    lead_request,
    lead_soft_token_target,
    prepare_request,
)
from vuzol.providers.domain import (
    NormalizedUsage,
    ProviderRequest,
    ProviderResult,
    ProviderResultStatus,
)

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


def history_of(prompt, key):
    line = next((line for line in prompt.splitlines() if line.startswith(f"{key}: ")), None)
    return [] if line is None else json.loads(line.removeprefix(f"{key}: "))


def full_text(request):
    """The rendered lead prompt: original_input followed by its lead_snapshot parts."""
    parts = [item.content for item in request.context if item.source == LEAD_SNAPSHOT_SOURCE]
    return (request.original_input or "") + "".join(parts)


def tokens(prompt):
    return _input_tokens(len(prompt.encode()))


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
    # Active step and job stay whole in the volatile result_context.
    assert original["steps"][0] in context["steps"]
    assert original["jobs"][-1] in context["jobs"]
    # The most recent owner turn is always verbatim, at the end of the history.
    assert history_of(prompt, "history_conversation")[-1] == original["conversation"][-1]
    return context


def assert_compacted(prompt, state):
    # Far smaller than the raw snapshot.
    assert len(prompt) < len(_prompt(state)) // 2
    assert result_context_of(prompt)["context_compaction"]["stage"] in {1, 2, 3}


def assert_request_shape(request):
    # The provider contract: original_input <= CHAT_INPUT_CHARS, <= 50 items of <= 20k.
    assert len(request.original_input or "") <= CHAT_INPUT_CHARS
    assert len(request.context) <= 50
    assert all(len(item.content) <= 20_000 for item in request.context)
    # A persisted request must validate again on replay.
    ProviderRequest.model_validate(request.model_dump())


def test_full_snapshot_is_large_enough_to_need_compaction():
    state = large_snapshot()
    assert len(json.dumps(state.result_context, ensure_ascii=False)) > 60_000
    # Even the raised 150k-token lead limit cannot take this goal whole.
    assert tokens(_prompt(state)) > HardLimits().lead_call_input_tokens


def test_lead_request_compacts_under_budget_and_prepares_without_context_limit():
    state = large_snapshot()
    limits = HardLimits()
    request = lead_request(state, uuid.uuid4(), profile=profile(), limits=limits)
    prepared = prepare_request(request, profile(), limits, timeout_seconds=60)
    assert_request_shape(prepared)
    prompt = full_text(prepared)
    assert_compacted(prompt, state)
    assert prepared.max_input_tokens <= limits.lead_call_input_tokens
    context = assert_essentials(prompt)
    assert context["context_compaction"]["stage"] >= 1
    # Terminal tasks moved to the history, concise: no bulky reasons or nested specs.
    assert [task["task_id"] for task in context["task_control"]["tasks"]] == ["active-task"]
    done = history_of(prompt, "history_completed_tasks")
    assert done and all("accept_spec" not in task for task in done)
    assert all("no_change_reason" not in task for task in done)
    # Oldest first: task_context lists done-0 as the newest.
    assert done[-1]["task_id"] == "done-0"
    assert done[-1]["result_commit"] == f"{0:040d}"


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
    assert_request_shape(request)
    assert_compacted(full_text(request), state)
    assert_essentials(full_text(request))
    assert request.max_input_tokens <= HardLimits().lead_call_input_tokens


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
    stage_one = tokens(_compacted_prompt(state, 1))
    # A lead limit whose 75% soft target sits just above stage 1 (no tool reserve).
    limits = HardLimits(
        lead_call_input_tokens=int(stage_one / LEAD_SOFT_TARGET_RATIO) + 10, lead_tool_rounds=0
    )
    target = lead_soft_token_target(None, limits)
    assert stage_one <= target < tokens(_prompt(state))
    prompt = _bounded_prompt(state, None, limits)
    assert tokens(prompt) <= target
    context = result_context_of(prompt)
    assert context["context_compaction"]["stage"] == 1
    assert context["task_control"]["start_spec"] == START_SPEC
    assert context["task_control"]["next_item"] == NEXT_ITEM
    assert context["task_control"]["tasks"][0] == active_task()
    assert history_of(prompt, "history_conversation") == state.result_context["conversation"]


# --- 150k lead limit, 75% soft target, split prompts -------------------------------


def ascii_turn(index):
    # ~2,000 ASCII characters: one token per ~3 bytes in the lead estimate.
    return {
        "role": "owner" if index % 2 else "lead",
        "text": f"turn-{index}: " + ("long ascii history " * 110)[:1990],
    }


def long_history_snapshot(turns=145):
    """A goal whose only bulk is its append-only conversation: ~105k tokens at 145 turns."""
    state = large_snapshot(turns=0)
    return replace(
        state,
        result_context={
            **state.result_context,
            "criterion_reviews": [],
            "steps": [],
            "jobs": [],
            "conversation": [ascii_turn(i) for i in range(turns)],
            # A task awaiting acceptance: nothing is startable, so no nudge round.
            "task_control": {
                "start_spec": START_SPEC,
                "next_item": NEXT_ITEM,
                "tasks": [active_task()],
            },
        },
    )


def test_lead_limit_defaults_to_150k_and_is_capped_by_the_model_context():
    limits = HardLimits()
    assert limits.lead_call_input_tokens == 150_000
    assert limits.provider_call_input_tokens == 100_000
    assert lead_soft_token_target(profile(context_limit=262_144), limits) == 112_500
    assert lead_soft_token_target(None, limits) == 112_500
    # A tight model context: (20,000 - 2,000 output) * 0.75.
    assert lead_soft_token_target(profile(context_limit=20_000), limits) == 13_500


def test_prompt_below_the_soft_target_is_split_but_never_compacted():
    state = long_history_snapshot()
    raw = _prompt(state)
    limits = HardLimits()
    model = profile(context_limit=262_144)
    # Above the old 100k provider cap and 90k-character field, below 75% of 150k.
    assert len(raw) > 120_000
    assert limits.provider_call_input_tokens < tokens(raw) <= lead_soft_token_target(model, limits)
    assert _bounded_prompt(state, model, limits) == raw
    request = lead_request(state, uuid.uuid4(), profile=model, limits=limits)
    prepared = prepare_request(request, model, limits, timeout_seconds=60)
    assert_request_shape(prepared)
    assert prepared.max_input_tokens > limits.provider_call_input_tokens
    assert prepared.max_input_tokens <= limits.lead_call_input_tokens
    # The stable head stays in original_input; the rest follows in fixed-size parts.
    assert len(prepared.original_input) == 88_000
    assert raw.startswith(prepared.original_input)
    assert {item.source for item in prepared.context} == {LEAD_SNAPSHOT_SOURCE}
    assert [item.reference for item in prepared.context] == [
        f"part:{index}" for index in range(len(prepared.context))
    ]
    assert all(len(item.content) == 20_000 for item in prepared.context[:-1])
    assert full_text(prepared) == raw
    assert "context_compaction" not in result_context_of(raw)


def test_normal_sized_prompt_stays_whole_in_original_input():
    state = large_snapshot(turns=2)
    request = lead_request(state, uuid.uuid4(), profile=profile(), limits=HardLimits())
    assert request.context == ()
    assert request.original_input == _bounded_prompt(state, profile(), HardLimits())


def test_final_request_on_a_split_prompt_appends_a_context_item():
    limits = HardLimits()
    request = lead_request(long_history_snapshot(), uuid.uuid4(), profile=profile(), limits=limits)
    final = prepare_request(final_request(request), profile(), limits, timeout_seconds=60)
    assert_request_shape(final)
    # The head and parts are untouched (cache-stable); the instruction comes last.
    assert final.original_input == request.original_input
    assert final.context[:-1] == request.context
    assert final.context[-1].source == LEAD_INSTRUCTION_SOURCE
    assert "decide now" in final.context[-1].content.lower()


def test_final_request_without_room_in_original_input_uses_a_context_item():
    request = lead_request(large_snapshot(turns=2), uuid.uuid4(), profile=profile())
    full = request.model_copy(update={"original_input": "я" * (CHAT_INPUT_CHARS - 10)})
    final = final_request(full)
    assert_request_shape(final)
    assert final.original_input == full.original_input
    assert final.context[-1].source == LEAD_INSTRUCTION_SOURCE
    # A small prompt still gets the instruction appended in place, as before.
    small = final_request(request)
    assert small.context == () and small.original_input.endswith("tools are disallowed.")


def test_prompt_above_the_soft_target_is_compacted():
    state = long_history_snapshot()
    # A 120k lead limit puts the soft target (90k) below this ~105k-token prompt;
    # summarizing finished work (stage 1) is not enough, trimming old turns is.
    limits = HardLimits(lead_call_input_tokens=120_000)
    assert tokens(_prompt(state)) > lead_soft_token_target(profile(), limits)
    prompt = _bounded_prompt(state, profile(), limits)
    assert result_context_of(prompt)["context_compaction"]["stage"] == 2
    turns = history_of(prompt, "history_conversation")
    assert turns[0] == {"omitted_earlier_turns": 145 - 8}
    assert turns[-1] == state.result_context["conversation"][-1]


def test_prompt_above_the_150k_cap_is_compacted_and_still_prepares():
    state = long_history_snapshot(turns=260)
    limits = HardLimits()
    assert tokens(_prompt(state)) > limits.lead_call_input_tokens
    request = lead_request(state, uuid.uuid4(), profile=profile(), limits=limits)
    prepared = prepare_request(request, profile(), limits, timeout_seconds=60)
    assert_request_shape(prepared)
    assert result_context_of(full_text(prepared))["context_compaction"]["stage"] == 2


class ToolScript:
    def __init__(self, *payloads):
        self.payloads = list(payloads)
        self.requests = []

    async def invoke(self, factory, profile, adapter, request, *, purpose, limits, round=0):
        self.requests.append(request)
        return ProviderResult(
            status=ProviderResultStatus.SUCCEEDED,
            structured_output=self.payloads.pop(0),
            usage=NormalizedUsage(
                input_tokens=2, output_tokens=3, duration_ms=4, cost_units=Decimal("0.1")
            ),
            adapter_version="scripted",
        )


@pytest.mark.anyio
async def test_tool_rounds_on_a_split_prompt_never_overflow_the_request(monkeypatch):
    read = {"tool_calls": [{"name": "read_status", "args": {}}]}
    script = ToolScript(read, read, read, {"reply": "Работаю дальше", "commands": []})
    monkeypatch.setattr("vuzol.leadership.provider_model.invoke", script.invoke)
    executor = AsyncMock(return_value={"lifecycle": "active", "notes": "x" * 6000})
    monkeypatch.setattr("vuzol.leadership.read_tools.execute_read", executor, raising=False)
    limits = HardLimits()
    model = ProviderLeadModel(
        AsyncMock(), profile(context_limit=262_144), AsyncMock(), limits=limits
    )
    state = long_history_snapshot()
    decision = await model.decide(state)
    assert decision.reply == "Работаю дальше"
    assert len(script.requests) == 4
    first = script.requests[0]
    parts = tuple(item for item in first.context if item.source == LEAD_SNAPSHOT_SOURCE)
    assert parts and full_text(first) == _prompt(state)
    for request in script.requests:
        assert_request_shape(request)
        assert request.max_input_tokens <= limits.lead_call_input_tokens
        # Every round resends the same head and parts first: a stable cached prefix.
        assert request.original_input == first.original_input
        assert request.context[: len(parts)] == parts
    last = script.requests[-1]
    assert last.context[-1].source == LEAD_INSTRUCTION_SOURCE
    assert "decide now" in last.context[-1].content.lower()
    assert any(item.source == "untrusted_lead_tool_result" for item in last.context)


# --- cache-friendly prefix ordering ------------------------------------------------


def common_prefix(first, second):
    size = 0
    for left, right in zip(first, second, strict=False):
        if left != right:
            break
        size += 1
    return size


def finished(index):
    return {"task_id": f"done-{index}", "status": "completed", "result_commit": f"{index:040d}"}


def turn_snapshot(*, second):
    """The same goal on two consecutive turns; turn 2 changes every volatile field,
    appends an owner turn and finishes the task that was waiting on turn 1."""
    current = {"task_id": "active-task", "status": "completed" if second else "waiting_approval"}
    tasks = [current, *(finished(i) for i in range(3))]  # newest first
    if second:
        tasks.insert(0, {"task_id": "next-task", "status": "running"})
    # The head moved on turn 2, so the finished job became stale.
    stale_job = {**job(1), "result_text": "короткий отчёт", "stale": second}
    live_job = {**job(2, "running"), "result_text": None}
    done_step = {"step_id": "step-1", "task_id": "done-0", "status": "completed", "summary": "ok"}
    return LeadSnapshot(
        goal_id=uuid.UUID(int=1),
        project_id="pharos",
        lifecycle="waiting" if second else "active",
        version=8 if second else 7,
        fence_epoch=1,
        scope_revision=4,
        criteria=({"id": "c1", "description": "Маяк работает"},),
        satisfied_criteria=("c1",) if second else (),
        integration_branch="vuzol/pharos",
        current_package_id="p",
        current_package_status="completed" if second else "running",
        integration_head_commit=("2" if second else "1") * 40,
        completed_package_count=2 if second else 1,
        request="PHAROS-REQUEST: построить маяк",
        scope_text="PHAROS-SCOPE",
        waiting_reason="plan_approval" if second else None,
        owner_event={"kind": "owner_message", "text": "второй вопрос" if second else "первый"},
        invocation_id=uuid.UUID(int=2 if second else 1),
        result_context={
            "binding": {"goal_id": "g", "package_id": "p", "result_commit": "h"},
            "event": {"kind": "task_finished" if second else "owner_message"},
            "conversation": [turn(i) for i in range(11 if second else 10)],
            "task_control": {"start_spec": START_SPEC, "next_item": NEXT_ITEM, "tasks": tasks},
            "steps": [done_step],
            "jobs": [stale_job, live_job],
        },
        project_notebook=({"id": "n1", "text": "PROJECT-NOTE-MARKER", "created_at": "2026"},),
        global_notebook=({"id": "n2", "text": "GLOBAL-NOTE-MARKER", "created_at": "2026"},),
        vocabulary=("маяк", "шина"),
        data_inputs=({"name": "beacons.csv", "bytes": 1024},),
        budget={"spent": 2.5 if second else 1.0, "reserved": 0.5, "cap": 10.0},
    )


def test_consecutive_turns_share_a_long_byte_identical_prefix():
    first_state, second_state = turn_snapshot(second=False), turn_snapshot(second=True)
    before = copy.deepcopy(second_state.result_context)
    first = full_text(lead_request(first_state, uuid.uuid4(), profile=profile()))
    second = full_text(lead_request(second_state, uuid.uuid4(), profile=profile()))
    assert second_state.result_context == before  # the snapshot is never mutated
    shared = common_prefix(first, second)
    # Instructions, goal, notebooks, vocabulary, data_inputs and every earlier
    # conversation turn are byte-identical; only the appended tail differs.
    for marker in (
        "Decide the next project-lead commands",
        "request: PHAROS-REQUEST",
        "scope: PHAROS-SCOPE",
        "criteria: c1: Маяк работает",
        "PROJECT-NOTE-MARKER",
        "vocabulary: ",
        "data_inputs (mounted",
        "turn-9: ",
    ):
        assert first.index(marker) < shared
    history = next(line for line in first.splitlines() if line.startswith("history_conversation"))
    assert shared >= first.index(history) + len(history) - 1
    assert shared / len(first) > 0.75
    # The volatile state comes after the history, in the stated order, result_context last.
    volatile = [
        "\npackage_id: ",
        "\nintegration_head: ",
        "\nlifecycle: ",
        "\npackage: ",
        "\nsatisfied: ",
        "\ncompleted_packages: ",
        "\nbudget: ",
        "\nwaiting: ",
        "\nowner_event: ",
        "\nresult_context: ",
    ]
    positions = [second.index(marker) for marker in volatile]
    assert positions == sorted(positions)
    assert second.index("\nhistory_completed_jobs: ") < positions[0]
    assert second.rindex("\n") == positions[-1]


def test_history_is_oldest_first_and_append_only_across_turns():
    first = _prompt(turn_snapshot(second=False))
    second = _prompt(turn_snapshot(second=True))
    tasks_one = history_of(first, "history_completed_tasks")
    tasks_two = history_of(second, "history_completed_tasks")
    assert [task["task_id"] for task in tasks_one] == ["done-2", "done-1", "done-0"]
    # The newly finished task is appended; earlier entries are unchanged.
    assert tasks_two[:-1] == tasks_one
    assert tasks_two[-1]["task_id"] == "active-task"
    # Staleness follows the head and lives in the volatile tail, not in the history.
    assert history_of(first, "history_completed_jobs") == history_of(
        second, "history_completed_jobs"
    )
    assert "stale" not in history_of(second, "history_completed_jobs")[0]
    assert result_context_of(second)["history_stale_job_ids"] == [job(1)["id"]]
    assert "history_stale_job_ids" not in result_context_of(first)
    # Live work stays in the volatile result_context.
    context = result_context_of(second)
    assert [task["task_id"] for task in context["task_control"]["tasks"]] == ["next-task"]
    assert context["task_control"]["start_spec"] == START_SPEC
    assert [item["state"] for item in context["jobs"]] == ["running"]
    assert "conversation" not in context
