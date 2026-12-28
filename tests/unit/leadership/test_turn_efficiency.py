"""Repeated reads cost a hint, not a second copy, and every lead turn logs what it spent."""

import json
import logging
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from tests.unit.leadership.test_tool_loop import FINAL, Scripted, model, read, results, snapshot

from vuzol.leadership import provider_model
from vuzol.leadership.model import LeadModelUnavailable
from vuzol.leadership.provider_model import PROMPT_REVISION
from vuzol.leadership.read_tools import MIN_RESULT_BYTES, pack_audits
from vuzol.providers.domain import NormalizedUsage
from vuzol.providers.stream_cli import LEAD_NATIVE_TOOLS_KEY

pytestmark = pytest.mark.anyio

HINT = {"hint": "already read earlier in this turn — use the result above"}


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def executor(monkeypatch):
    execute = AsyncMock(return_value={"content": "large file"})
    monkeypatch.setattr("vuzol.leadership.read_tools.execute_read", execute)
    return execute


@pytest.fixture
def events(caplog):
    caplog.set_level(logging.INFO, logger="vuzol.leadership.turn_efficiency")
    return lambda: [r for r in caplog.records if getattr(r, "event", "") == "lead.turn_efficiency"]


@pytest.mark.parametrize("same_round", [True, False])
async def test_an_identical_read_runs_once_and_then_returns_a_hint(
    monkeypatch, executor, same_round
):
    call = read("read_file", path="a.py", start_line=1)
    # Key order and a spelled-out default do not make it another read.
    again = read("read_file", start_line=1, ref=None, path="a.py")
    rounds = [[call, again]] if same_round else [[call], [again]]
    script = Scripted(*[{"tool_calls": calls} for calls in rounds], FINAL)
    await model(monkeypatch, script).decide(snapshot())

    executor.assert_awaited_once()
    first, second = results(script.requests[-1])
    assert first["result"] == {"content": "large file"} and "duplicate" not in first
    assert second["result"] == HINT and second["duplicate"] is True
    assert second["result_bytes"] <= MIN_RESULT_BYTES and not second["truncated"]


async def test_other_arguments_or_another_tool_still_execute(monkeypatch, executor):
    calls = [
        read("read_file", path="a.py"),
        read("read_file", path="b.py"),
        read("read_file", path="a.py", start_line=50),
        read("list_files", path="a.py"),
    ]
    script = Scripted({"tool_calls": calls}, FINAL)
    await model(monkeypatch, script).decide(snapshot())
    assert executor.await_count == 4
    assert not any("duplicate" in audit for audit in results(script.requests[-1]))


async def test_a_failed_read_may_be_repeated(monkeypatch, executor):
    executor.side_effect = [{"error": "git_timeout"}, {"content": "now it works"}]
    script = Scripted({"tool_calls": [read("git_inspect")] * 3}, FINAL)
    await model(monkeypatch, script).decide(snapshot())
    assert executor.await_count == 2
    assert [a["result"] for a in results(script.requests[-1])] == [
        {"error": "git_timeout"},
        {"content": "now it works"},
        HINT,
    ]


async def test_a_new_turn_reads_again(monkeypatch, executor):
    for _ in range(2):
        await model(monkeypatch, Scripted({"tool_calls": [read()]}, FINAL)).decide(snapshot())
    assert executor.await_count == 2


async def test_overlong_valid_arguments_do_not_break_the_turn(monkeypatch, executor):
    call = read("list_files", path="x" * 3000)
    script = Scripted({"tool_calls": [call]}, {"tool_calls": [read()]}, FINAL)
    decision = await model(monkeypatch, script).decide(snapshot())
    assert decision.reply == FINAL["reply"] and executor.await_count == 2


async def test_each_turn_logs_one_content_free_event(monkeypatch, executor, events):
    private = read("recall", query="private topic")
    malformed = read("recall", query=3)
    script = Scripted(
        {"tool_calls": [private, private, malformed]}, {"tool_calls": [read()]}, FINAL
    )
    source = snapshot()
    await model(monkeypatch, script).decide(source)

    (record,) = events()
    logged = {k: v for k, v in vars(record).items() if k not in vars(logging.makeLogRecord({}))}
    assert logged.pop("wall_time_ms") >= 0
    logged.pop("message", None)  # Added by the capturing handler's formatter.
    assert logged == {
        "event": "lead.turn_efficiency",
        "turn_id": None,
        "goal_id": str(source.goal_id),
        "project_id": "demo",
        "profile_id": "lead",
        "provider": "openai-compatible",
        "prompt_revision": PROMPT_REVISION,
        "rounds": 3,
        "tool_calls_executed": 2,
        "duplicate_calls_suppressed": 1,
        "input_tokens": 6,
        "cache_read_tokens": None,
        "cache_creation_tokens": None,
        "output_tokens": 9,
        "resumed": False,
    }
    text = json.dumps(logged)
    assert "private topic" not in text and FINAL["reply"] not in text


async def test_cache_tokens_are_summed_over_the_rounds_that_report_them(
    monkeypatch, executor, events
):
    script = Scripted({"tool_calls": [read()]}, FINAL)
    usages = [
        NormalizedUsage(input_tokens=5, cache_creation_input_tokens=100, duration_ms=1),
        NormalizedUsage(input_tokens=7, cached_tokens=100, output_tokens=2, duration_ms=1),
    ]
    lead = model(monkeypatch, script)

    async def invoke(*args, **kwargs):
        result = await script.invoke(*args, **kwargs)
        return result.model_copy(update={"usage": usages.pop(0)})

    monkeypatch.setattr(provider_model, "invoke", invoke)
    await lead.decide(snapshot())
    (record,) = events()
    assert (record.input_tokens, record.output_tokens) == (12, 2)
    assert (record.cache_read_tokens, record.cache_creation_tokens) == (100, 100)


async def test_a_turn_without_a_decision_logs_nothing(monkeypatch, executor, events):
    script = Scripted({"tool_calls": [read()]})
    lead = model(monkeypatch, script)
    executor.side_effect = LeadModelUnavailable("lead_model_unavailable")
    with pytest.raises(LeadModelUnavailable):
        await lead.decide(snapshot())
    assert not events()


@pytest.mark.parametrize("launched,counts", [(True, (1, 1)), (False, (None, None))])
async def test_native_reads_are_counted_and_unknown_ones_are_not_zero(
    monkeypatch, events, launched, counts
):
    audits = [
        {"name": "read_status", "args": {}, "result": {"ok": 1}},
        {"name": "read_status", "args": {}, "result": HINT, "duplicate": True},
    ]
    reads = SimpleNamespace(
        launched=launched, connected=launched, results=lambda round: pack_audits(audits, round)
    )
    script = Scripted(FINAL, costs=[Decimal("0.1")])
    lead = model(monkeypatch, script)
    request = provider_model.lead_request(snapshot(), snapshot().goal_id).model_copy(
        update={"task_draft": {LEAD_NATIVE_TOOLS_KEY: True}}
    )
    # Unlaunched: the answer is replayed from the receipt of an interrupted attempt.
    monkeypatch.setattr(lead, "_stored_request", AsyncMock(return_value=request))
    await lead._decide(snapshot(), reads)
    (record,) = events()
    assert (record.tool_calls_executed, record.duplicate_calls_suppressed) == counts
    assert record.resumed is True and record.rounds == 1
