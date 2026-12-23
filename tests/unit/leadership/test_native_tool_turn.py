"""A lead decision with native reads, and every way back to JSON tool rounds."""

import shutil
import tempfile
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from tests.unit.leadership.test_tool_loop import FINAL, Scripted, profile, read, snapshot

from vuzol.config.models import LaunchMode
from vuzol.config.settings import HardLimits
from vuzol.leadership import provider_model
from vuzol.leadership.model import LeadModelUnavailable
from vuzol.leadership.provider_model import (
    NATIVE_PROMPT_REVISION,
    PROMPT_REVISION,
    ProviderLeadModel,
    decision_schema,
)
from vuzol.leadership.read_tools import pack_audits
from vuzol.providers.stream_cli import LEAD_NATIVE_TOOLS_KEY

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def root():
    path = Path(tempfile.mkdtemp(prefix="vz"))
    yield path
    shutil.rmtree(path, ignore_errors=True)


def reads(**state):
    audits = [{"round": 0, "call": 0, "name": "read_status", "args": {}, "result": {"ok": 1}}]
    return SimpleNamespace(
        **{"launched": True, "connected": True, **state},
        results=lambda round: pack_audits(audits, round),
    )


def model(monkeypatch, script, root, session, *, provider="claude", mode=LaunchMode.CLI, **limits):
    opened = []

    @asynccontextmanager
    async def open_session(*args, **kwargs):
        opened.append(kwargs)
        yield session

    monkeypatch.setattr(provider_model, "lead_read_session", open_session)
    monkeypatch.setattr(provider_model, "invoke", script.invoke)
    configured = profile().model_copy(update={"provider": provider, "launch_mode": mode})
    lead = ProviderLeadModel(
        AsyncMock(),
        configured,
        AsyncMock(),
        limits=HardLimits(**limits),
        timeout_seconds=60,
        native_tools_root=root,
    )
    return lead, opened


async def test_native_turn_is_one_request_with_the_final_schema(monkeypatch, root):
    script = Scripted(FINAL)
    lead, opened = model(monkeypatch, script, root, reads())
    decision = await lead.decide(snapshot())
    assert decision.reply == FINAL["reply"] and opened[0]["root"] == root
    (request,) = script.requests
    assert request.task_draft == {LEAD_NATIVE_TOOLS_KEY: True}
    assert request.output_json_schema == decision_schema(tools_allowed=False)
    assert request.prompt_revision == NATIVE_PROMPT_REVISION
    assert '"tool_calls"' not in request.original_input
    assert "read_status {} reads this goal's project state" in request.original_input
    # One session replaces four JSON rounds of 60 seconds each.
    assert request.timeout_seconds == 240


@pytest.mark.parametrize(
    "root_set,provider,mode,limits",
    [
        (False, "claude", LaunchMode.CLI, {}),
        (True, "pi", LaunchMode.CLI, {}),
        (True, "agy", LaunchMode.CLI, {}),
        (True, "codex", LaunchMode.CLI, {}),
        (True, "claude", LaunchMode.API, {}),
        (True, "claude", LaunchMode.CLI, {"lead_tool_rounds": 0}),
    ],
)
async def test_everything_else_never_opens_a_session(
    monkeypatch, root, root_set, provider, mode, limits
):
    script = Scripted(FINAL)
    lead, opened = model(
        monkeypatch,
        script,
        root if root_set else None,
        reads(),
        provider=provider,
        mode=mode,
        **limits,
    )
    await lead.decide(snapshot())
    assert not opened
    assert LEAD_NATIVE_TOOLS_KEY not in script.requests[0].task_draft
    assert script.requests[0].prompt_revision == PROMPT_REVISION
    assert script.requests[0].timeout_seconds == 60


async def test_pi_keeps_multi_round_json_tools(monkeypatch, root):
    monkeypatch.setattr("vuzol.leadership.read_tools.execute_read", AsyncMock(return_value={}))
    script = Scripted({"tool_calls": [read()]}, FINAL)
    lead, opened = model(monkeypatch, script, root, reads(), provider="pi")
    await lead.decide(snapshot())
    assert script.rounds == [0, 1] and not opened


async def test_unavailable_server_uses_json_rounds_from_the_start(monkeypatch, root):
    monkeypatch.setattr("vuzol.leadership.read_tools.execute_read", AsyncMock(return_value={}))
    script = Scripted({"tool_calls": [read()]}, FINAL)
    lead, _ = model(monkeypatch, script, root, None)
    await lead.decide(snapshot())
    assert script.rounds == [0, 1]
    assert script.requests[0].output_json_schema == decision_schema(tools_allowed=True)


@pytest.mark.parametrize("rounds,tools", [(3, True), (1, False)])
async def test_answer_from_a_cli_that_never_connected_is_redone(monkeypatch, root, rounds, tools):
    blind = {"commands": [], "reply": "blind"}
    script = Scripted(blind, FINAL)
    lead, _ = model(monkeypatch, script, root, reads(connected=False), lead_tool_rounds=rounds)
    source = snapshot()
    decision = await lead.decide(source)
    assert decision.reply == FINAL["reply"]
    assert decision.usage == {"cost_known": True, "cost_amount": 0.4}
    second = script.requests[1]
    assert second.task_id == uuid.uuid5(source.invocation_id, "lead:1")
    assert LEAD_NATIVE_TOOLS_KEY not in second.task_draft
    assert second.output_json_schema == decision_schema(tools_allowed=tools)


async def test_replayed_receipt_needs_no_connection(monkeypatch, root):
    script = Scripted(FINAL)
    lead, _ = model(monkeypatch, script, root, reads(launched=False, connected=False))
    assert (await lead.decide(snapshot())).reply == FINAL["reply"]
    assert script.rounds == [0]


async def test_nudge_leaves_native_mode_and_keeps_what_was_read(monkeypatch, root):
    monkeypatch.setattr(provider_model, "_startable", lambda snapshot: True)
    script = Scripted(FINAL, FINAL)
    lead, _ = model(monkeypatch, script, root, reads())
    await lead.decide(snapshot())
    nudge = script.requests[1]
    assert nudge.task_draft == {"lead_tools_exhausted": True, "lead_nudged": True}
    assert nudge.timeout_seconds == 60
    assert [item.source for item in nudge.context] == ["untrusted_lead_tool_result"]


async def test_native_session_cannot_return_json_tool_calls(monkeypatch, root):
    script = Scripted()

    async def invoke(*args, **kwargs):
        return SimpleNamespace(
            status=provider_model.ProviderResultStatus.SUCCEEDED,
            usage=SimpleNamespace(cost_units=None),
            structured_output={"tool_calls": [read()]},
            text=None,
        )

    lead, _ = model(monkeypatch, script, root, reads())
    monkeypatch.setattr(provider_model, "invoke", invoke)
    with pytest.raises(LeadModelUnavailable, match="lead_response_invalid"):
        await lead.decide(snapshot())
