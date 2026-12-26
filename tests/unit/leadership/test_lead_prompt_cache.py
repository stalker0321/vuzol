"""Consecutive lead requests share a prompt prefix that a provider cache can reuse."""

import json
import uuid
from itertools import pairwise
from os.path import commonprefix
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from tests.unit.leadership.test_tool_loop import FINAL, Scripted, model, read, snapshot

from vuzol.config.models import LaunchMode, ProviderProfileConfig, ProviderRole
from vuzol.leadership.model import LeadModelUnavailable
from vuzol.leadership.provider_model import decision_schema
from vuzol.providers.pi import PiCliAdapter
from vuzol.providers.ports import CodexProcessResult
from vuzol.workflows.ports import CancellationContext

pytestmark = pytest.mark.anyio
OUTPUT = Path(__file__).resolve().parents[2] / "fixtures/providers/pi/print-json-text.jsonl"


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(autouse=True)
def reads(monkeypatch):
    monkeypatch.setattr("vuzol.leadership.read_tools.execute_read", AsyncMock(return_value={}))


class Stdin:
    async def run(self, invocation, cancellation):
        self.text = invocation.stdin
        return CodexProcessResult(exit_code=0, stdout=OUTPUT.read_text(), stderr="", duration_ms=1)


async def envelope(request):
    """The text Pi reads for one lead request."""
    transport = Stdin()
    pi = ProviderProfileConfig(
        id="pi-a",
        provider="pi",
        model="kimi-k3",
        launch_mode=LaunchMode.CLI,
        credential_required=False,
        capabilities=frozenset(),
        concurrency_limit=1,
        cost_class="cheap",
        roles=frozenset({ProviderRole.LEAD}),
        supported_task_types=frozenset({"project_lead"}),
        runtime_identity="vuzol-pi-a",
        state_directory=Path("/var/lib/vuzol-provider-state/pi-test"),
    )
    # The prefix is what matters here, not whether the fixture answers the schema.
    sent = request.model_copy(update={"sandbox_reference": f"lead-turn:{uuid.uuid4()}"})
    try:
        await PiCliAdapter(transport).execute(sent, pi, CancellationContext())
    except Exception:
        assert transport.text
    return transport.text


async def test_tool_and_final_rounds_share_the_schema_and_instructions(monkeypatch):
    script = Scripted({"tool_calls": [read()]}, {"tool_calls": [read()]}, FINAL)
    await model(monkeypatch, script, lead_tool_rounds=2).decide(snapshot())
    assert script.requests[-1].task_draft["lead_tools_exhausted"] is True
    assert all(
        request.output_json_schema == decision_schema(tools_allowed=True)
        for request in script.requests
    )

    prompt = script.requests[0].original_input
    schema = json.dumps(script.requests[0].output_json_schema, ensure_ascii=False)
    instructions = json.dumps(prompt, ensure_ascii=False)[:-1]
    for before, after in pairwise([await envelope(request) for request in script.requests]):
        shared = commonprefix([before, after])
        assert schema in shared and instructions in shared


@pytest.mark.parametrize("limits", [{"lead_tool_rounds": 1}, {"lead_tool_calls_per_round": 1}])
async def test_a_tool_call_after_the_limit_is_still_refused(monkeypatch, limits):
    script = Scripted({"tool_calls": [read()] * 2}, {"tool_calls": [read()]})
    with pytest.raises(LeadModelUnavailable, match="lead_response_invalid"):
        await model(monkeypatch, script, **limits).decide(snapshot())
    assert script.rounds == [0, 1]
