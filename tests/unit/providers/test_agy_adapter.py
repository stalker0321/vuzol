"""Antigravity always uses the official CLI with stdin, never an OAuth relay."""

import pytest

from vuzol.providers.agy import canonical_agy_argv


@pytest.mark.parametrize("effort", [None, "none", "low", "medium", "high", "xhigh", "max"])
def test_agy_flags(effort):
    argv = canonical_agy_argv(
        "gemini", reasoning_effort=effort, read_only=True, output_json_schema={"type": "object"}
    )
    assert argv[:5] == ("agy", "--input-format", "stream-json", "--output-format", "stream-json")
    assert "--disable-slash-commands" in argv and "plan" in argv
    assert "--dangerously-skip-permissions" in argv
    assert "--json-schema" in argv
    assert "accept-edits" in canonical_agy_argv("gemini")
    assert ("--effort" in argv) == (effort is not None)
    with pytest.raises(ValueError):
        canonical_agy_argv("gemini", reasoning_effort="invalid")


@pytest.mark.anyio
async def test_agy_native_stream_json_envelope_result_and_tool_events():
    import json

    from tests.unit.providers.test_pi_adapter import Transport, profile, request
    from vuzol.providers.agy import AntigravityCliAdapter
    from vuzol.workflows.ports import CancellationContext

    stdout = "\n".join(
        map(
            json.dumps,
            [
                {"event": "init", "conversation_id": "conv-1", "init": {"model": "gemini-4-neon"}},
                {
                    "event": "step_update",
                    "step_update": {
                        "step_index": 2,
                        "state": "DONE",
                        "step_type": "tool",
                        "tool_name": "run_command",
                        "tool_info": {
                            "name": "run_command",
                            "parameters": {"CommandLine": "git status"},
                            "output": "Command exited with code 0.\n",
                        },
                    },
                },
                {
                    "event": "result",
                    "result": {
                        "conversation_id": "conv-1",
                        "status": "SUCCESS",
                        "response": "OK\n",
                        "usage": {
                            "input_tokens": 120,
                            "output_tokens": 15,
                            "cache_read_tokens": 40,
                        },
                        "finished_reason": "stop",
                    },
                },
            ],
        )
    )
    transport = Transport(stdout)
    result = await AntigravityCliAdapter(transport).execute(
        request(original_input="check repo"),
        profile().model_copy(update={"provider": "agy"}),
        CancellationContext(),
    )
    assert result.text == "OK\n"
    assert result.provider_session_id == "conv-1"
    assert result.finish_reason == "stop"
    assert result.usage.input_tokens == 120 and result.usage.output_tokens == 15
    assert result.usage.cached_tokens == 40
    assert len(result.tool_events) == 1
    assert result.tool_events[0].tool == "shell"
    assert result.tool_events[0].kind == "read"
    assert result.tool_events[0].succeeded is True
    assert transport.invocation is not None
    envelope = json.loads(transport.invocation.stdin)
    assert envelope["event"] == "user"
    assert json.loads(envelope["message"]["content"])["original_input"] == "check repo"


@pytest.mark.anyio
async def test_agy_native_error_result_raises():
    import json

    from tests.unit.providers.test_pi_adapter import Transport, profile, request
    from vuzol.providers.agy import AntigravityCliAdapter
    from vuzol.providers.domain import ProviderErrorCategory
    from vuzol.providers.errors import ProviderFailure
    from vuzol.workflows.ports import CancellationContext

    stdout = json.dumps(
        {
            "event": "result",
            "result": {
                "conversation_id": "conv-err",
                "status": "ERROR",
                "response": "",
                "error": "429 rate limit exceeded",
                "finished_reason": "error",
            },
        }
    )
    with pytest.raises(ProviderFailure) as caught:
        await AntigravityCliAdapter(Transport(stdout)).execute(
            request(), profile().model_copy(update={"provider": "agy"}), CancellationContext()
        )
    assert caught.value.category is ProviderErrorCategory.RATE_LIMITED


@pytest.mark.anyio
async def test_agy_terminal_usage_event_preserves_last_assistant_text():
    import json

    from tests.unit.providers.test_pi_adapter import Transport, profile, request
    from vuzol.providers.agy import AntigravityCliAdapter
    from vuzol.workflows.ports import CancellationContext

    stdout = "\n".join(
        map(
            json.dumps,
            [
                {"type": "message", "role": "assistant", "content": "earlier"},
                {"type": "message", "role": "assistant", "content": "final"},
                {
                    "type": "result",
                    "status": "success",
                    "usage": {"prompt_tokens": 9, "completion_tokens": 2, "cached_input_tokens": 3},
                },
            ],
        )
    )
    result = await AntigravityCliAdapter(Transport(stdout)).execute(
        request(), profile().model_copy(update={"provider": "agy"}), CancellationContext()
    )
    assert result.text == "final"
    assert result.usage.input_tokens == 9 and result.usage.output_tokens == 2
    assert result.usage.cached_tokens == 3
