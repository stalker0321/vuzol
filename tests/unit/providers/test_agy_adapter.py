"""Antigravity always uses the official CLI with stdin, never an OAuth relay."""

import pytest

from vuzol.providers.agy import canonical_agy_argv


@pytest.mark.parametrize("effort", [None, "none", "low", "medium", "high", "xhigh", "max"])
def test_agy_flags(effort):
    argv = canonical_agy_argv(
        "gemini", reasoning_effort=effort, read_only=True, output_json_schema={"type": "object"}
    )
    assert argv[:4] == ("agy", "-p", "--output-format", "stream-json")
    assert "--disable-slash-commands" in argv and "plan" in argv
    assert "--json-schema" in argv
    assert "accept-edits" in canonical_agy_argv("gemini")
    assert ("--effort" in argv) == (effort is not None)
    with pytest.raises(ValueError):
        canonical_agy_argv("gemini", reasoning_effort="invalid")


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
