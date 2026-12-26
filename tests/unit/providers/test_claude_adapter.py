"""Public CLI contract tests shared by the two stream-json harnesses."""

import json
from decimal import Decimal

import pytest

from tests.unit.providers.test_pi_adapter import Transport, profile, request
from vuzol.config.models import ProviderRole
from vuzol.leadership.provider_model import decision_schema
from vuzol.providers.agy import AntigravityCliAdapter
from vuzol.providers.claude import ClaudeCliAdapter, canonical_claude_argv
from vuzol.providers.domain import ProviderErrorCategory
from vuzol.providers.errors import ProviderFailure
from vuzol.providers.stream_cli import canonical_stream_argv
from vuzol.workflows.ports import CancellationContext


@pytest.fixture(params=[ClaudeCliAdapter, AntigravityCliAdapter])
def adapter_type(request):
    return request.param


def configured(adapter_type):
    return profile().model_copy(update={"provider": adapter_type.provider, "model": "model-v1"})


def test_claude_flags():
    argv = canonical_claude_argv(
        "sonnet", reasoning_effort="max", read_only=True, output_json_schema={"type": "object"}
    )
    assert argv[:4] == ("claude", "-p", "--output-format", "stream-json")
    assert "--verbose" in argv and "--disable-slash-commands" in argv
    assert argv[argv.index("--permission-mode") + 1] == "plan"
    assert json.loads(argv[-1]) == {"type": "object"}
    # Headless workers cannot answer permission prompts; the Docker sandbox is the boundary.
    writable = canonical_claude_argv("sonnet", read_only=False)
    assert writable[writable.index("--permission-mode") + 1] == "bypassPermissions"
    for provider, model, effort in [
        ("bad", "x", None),
        ("claude", " ", None),
        ("claude", "x", "none"),
    ]:
        with pytest.raises(ValueError):
            canonical_stream_argv(provider, model, reasoning_effort=effort)


@pytest.mark.anyio
async def test_result_usage_and_stdin(adapter_type):
    payload = {
        "type": "result",
        "result": "done",
        "usage": {
            "input_tokens": 9,
            "output_tokens": 3,
            "cache_read_input_tokens": 4,
            "cache_creation_input_tokens": 2,
        },
        "total_cost_usd": 0.125,
        "session_id": "s",
        "request_id": "r",
        "stop_reason": "stop",
    }
    transport = Transport("garbage\n[]\n" + json.dumps(payload))
    adapter = adapter_type(transport)
    result = await adapter.execute(
        request(original_input='$(untrusted)\n"text"'),
        configured(adapter_type),
        CancellationContext(),
    )
    assert result.text == "done" and result.usage.input_tokens == 9
    assert result.usage.output_tokens == 3 and result.usage.cached_tokens == 4
    assert result.usage.cache_creation_input_tokens == 2
    assert result.usage.cost_units == Decimal("0.125")
    assert result.provider_session_id == "s" and result.provider_request_id == "r"
    assert result.finish_reason == "stop" and result.usage.duration_ms == 12
    invocation = transport.invocation
    assert invocation is not None
    stdin_data = json.loads(invocation.stdin)
    if adapter_type is AntigravityCliAdapter:
        assert stdin_data["event"] == "user"
        stdin_data = json.loads(stdin_data["message"]["content"])
    assert stdin_data["original_input"] == '$(untrusted)\n"text"'
    assert "$(untrusted)" not in " ".join(invocation.argv)
    assert (await adapter.health(configured(adapter_type))).healthy


@pytest.mark.anyio
@pytest.mark.parametrize(
    "body",
    [
        {"type": "assistant", "message": {"content": [{"type": "text", "text": "ok"}, {}]}},
        {"role": "assistant", "content": "ok"},
        {"text": "ok", "usage": []},
        {
            "type": "result",
            "result": "ok",
            "usage": {"prompt_tokens": 5, "completion_tokens": 2, "cached_input_tokens": 1},
        },
    ],
)
async def test_assistant_and_json_fallback(adapter_type, body):
    result = await adapter_type(Transport(json.dumps(body, indent=2))).execute(
        request(), configured(adapter_type), CancellationContext()
    )
    assert result.text == "ok"


@pytest.mark.anyio
@pytest.mark.parametrize("text,direct", [("{}", None), ("ignored", {})])
async def test_structured(adapter_type, text, direct):
    body = {"type": "result", "result": text}
    if direct is not None:
        body["structured_output"] = direct
    transport = Transport(json.dumps(body))
    result = await adapter_type(transport).execute(
        request(output_json_schema={"type": "object"}),
        configured(adapter_type),
        CancellationContext(),
    )
    assert result.structured_output == {} and result.text is None
    assert transport.invocation is not None and "--json-schema" in transport.invocation.argv


@pytest.mark.anyio
@pytest.mark.parametrize(
    "stdout,schema",
    [
        ("junk", None),
        ("[]", None),
        ('{"type":"assistant","message":null}', None),
        ('{"type":"result","result":null}', None),
        ('{"type":"result","result":"[]"}', {"type": "object"}),
        ('{"type":"result","result":"bad"}', {"type": "object"}),
        ('{"type":"result","result":"{}"}', {"required": ["x"]}),
    ],
)
async def test_invalid_output(adapter_type, stdout, schema):
    with pytest.raises(ProviderFailure) as caught:
        await adapter_type(Transport(stdout)).execute(
            request(output_json_schema=schema), configured(adapter_type), CancellationContext()
        )
    assert caught.value.category is ProviderErrorCategory.INVALID_STRUCTURED_OUTPUT
    assert caught.value.usage.duration_ms == 12


@pytest.mark.anyio
@pytest.mark.parametrize(
    "message,category",
    [
        ("token expired", "authentication"),
        ("quota exhausted", "quota_exhausted"),
        ("429", "rate_limited"),
        ("timed out", "timeout"),
        ("context window exceeded", "context_too_large"),
        ("aborted", "cancelled"),
        ("invalid output", "invalid_structured_output"),
        ("something failed", "provider_unavailable"),
    ],
)
@pytest.mark.parametrize("exit_code", [0, 1])
async def test_errors_even_with_zero_exit(adapter_type, message, category, exit_code):
    transport = Transport(
        json.dumps(
            {"type": "result", "is_error": True, "result": message, "usage": {"input_tokens": 5}}
        ),
        exit_code=exit_code,
    )
    with pytest.raises(ProviderFailure) as caught:
        await adapter_type(transport).execute(
            request(), configured(adapter_type), CancellationContext()
        )
    assert caught.value.category.value == category
    assert caught.value.usage.input_tokens == 5
    assert message not in str(caught.value)


@pytest.mark.anyio
async def test_prelaunch_guards(adapter_type):
    transport = Transport("")
    adapter = adapter_type(transport)
    for changes, req in [
        ({"runtime_identity": None}, request()),
        ({}, request(sandbox_reference=None)),
        ({}, request(output_json_schema={"type": "bad"})),
    ]:
        with pytest.raises(ProviderFailure) as caught:
            await adapter.execute(
                req, configured(adapter_type).model_copy(update=changes), CancellationContext()
            )
        assert not caught.value.request_sent
    cancel = CancellationContext()
    cancel.request()
    with pytest.raises(ProviderFailure) as caught:
        await adapter.execute(request(), configured(adapter_type), cancel)
    assert caught.value.category is ProviderErrorCategory.CANCELLED
    assert transport.invocation is None


@pytest.mark.anyio
@pytest.mark.parametrize(
    "error", [RuntimeError("timed out"), RuntimeError("failed"), ValueError("bad")]
)
async def test_transport_failures(adapter_type, error):
    class Broken(Transport):
        async def run(self, invocation, cancellation):
            raise error

    with pytest.raises(ValueError if isinstance(error, ValueError) else ProviderFailure):
        await adapter_type(Broken("")).execute(
            request(), configured(adapter_type), CancellationContext()
        )


@pytest.mark.anyio
async def test_readonly_roles_and_tool_events(adapter_type):
    stdout = "\n".join(
        map(
            json.dumps,
            [
                {
                    "type": "assistant",
                    "message": {
                        "content": [
                            {
                                "type": "tool_use",
                                "name": "Read",
                                "id": "a",
                                "input": {"file_path": "x"},
                            }
                        ]
                    },
                },
                {
                    "type": "user",
                    "message": {
                        "content": [{"type": "tool_result", "tool_use_id": "a", "is_error": False}]
                    },
                },
                {"type": "result", "result": "ok"},
            ],
        )
    )
    for role in [ProviderRole.LEAD, ProviderRole.REVIEWER, ProviderRole.PLANNER]:
        transport = Transport(stdout)
        result = await adapter_type(transport).execute(
            request(role=role), configured(adapter_type), CancellationContext()
        )
        assert transport.invocation is not None and "plan" in transport.invocation.argv
        assert result.tool_events[0].succeeded and result.tool_events[0].kind == "read"


@pytest.mark.anyio
@pytest.mark.parametrize(
    "body",
    [
        {"type": "error", "error": {"category": "context_too_large"}},
        {"status": "cancelled"},
        {"status": "failed", "error": "authentication expired"},
    ],
)
async def test_error_shapes(adapter_type, body):
    with pytest.raises(ProviderFailure):
        await adapter_type(Transport(json.dumps(body))).execute(
            request(), configured(adapter_type), CancellationContext()
        )


@pytest.mark.anyio
async def test_cancellation_after_launch(adapter_type):
    class Cancelling(Transport):
        async def run(self, invocation, cancellation):
            cancellation.request()
            return await super().run(invocation, cancellation)

    with pytest.raises(ProviderFailure) as caught:
        await adapter_type(Cancelling('{"result":"done"}')).execute(
            request(), configured(adapter_type), CancellationContext()
        )
    assert caught.value.category is ProviderErrorCategory.CANCELLED


@pytest.mark.anyio
async def test_nonzero_stderr_and_tool_text_do_not_spoof_category(adapter_type):
    from vuzol.providers.ports import CodexProcessResult

    class Stderr(Transport):
        async def run(self, invocation, cancellation):
            return CodexProcessResult(1, "", "429 rate limit", 3)

    with pytest.raises(ProviderFailure) as caught:
        await adapter_type(Stderr("")).execute(
            request(), configured(adapter_type), CancellationContext()
        )
    assert caught.value.category is ProviderErrorCategory.RATE_LIMITED
    stdout = "\n".join(
        map(
            json.dumps,
            [
                {"type": "user", "message": {"content": "authentication expired"}},
                {"type": "result", "is_error": True, "result": "rate limit"},
            ],
        )
    )
    with pytest.raises(ProviderFailure) as caught:
        await adapter_type(Transport(stdout)).execute(
            request(), configured(adapter_type), CancellationContext()
        )
    assert caught.value.category is ProviderErrorCategory.RATE_LIMITED


def test_usage_numbers_are_finite_nonnegative():
    from vuzol.providers.stream_cli import _number

    for value in [True, -1, float("nan"), float("inf"), "1", None]:
        assert _number(value) is None
    assert _number(10**400) == 10**400
    assert _number(2.5) == 2


def test_claude_flattens_top_level_union_schema() -> None:
    schema = decision_schema(tools_allowed=True)
    argv = canonical_stream_argv("claude", "opus", output_json_schema=schema)
    flat = json.loads(argv[argv.index("--json-schema") + 1])
    assert flat["type"] == "object"
    assert not {"oneOf", "anyOf", "allOf"} & flat.keys()
    assert flat["$defs"] == schema["$defs"]
    assert {"reply", "commands", "tool_calls"} <= flat["properties"].keys()
    agy_argv = canonical_stream_argv("agy", "gemini", output_json_schema=schema)
    assert json.loads(agy_argv[agy_argv.index("--json-schema") + 1]) == schema


@pytest.mark.anyio
@pytest.mark.parametrize(
    "error,category,retryable",
    [
        (
            {
                "api_error_type": "invalid_request_error",
                "result": "API Error: 400 tools.7.custom.input_schema: input_schema does not "
                "support oneOf, allOf, or anyOf at the top level",
            },
            ProviderErrorCategory.PERMANENT_REQUEST,
            False,
        ),
        (
            {"result": "You have reached your usage limit"},
            ProviderErrorCategory.QUOTA_EXHAUSTED,
            True,
        ),
    ],
)
async def test_claude_classifies_error_text_not_usage_metadata(
    error: dict[str, str], category: ProviderErrorCategory, retryable: bool
) -> None:
    event = {"type": "result", "is_error": True, "usage": {"fallback_credit": None}, **error}
    with pytest.raises(ProviderFailure) as caught:
        await ClaudeCliAdapter(Transport(json.dumps(event), exit_code=1)).execute(
            request(), configured(ClaudeCliAdapter), CancellationContext()
        )
    assert caught.value.category is category
    assert caught.value.retryable is retryable


def test_lead_read_tools_leave_only_the_scoped_mcp_server():
    argv = canonical_stream_argv("claude", "opus", read_only=True, lead_read_tools=True)
    value = {
        flag: argv[argv.index(flag) + 1]
        for flag in argv
        if flag.startswith("--") and flag not in {"--allowedTools", "--strict-mcp-config"}
    }
    assert value["--tools"] == ""
    assert value["--permission-mode"] == "plan"
    assert argv[argv.index("--allowedTools") + 1] == "mcp__vuzol_lead"
    assert "--strict-mcp-config" in argv
    assert json.loads(value["--mcp-config"]) == {
        "mcpServers": {
            "vuzol_lead": {
                "type": "stdio",
                "command": "/usr/bin/python3",
                "args": ["-I", "-S", "/lead-tools/relay.py"],
            }
        }
    }
    plain = canonical_stream_argv("claude", "opus", read_only=True)
    assert not {"--tools", "--mcp-config", "--allowedTools"} & set(plain)


@pytest.mark.parametrize("provider,read_only", [("claude", False), ("agy", True)])
def test_lead_read_tools_require_read_only_claude(provider, read_only):
    with pytest.raises(ValueError, match="read-only claude"):
        canonical_stream_argv(provider, "m", read_only=read_only, lead_read_tools=True)
