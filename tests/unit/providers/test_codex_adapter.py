"""Codex adapter tests (split for cohesion)."""

from __future__ import annotations

from ._test_providers_helpers import (
    CancellationContext,
    CodexCliAdapter,
    CodexInvocation,
    CodexProcessResult,
    FakeCodexTransport,
    LaunchMode,
    NormalizedUsage,
    Path,
    ProviderErrorCategory,
    ProviderFailure,
    StaticCodexTransport,
    codex_jsonl,
    codex_profile,
    codex_request,
    json,
    profile,
    provider_request,
    pytest,
)


@pytest.mark.anyio
async def test_codex_discussion_reply_over_4000_keeps_real_usage(tmp_path: Path) -> None:
    from vuzol.discussion.agent import DiscussionAgentReply

    payload = {"reply": "я" * 4337}
    transport = StaticCodexTransport(codex_jsonl(json.dumps(payload)), duration_ms=73)
    result = await CodexCliAdapter(transport).execute(
        codex_request(schema=DiscussionAgentReply.model_json_schema()),
        codex_profile(tmp_path),
        CancellationContext(),
    )
    assert result.structured_output == payload
    assert result.usage.input_tokens == 143 and result.usage.output_tokens == 17


@pytest.mark.anyio
async def test_codex_adapter_uses_isolated_identity_without_auth_copy(tmp_path: Path) -> None:
    transport = FakeCodexTransport()
    configured = profile(
        "codex-a",
        provider="codex",
        api_base_url=None,
        launch_mode=LaunchMode.CLI,
        credential_reference=None,
        credential_required=False,
        runtime_identity="vuzol-codex-a",
        state_directory=tmp_path / "codex-a",
    )

    result = await CodexCliAdapter(transport).execute(
        provider_request().model_copy(
            update={"sandbox_reference": "worktree:00000000-0000-0000-0000-000000000001"}
        ),
        configured,
        CancellationContext(),
    )

    assert result.text == "safe result"
    invocation = transport.invocations[0]
    assert invocation.runtime_identity == "vuzol-codex-a"
    assert invocation.state_directory == str(tmp_path / "codex-a")
    assert "auth.json" not in invocation.stdin
    assert "--sandbox" not in invocation.argv
    assert "--ignore-rules" in invocation.argv
    assert 'approval_policy="never"' in invocation.argv
    assert 'default_permissions="vuzol-reader"' in invocation.argv
    assert '"/workspace"="read"' in " ".join(invocation.argv)
    assert '"/artifacts"' not in " ".join(invocation.argv)
    assert '"/codex-home/auth.json"="none"' in " ".join(invocation.argv)
    assert '"/codex-home/tmp/arg0"="read"' in " ".join(invocation.argv)
    assert "network={enabled=false}" in " ".join(invocation.argv)
    assert invocation.argv[-3:] == ("--cd", "/workspace", "-")


@pytest.mark.anyio
async def test_codex_adapter_accepts_versioned_jsonl(tmp_path: Path) -> None:
    class JsonlTransport:
        async def run(
            self, invocation: CodexInvocation, cancellation: CancellationContext
        ) -> CodexProcessResult:
            del invocation, cancellation
            return CodexProcessResult(
                0,
                "\n".join(
                    (
                        json.dumps(
                            {
                                "type": "item.completed",
                                "item": {"type": "agent_message", "text": "done"},
                            }
                        ),
                        json.dumps(
                            {
                                "type": "turn.completed",
                                "usage": {"input_tokens": 4, "output_tokens": 2},
                            }
                        ),
                    )
                ),
                "",
                2,
            )

    configured = profile(
        "codex-a",
        provider="codex",
        api_base_url=None,
        launch_mode=LaunchMode.CLI,
        credential_reference=None,
        credential_required=False,
        runtime_identity="codex-a",
        state_directory=tmp_path / "codex-a",
    )
    result = await CodexCliAdapter(JsonlTransport()).execute(
        provider_request().model_copy(
            update={"sandbox_reference": "worktree:00000000-0000-0000-0000-000000000001"}
        ),
        configured,
        CancellationContext(),
    )
    assert result.text == "done" and result.usage.input_tokens == 4


@pytest.mark.anyio
async def test_codex_structured_jsonl_promotes_final_typed_object(tmp_path: Path) -> None:
    payload = {
        "schema_version": "step09a-worker-edit-report.v1",
        "experiment_id": "mvp-canary",
        "task_id": "latest-inspect",
        "attempt": 1,
        "claimed_complete": True,
        "implementation_summary": "Implemented the requested change.",
        "limitations": [],
        "failure_classification": None,
        "usage": {
            "input_tokens": None,
            "cached_input_tokens": None,
            "output_tokens": None,
            "reasoning_tokens": None,
            "unavailable_reason": "provider report is non-authoritative",
        },
    }
    transport = StaticCodexTransport(codex_jsonl(json.dumps(payload)), duration_ms=73)
    result = await CodexCliAdapter(transport).execute(
        codex_request(schema={"type": "object"}),
        codex_profile(tmp_path),
        CancellationContext(),
    )

    assert result.text is None
    assert result.structured_output == payload
    assert result.provider_session_id == "session-safe"
    assert result.usage.input_tokens == 143
    assert result.usage.cached_tokens == 21
    assert result.usage.output_tokens == 17
    assert result.usage.duration_ms == 73


@pytest.mark.anyio
async def test_codex_result_carries_parsed_tool_events(tmp_path: Path) -> None:
    command = {"type": "command_execution", "command": "bash -lc 'cat a.py'", "exit_code": 0}
    stdout = json.dumps({"type": "item.completed", "item": command}) + "\n" + codex_jsonl("ok")

    result = await CodexCliAdapter(StaticCodexTransport(stdout)).execute(
        codex_request(), codex_profile(tmp_path), CancellationContext()
    )

    (event,) = result.tool_events
    assert (event.tool, event.kind, event.succeeded) == ("shell", "read", True)


@pytest.mark.anyio
async def test_codex_unstructured_json_looking_text_is_not_promoted(tmp_path: Path) -> None:
    text = '{"looks":"structured"}'
    result = await CodexCliAdapter(StaticCodexTransport(codex_jsonl(text))).execute(
        codex_request(), codex_profile(tmp_path), CancellationContext()
    )
    assert result.text == text
    assert result.structured_output is None


@pytest.mark.anyio
async def test_codex_rejects_invalid_requested_schema_before_transport(tmp_path: Path) -> None:
    transport = StaticCodexTransport(codex_jsonl("{}"))
    with pytest.raises(ProviderFailure) as captured:
        await CodexCliAdapter(transport).execute(
            codex_request(schema={"type": "not-a-json-schema-type"}),
            codex_profile(tmp_path),
            CancellationContext(),
        )
    assert captured.value.category is ProviderErrorCategory.PERMANENT_REQUEST
    assert captured.value.retryable is False
    assert captured.value.request_sent is False
    assert captured.value.__cause__ is None
    assert transport.invocations == []


@pytest.mark.anyio
@pytest.mark.parametrize(
    "returned",
    (
        "not-json SECRET_RETURNED_VALUE",
        '```json\n{"value":"ok"}\n```',
        'result: {"value":"ok"}',
        '[{"value":"ok"}]',
        '"scalar"',
        '{"unexpected":"field"}',
    ),
)
async def test_codex_structured_output_failures_are_safe(tmp_path: Path, returned: str) -> None:
    schema = {
        "type": "object",
        "properties": {"value": {"type": "string"}},
        "required": ["value"],
        "additionalProperties": False,
    }
    with pytest.raises(ProviderFailure) as captured:
        await CodexCliAdapter(StaticCodexTransport(codex_jsonl(returned))).execute(
            codex_request(schema=schema), codex_profile(tmp_path), CancellationContext()
        )
    failure = captured.value
    assert failure.category is ProviderErrorCategory.INVALID_STRUCTURED_OUTPUT
    assert failure.retryable is True
    assert failure.request_sent is True
    assert failure.__cause__ is None
    assert returned not in str(failure)
    assert "SECRET_RETURNED_VALUE" not in str(failure)


@pytest.mark.anyio
async def test_codex_full_object_structured_output_is_validated_and_preferred(
    tmp_path: Path,
) -> None:
    body = {
        "text": '{"value":"text"}',
        "structured_output": {"value": "direct"},
        "request_id": "request-safe",
        "session_id": "session-safe",
        "finish_reason": "stop",
        "usage": {"input_tokens": 9, "cached_tokens": 4, "output_tokens": 3},
    }
    schema = {
        "type": "object",
        "properties": {"value": {"const": "direct"}},
        "required": ["value"],
        "additionalProperties": False,
    }
    result = await CodexCliAdapter(StaticCodexTransport(json.dumps(body), 41)).execute(
        codex_request(schema=schema), codex_profile(tmp_path), CancellationContext()
    )
    assert result.structured_output == {"value": "direct"}
    assert result.text is None
    assert result.provider_request_id == "request-safe"
    assert result.provider_session_id == "session-safe"
    assert result.finish_reason == "stop"
    assert result.usage == NormalizedUsage(
        input_tokens=9, cached_tokens=4, output_tokens=3, duration_ms=41
    )


@pytest.mark.anyio
async def test_codex_adapter_rejects_missing_isolation_sandbox_and_bad_output(
    tmp_path: Path,
) -> None:
    transport = FakeCodexTransport()
    configured = profile(
        "codex-a",
        provider="codex",
        api_base_url=None,
        launch_mode=LaunchMode.CLI,
        credential_reference=None,
        credential_required=False,
        runtime_identity="codex-a",
        state_directory=tmp_path / "codex-a",
    )
    adapter = CodexCliAdapter(transport)
    with pytest.raises(ProviderFailure, match="isolation"):
        await adapter.execute(
            provider_request(),
            configured.model_copy(update={"runtime_identity": None}),
            CancellationContext(),
        )
    with pytest.raises(ProviderFailure, match="requires an isolated"):
        await adapter.execute(provider_request(), configured, CancellationContext())

    class BadTransport:
        async def run(
            self, invocation: CodexInvocation, cancellation: CancellationContext
        ) -> CodexProcessResult:
            del invocation, cancellation
            return CodexProcessResult(0, "not-json", "", 1)

    with pytest.raises(ProviderFailure) as captured:
        await CodexCliAdapter(BadTransport()).execute(
            provider_request().model_copy(
                update={"sandbox_reference": "worktree:00000000-0000-0000-0000-000000000001"}
            ),
            configured,
            CancellationContext(),
        )
    assert captured.value.category is ProviderErrorCategory.INVALID_STRUCTURED_OUTPUT


def test_native_cli_cached_input_tokens_alias_preserves_accounting():
    from vuzol.providers.codex import _usage_int

    assert _usage_int({"cached_input_tokens": 700000}, "cached_tokens") == 700000
    assert _usage_int({"cached_tokens": 0, "cached_input_tokens": 21}, "cached_tokens") == 0
    assert _usage_int({"cached_input_tokens": None}, "cached_tokens") is None


def test_only_readers_skip_the_git_repository_check() -> None:
    # The planner reads a commit snapshot without .git; writers keep Codex's check.
    from vuzol.providers.codex import canonical_codex_argv

    assert "--skip-git-repo-check" in canonical_codex_argv(model="gpt-6.1-sol", read_only=True)
    assert "--skip-git-repo-check" not in canonical_codex_argv(model="gpt-6.1-sol")


@pytest.mark.anyio
async def test_live_web_search_reaches_the_command_and_only_when_asked(tmp_path: Path) -> None:
    from vuzol.execution.codex import _require_provider_command
    from vuzol.providers.codex import canonical_codex_argv

    seen: list[tuple[str, ...]] = []

    class Transport:
        async def run(
            self, invocation: CodexInvocation, cancellation: CancellationContext
        ) -> CodexProcessResult:
            seen.append(invocation.argv)
            events = (
                {"type": "item.completed", "item": {"type": "agent_message", "text": "ok"}},
                {"type": "turn.completed", "usage": {"input_tokens": 1, "output_tokens": 1}},
            )
            return CodexProcessResult(0, "\n".join(map(json.dumps, events)), "", 1)

    configured = profile(
        "codex-a",
        provider="codex",
        api_base_url=None,
        launch_mode=LaunchMode.CLI,
        credential_reference=None,
        credential_required=False,
        runtime_identity="codex-a",
        state_directory=tmp_path / "codex-a",
    )
    for web_search in (True, False):
        await CodexCliAdapter(Transport()).execute(
            provider_request().model_copy(
                update={
                    "sandbox_reference": "model-call:x",
                    "web_search": web_search,
                    "output_json_schema": None,
                }
            ),
            configured,
            CancellationContext(),
        )
    searching, plain = seen
    assert 'web_search="live"' in searching and 'web_search="live"' not in plain
    model = configured.model
    _require_provider_command(searching, "codex", model, web_search=True)
    with pytest.raises(ValueError):  # the sandbox refuses a search the call did not ask for
        _require_provider_command(searching, "codex", model)
    assert canonical_codex_argv(web_search=True) != canonical_codex_argv()


def test_mcp_servers_reach_the_command_and_the_sandbox_checks_them() -> None:
    from vuzol.execution.codex import _require_provider_command
    from vuzol.providers.codex import canonical_codex_argv

    kiwi = {"kiwi": "https://mcp.kiwi.com"}
    argv = canonical_codex_argv(model="gpt-6.1-sol", read_only=True, mcp_servers=kiwi)
    assert 'mcp_servers.kiwi.url="https://mcp.kiwi.com"' in argv
    _require_provider_command(argv, "codex", "gpt-6.1-sol", mcp_servers=kiwi)
    with pytest.raises(ValueError):  # a tool the frozen call did not ask for
        _require_provider_command(argv, "codex", "gpt-6.1-sol")
    for bad in ({"Bad name": "https://x.example"}, {"x": 'https://x.example" evil'}):
        with pytest.raises(ValueError):
            canonical_codex_argv(mcp_servers=bad)


@pytest.mark.anyio
async def test_codex_usage_limit_is_quota_exhausted_not_unavailable(tmp_path: Path) -> None:
    """Live 2026-10-30: a subscription limit read as "provider unavailable"."""
    limit = (
        "You’ve hit your usage limit. Upgrade to Pro (https://chatgpt.com/explore/pro), "  # noqa: RUF001
        "visit https://chatgpt.com/settings/usage to purchase more credits or try again at 3:00 PM."
    )

    class LimitedTransport:
        async def run(
            self, invocation: CodexInvocation, cancellation: CancellationContext
        ) -> CodexProcessResult:
            del invocation, cancellation
            stdout = "\n".join(
                json.dumps(event)
                for event in (
                    {"type": "thread.started", "thread_id": "t1"},
                    {"type": "turn.started"},
                    {"type": "error", "message": limit},
                    {"type": "turn.failed", "error": {"message": limit}},
                )
            )
            return CodexProcessResult(1, stdout, "", 2)

    configured = profile(
        "codex-a",
        provider="codex",
        api_base_url=None,
        launch_mode=LaunchMode.CLI,
        credential_reference=None,
        credential_required=False,
        runtime_identity="codex-a",
        state_directory=tmp_path / "codex-a",
    )
    with pytest.raises(ProviderFailure) as caught:
        await CodexCliAdapter(LimitedTransport()).execute(
            provider_request().model_copy(
                update={"sandbox_reference": "worktree:00000000-0000-0000-0000-000000000001"}
            ),
            configured,
            CancellationContext(),
        )
    assert caught.value.category is ProviderErrorCategory.QUOTA_EXHAUSTED
    retry_at = caught.value.retry_at
    assert retry_at is not None and retry_at.astimezone().strftime("%H:%M") == "15:00"
    assert caught.value.details().retry_at == retry_at


def test_codex_usage_limit_reset_reads_the_cli_wall_clock() -> None:
    from datetime import UTC, datetime, timedelta, timezone

    from vuzol.providers.codex import usage_limit_reset

    now = datetime(2026, 10, 30, 12, 58, tzinfo=UTC)
    assert usage_limit_reset("try again at 3:00 PM.", now) == now.replace(hour=15, minute=0)
    # Already past today: the next occurrence.
    assert usage_limit_reset("try again at 9:05 AM", now) == datetime(
        2026, 10, 31, 9, 5, tzinfo=UTC
    )
    assert usage_limit_reset("try again at Nov 2nd, 2026 3:00 PM.", now) == datetime(
        2026, 11, 2, 15, tzinfo=UTC
    )
    # The CLI prints its own zone: 3 PM in UTC+1 is 14:00 UTC.
    cet = now.astimezone(timezone(timedelta(hours=1)))
    assert usage_limit_reset("try again at 3:00 PM", cet) == now.replace(hour=14, minute=0)
    assert usage_limit_reset("try again later", now) is None
