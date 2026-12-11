"""Efficiency telemetry: provider JSONL parsing, waste metrics and comparison."""

import json
import logging
import uuid
from unittest.mock import AsyncMock, MagicMock

import pytest

from vuzol.config.models import LaunchMode
from vuzol.execution.efficiency import (
    EFFICIENCY_SCHEMA_VERSION,
    MAX_TOOL_EVENTS,
    EfficiencyMetrics,
    ToolCallEvent,
    compare_efficiency,
    extract_tool_events,
    measure_efficiency,
)
from vuzol.providers.domain import NormalizedUsage, ProviderResult, ProviderResultStatus
from vuzol.providers.handlers import ProviderStepHandler
from vuzol.workflows.ports import CancellationContext


def _codex_command(command: str, *, exit_code: object = 0, status: str = "completed") -> str:
    item: dict[str, object] = {"id": "i", "type": "command_execution", "command": command}
    item.update(status=status, aggregated_output="private output", exit_code=exit_code)
    return json.dumps({"type": "item.completed", "item": item})


def _codex_item(item: dict[str, object], event_type: str = "item.completed") -> str:
    return json.dumps({"type": event_type, "item": item})


def _pi(event_type: str, call_id: str | None, name: object, **extra: object) -> str:
    body: dict[str, object] = {"type": event_type, "toolName": name, **extra}
    if call_id is not None:
        body["toolCallId"] = call_id
    return json.dumps(body)


def _measure(
    events: tuple[ToolCallEvent, ...], *, retries: int = 0, input_tokens: int | None = 100
) -> EfficiencyMetrics:
    return measure_efficiency(
        events,
        input_tokens=input_tokens,
        output_tokens=20,
        cached_input_tokens=50,
        wall_time_ms=900,
        retries=retries,
    )


def _shell(command: str, succeeded: bool | None = True) -> ToolCallEvent:
    (event,) = extract_tool_events(
        _codex_command(command, exit_code=0 if succeeded else 1), provider="codex"
    )
    return event


def test_codex_jsonl_commands_file_changes_and_tools_are_content_free() -> None:
    stdout = "\n".join(
        (
            json.dumps({"type": "thread.started", "thread_id": "t"}),
            _codex_item({"type": "command_execution", "command": "ls"}, "item.started"),
            _codex_command("bash -lc 'cat src/app.py'"),
            _codex_command("bash -lc 'uv run pytest -q'", exit_code=1),
            _codex_item(
                {
                    "type": "file_change",
                    "changes": [{"path": "b.py", "kind": "update"}, "junk"],
                    "status": "completed",
                }
            ),
            _codex_item(
                {"type": "mcp_tool_call", "server": "s", "tool": "t", "arguments": {"a": 1}}
            ),
            _codex_item({"type": "web_search", "query": "docs"}),
            _codex_item({"type": "agent_message", "text": "done"}),
            _codex_item({"type": "command_execution", "command": 7}),
            _codex_item({"type": "file_change", "status": "failed"}),
            json.dumps({"type": "item.completed", "item": "not-a-dict"}),
        )
    )

    events = extract_tool_events(stdout, provider="codex")

    assert [(e.tool, e.kind, e.succeeded) for e in events] == [
        ("shell", "read", True),
        ("shell", "command", False),
        ("file_change", "write", True),
        ("mcp:s/t", "other", None),
        ("web_search", "read", None),
        ("file_change", "write", False),
    ]
    assert events[1].is_check
    assert "src/app.py" not in repr(events)
    assert all(len(e.target_digest) == 16 for e in events)


def test_codex_status_is_used_when_exit_code_is_missing() -> None:
    stdout = _codex_command("make build", exit_code=None, status="failed")
    (event,) = extract_tool_events(stdout, provider="codex")
    assert event.succeeded is False
    assert not event.is_check


def test_pi_tool_execution_events_pair_start_and_end() -> None:
    stdout = "\n".join(
        (
            json.dumps({"type": "session", "id": "s"}),
            _pi("tool_execution_start", "1", "read", args={"path": "a.py", "offset": 1}),
            _pi("tool_execution_start", "2", "bash", args={"command": "pytest -x"}),
            _pi("tool_execution_end", "2", "bash", isError=True),
            _pi("tool_execution_end", "1", "read", isError=False),
            _pi("tool_execution_start", "3", "edit", args='{"path": "a.py"}'),
            _pi("tool_execution_end", "3", "edit", isError="unknown"),
            _pi("tool_execution_end", "orphan", "grep", args={"pattern": "x"}, isError=False),
            _pi("tool_execution_end", None, "ls"),
            _pi("tool_execution_end", "missing-name", 5),
            _pi("tool_execution_start", None, "bash", args={"cmd": ["sleep", "5"]}),
            json.dumps({"type": "tool_execution_start", "toolCallId": "x"}),
        )
    )

    events = extract_tool_events(stdout, provider="pi")

    assert [(e.tool, e.kind, e.succeeded) for e in events] == [
        ("read", "read", True),
        ("shell", "command", False),
        ("edit", "write", None),
        ("grep", "read", True),
        ("ls", "read", None),
        ("shell", "command", None),
    ]
    assert events[1].is_check
    assert events[5].is_poll


def test_generic_tool_lines_and_malformed_input_never_crash() -> None:
    stdout = "\n".join(
        (
            "plain text banner",
            "{not json",
            "[1, 2]",
            '"string"',
            "{" + "[" * 5000 + "}",
            "",
            json.dumps({"type": "message", "text": "hi"}),
            json.dumps({"type": "tool_call", "name": ""}),
            json.dumps({"type": "tool_call", "toolName": "Read_File", "arguments": {"p": "a"}}),
            json.dumps({"type": "tool_use", "name": "shell", "input": {"command": "rg foo"}}),
            json.dumps({"type": "tool_call", "tool": "wait", "is_error": True}),
            json.dumps({"type": "tool_call", "tool_name": "custom", "rawInput": "{bad"}),
            "{" + '"pad": "' + "x" * 4_194_304 + '"}',
        )
    )

    events = extract_tool_events(stdout, provider="grok")

    assert [(e.tool, e.kind, e.is_poll, e.succeeded) for e in events] == [
        ("read_file", "read", False, None),
        ("shell", "read", False, None),
        ("wait", "other", True, False),
        ("custom", "other", False, None),
    ]


def test_event_count_is_bounded() -> None:
    line = _codex_command("ls")
    events = extract_tool_events("\n".join([line] * (MAX_TOOL_EVENTS + 5)), provider="codex")
    assert len(events) == MAX_TOOL_EVENTS


@pytest.mark.parametrize(
    ("command", "kind", "check", "poll"),
    [
        ("cat a.py", "read", False, False),
        ("cd repo && sed -n 1,20p a.py", "read", False, False),
        ("git status --short", "read", False, False),
        ("git commit -m x", "write", False, False),
        ("sed -i s/a/b/ a.py", "write", False, False),
        ("echo hi > out.txt", "write", False, False),
        ("echo hi >>out.txt", "write", False, False),
        ("grep x a.py > /dev/null 2>&1", "read", False, False),
        ("ls >&2", "read", False, False),
        ("apply_patch <<EOF", "write", False, False),
        ("echo done", "command", False, False),
        ("git", "command", False, False),
        ("FOO=1 python script.py", "command", False, False),
        ("npm run test", "command", True, False),
        ("cargo clippy", "command", True, False),
        ("/usr/bin/mypy src", "command", True, False),
        ("make build", "command", False, False),
        ("sleep 30", "command", False, True),
        ("while true; do curl x; sleep 5; done", "command", False, True),
        ("tail -f log.txt", "read", False, True),
        ("tail -n 5 log.txt", "read", False, False),
        ("sh -c 'bash -lc \"uv run ruff check .\"'", "command", True, False),
        ("echo 'unterminated", "command", False, False),
    ],
)
def test_shell_command_classification(command: str, kind: str, check: bool, poll: bool) -> None:
    event = _shell(command)
    assert (event.kind, event.is_check, event.is_poll) == (kind, check, poll)


def test_duplicates_are_reset_by_edits() -> None:
    read = _shell("cat a.py")
    run = _shell("python tool.py")
    edit = ToolCallEvent("edit", "write", "e")

    metrics = _measure((read, read, run, run, edit, read, run, edit, edit))

    assert metrics.total_tool_calls == 9
    assert metrics.duplicate_tool_calls == 2
    assert metrics.duplicate_read_calls == 1


def test_repeated_failed_commands_need_no_intervening_edit() -> None:
    failing = _shell("uv run pytest", succeeded=False)
    passing = _shell("uv run pytest", succeeded=True)
    edit = ToolCallEvent("edit", "write", "e")

    metrics = _measure(
        (failing, _shell("cat a.py"), failing, failing, edit, failing, passing, failing)
    )

    assert metrics.repeated_failed_commands == 2


def test_polling_and_post_green_extra_calls() -> None:
    green = _shell("uv run pytest")
    metrics = _measure((_shell("sleep 5"), green, _shell("cat a.py"), _shell("git diff")))
    assert metrics.poll_calls == 1
    assert metrics.post_green_extra_calls == 2

    edited = _measure((green, ToolCallEvent("edit", "write", "e"), _shell("cat a.py")))
    assert edited.post_green_extra_calls == 0
    assert _measure((_shell("cat a.py"),)).post_green_extra_calls == 0
    assert _measure((green,)).post_green_extra_calls == 0


def test_metrics_round_trip_and_reject_invalid_values() -> None:
    metrics = _measure((_shell("ls"),), retries=-3, input_tokens=None)
    body = metrics.to_dict()

    assert body["schema_version"] == EFFICIENCY_SCHEMA_VERSION
    assert body["retries"] == 0
    assert json.loads(json.dumps(body)) == body
    assert EfficiencyMetrics.from_dict(body) == metrics
    assert EfficiencyMetrics.from_dict({}) == EfficiencyMetrics()
    with pytest.raises(ValueError, match="unsupported"):
        EfficiencyMetrics.from_dict({"schema_version": "v0"})
    for bad in (-1, True, "3", None):
        with pytest.raises(ValueError, match="poll_calls"):
            EfficiencyMetrics.from_dict({"poll_calls": bad})


def test_compare_efficiency_reports_candidate_minus_baseline() -> None:
    baseline = EfficiencyMetrics(
        total_tool_calls=20,
        duplicate_tool_calls=5,
        duplicate_read_calls=3,
        repeated_failed_commands=2,
        poll_calls=4,
        post_green_extra_calls=3,
        retries=1,
        input_tokens=1000,
        output_tokens=200,
        cached_input_tokens=None,
        wall_time_ms=60_000,
    )
    candidate = EfficiencyMetrics(
        total_tool_calls=12,
        duplicate_tool_calls=1,
        poll_calls=0,
        input_tokens=700,
        output_tokens=210,
        cached_input_tokens=100,
        wall_time_ms=30_000,
    )

    delta = compare_efficiency(baseline, candidate)

    assert delta.total_tool_calls == -8
    assert delta.duplicate_tool_calls == -4
    assert delta.output_tokens == 10
    assert delta.cached_input_tokens is None
    assert delta.wasted_calls == -4 - 2 - 4 - 3
    assert delta.to_dict()["wasted_calls"] == delta.wasted_calls
    assert delta.to_dict()["wall_time_ms"] == -30_000


def _handler_fixture(
    monkeypatch: pytest.MonkeyPatch, *, launch_mode: LaunchMode, payload: dict[str, object]
) -> tuple[ProviderStepHandler, MagicMock, MagicMock, ProviderResult]:
    from vuzol.providers import handlers as provider_handlers

    monkeypatch.setattr(provider_handlers, "reconcile_usage", AsyncMock())
    monkeypatch.setattr(provider_handlers, "record_success_observation", AsyncMock())
    monkeypatch.setattr(provider_handlers, "account_usage", lambda _profile, usage: usage)
    transaction = AsyncMock()
    transaction.__aenter__.return_value = AsyncMock()
    transaction.__aexit__.return_value = False
    factory = MagicMock()
    factory.begin.return_value = transaction
    handler = ProviderStepHandler(factory, MagicMock(), MagicMock())
    monkeypatch.setattr(handler, "_accounting", MagicMock())
    monkeypatch.setattr(handler, "_persist_input_bindings", AsyncMock())
    stdout = "\n".join(
        (
            _codex_command("cat a.py"),
            _codex_command("cat a.py"),
            _codex_command("uv run pytest", exit_code=1),
            _codex_command("uv run pytest", exit_code=1),
            _codex_command("sleep 10"),
            _codex_command("uv run pytest"),
            _codex_command("git diff"),
        )
    )
    result = ProviderResult(
        status=ProviderResultStatus.SUCCEEDED,
        text="secret source text",
        usage=NormalizedUsage(input_tokens=500, output_tokens=40, cached_tokens=300, duration_ms=7),
        adapter_version="test",
        tool_events=extract_tool_events(stdout, provider="codex"),
    )
    request = MagicMock(
        task_id=uuid.uuid4(),
        run_id=uuid.uuid4(),
        step_id=uuid.uuid4(),
        step_type="review",
        payload=payload,
    )
    profile = MagicMock(id="codex-a", provider="codex", model="m", launch_mode=launch_mode)
    return handler, request, profile, result


async def _run_handler(
    handler: ProviderStepHandler, request: MagicMock, profile: MagicMock, result: ProviderResult
) -> dict[str, object]:
    adapter = MagicMock()
    adapter.execute = AsyncMock(return_value=result)
    outcome = await handler._execute_built(
        request,
        CancellationContext(),
        built=(MagicMock(output_schema_version=None), "codex-a", uuid.uuid4(), "a" * 64),
        profile=profile,
        adapter=adapter,
        access=None,
    )
    return outcome.result


@pytest.mark.anyio
async def test_provider_step_handler_persists_and_logs_cli_efficiency(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    handler, request, profile, result = _handler_fixture(
        monkeypatch, launch_mode=LaunchMode.CLI, payload={"provider_attempt": 3}
    )

    with caplog.at_level(logging.INFO, logger="vuzol.providers.handlers"):
        outcome = await _run_handler(handler, request, profile, result)

    efficiency = outcome["efficiency"]
    assert isinstance(efficiency, dict)
    assert EfficiencyMetrics.from_dict(efficiency) == EfficiencyMetrics(
        total_tool_calls=7,
        duplicate_tool_calls=3,
        duplicate_read_calls=1,
        repeated_failed_commands=1,
        poll_calls=1,
        post_green_extra_calls=1,
        retries=2,
        input_tokens=500,
        output_tokens=40,
        cached_input_tokens=300,
        wall_time_ms=7,
    )
    (record,) = [r for r in caplog.records if r.getMessage() == "execution.efficiency.measured"]
    assert record.__dict__["duplicate_tool_calls"] == 3
    assert record.__dict__["step_id"] == str(request.step_id)
    assert "secret source text" not in json.dumps(efficiency)
    assert all(
        "secret" not in str(value) and "pytest" not in str(value)
        for value in record.__dict__.values()
    )


@pytest.mark.anyio
@pytest.mark.parametrize("attempt", [None, True, "2"])
async def test_provider_step_handler_defaults_unknown_attempt_to_no_retries(
    monkeypatch: pytest.MonkeyPatch, attempt: object
) -> None:
    handler, request, profile, result = _handler_fixture(
        monkeypatch, launch_mode=LaunchMode.CLI, payload={"provider_attempt": attempt}
    )
    outcome = await _run_handler(handler, request, profile, result)
    efficiency = outcome["efficiency"]
    assert isinstance(efficiency, dict)
    assert efficiency["retries"] == 0


@pytest.mark.anyio
async def test_provider_step_handler_skips_efficiency_for_api_profiles(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    handler, request, profile, result = _handler_fixture(
        monkeypatch, launch_mode=LaunchMode.API, payload={"provider_attempt": 1}
    )
    with caplog.at_level(logging.INFO, logger="vuzol.providers.handlers"):
        outcome = await _run_handler(handler, request, profile, result)
    assert "efficiency" not in outcome
    assert not [r for r in caplog.records if r.getMessage() == "execution.efficiency.measured"]


@pytest.mark.parametrize("provider", ["claude", "agy"])
def test_stream_tool_blocks_are_content_free_and_correlated(provider):
    blocks = [
        {"type": "tool_use", "id": "r", "name": "Read", "input": {"file_path": "SECRET"}},
        {"type": "tool_use", "id": "r", "name": "Read", "input": {"file_path": "SECRET"}},
        {"type": "tool_use", "id": "c", "name": "Bash", "input": {"command": "pytest"}},
        {"type": "tool_use", "id": "w", "name": "Edit", "input": {"file_path": "SECRET"}},
        None,
    ]
    raw = "\n".join(
        map(
            json.dumps,
            [
                {"type": "assistant", "message": {"content": blocks}},
                {
                    "type": "user",
                    "message": {
                        "content": [
                            {"type": "tool_result", "tool_use_id": "r"},
                            {"type": "tool_result", "tool_use_id": "c", "is_error": True},
                            {"type": "tool_result", "tool_use_id": "missing"},
                        ]
                    },
                },
                {"type": "assistant", "message": None},
                {"type": "tool_use", "name": "Glob", "input": {"pattern": "*.py"}},
            ],
        )
    )
    events = extract_tool_events(raw, provider=provider)
    assert len(events) == 4
    assert events[0].kind == "read" and events[0].succeeded is True
    assert events[1].is_check and events[1].succeeded is False
    assert events[2].kind == "write" and events[3].kind == "read"
    assert "SECRET" not in repr(events)


def test_agy_standalone_tool_calls_and_results():
    raw = "\n".join(
        map(
            json.dumps,
            [
                {
                    "type": "tool_use",
                    "tool_id": "a",
                    "tool_name": "run_shell_command",
                    "parameters": {"command": "pytest"},
                },
                {"type": "tool_result", "tool_id": "a", "status": "error"},
            ],
        )
    )
    (event,) = extract_tool_events(raw, provider="agy")
    assert event.is_check and event.succeeded is False
