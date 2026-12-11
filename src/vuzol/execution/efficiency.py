"""Content-free efficiency telemetry for supervised CLI agent runs.

Tool calls are parsed from provider JSONL, reduced to a tool name, a coarse kind and a
digest of the normalized target, then measured for wasted work (duplicate reads,
retried failures, polling, work after the final green check). Raw commands, paths and
outputs never leave the parser, so metrics are safe to persist and log.
"""

import hashlib
import json
import shlex
from collections.abc import Iterable, Mapping
from contextlib import suppress
from dataclasses import dataclass, fields, replace
from typing import Any, Literal

EFFICIENCY_SCHEMA_VERSION = "execution-efficiency.v1"
MAX_TOOL_EVENTS = 4096
_MAX_LINE_BYTES = 4_194_304
_SHELL_WRAPPERS = frozenset({"bash", "sh", "zsh", "/bin/bash", "/bin/sh", "/usr/bin/bash"})
_SEPARATORS = frozenset({"&&", "||", ";", "|", "&", "(", ")", ";;", "|&"})
_READ_PROGRAMS = frozenset(
    {"cat", "head", "tail", "less", "ls", "tree", "grep", "rg", "find", "fd", "wc", "nl", "stat"}
    | {"file", "pwd", "which", "sed", "awk", "diff", "jq", "bat"}
)
_READ_GIT = frozenset({"status", "diff", "log", "show", "blame", "ls-files", "grep"})
_WRITE_PROGRAMS = frozenset(
    {"apply_patch", "tee", "mv", "cp", "rm", "touch", "mkdir", "rmdir", "ln", "chmod", "patch"}
)
_WRITE_GIT = frozenset({"apply", "checkout", "restore", "commit", "add", "rm", "mv", "reset"})
_CHECK_PROGRAMS = frozenset(
    {"pytest", "ruff", "mypy", "pyright", "tox", "nox", "pre-commit", "eslint", "tsc", "jest"}
    | {"vitest"}
)
_CHECK_RUNNERS = frozenset({"make", "npm", "pnpm", "yarn", "cargo", "go", "just"})
_CHECK_VERBS = frozenset({"test", "tests", "check", "lint", "clippy", "vet", "typecheck"})
_POLL_PROGRAMS = frozenset({"sleep", "watch", "wait"})
_READ_TOOLS = frozenset(
    {"read", "read_file", "view", "ls", "list", "list_dir", "grep", "glob", "find", "search"}
    | {"web_search", "fetch", "read_many_files", "list_directory", "google_web_search"}
)
_WRITE_TOOLS = frozenset(
    {"edit", "write", "write_file", "edit_file", "str_replace", "apply_patch", "file_change"}
    | {"multi_edit", "create_file", "replace"}
)
_SHELL_TOOLS = frozenset(
    {"bash", "shell", "exec", "run_command", "command_execution", "run_shell_command"}
)
_POLL_TOOLS = frozenset({"sleep", "wait", "watch"})
_NEUTRAL_PROGRAMS = frozenset({"cd", "echo", "printf", "true", "export", "set"})

ToolKind = Literal["read", "write", "command", "other"]


@dataclass(frozen=True, slots=True)
class ToolCallEvent:
    """One tool call reduced to comparable, content-free facts."""

    tool: str
    kind: ToolKind
    target_digest: str
    succeeded: bool | None = None
    is_check: bool = False
    is_poll: bool = False

    @property
    def key(self) -> tuple[str, str]:
        return self.tool, self.target_digest


@dataclass(frozen=True, slots=True)
class EfficiencyMetrics:
    total_tool_calls: int = 0
    duplicate_tool_calls: int = 0
    duplicate_read_calls: int = 0
    repeated_failed_commands: int = 0
    poll_calls: int = 0
    post_green_extra_calls: int = 0
    retries: int = 0
    input_tokens: int | None = None
    output_tokens: int | None = None
    cached_input_tokens: int | None = None
    wall_time_ms: int | None = None

    def to_dict(self) -> dict[str, object]:
        body: dict[str, object] = {"schema_version": EFFICIENCY_SCHEMA_VERSION}
        body.update({f.name: getattr(self, f.name) for f in fields(self)})
        return body

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> "EfficiencyMetrics":
        version = data.get("schema_version", EFFICIENCY_SCHEMA_VERSION)
        if version != EFFICIENCY_SCHEMA_VERSION:
            raise ValueError(f"unsupported efficiency schema: {version!r}")
        values: dict[str, Any] = {}
        for f in fields(cls):
            value = data.get(f.name, f.default)
            if value is None and f.default is None:
                values[f.name] = None
                continue
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise ValueError(f"invalid efficiency metric {f.name}: {value!r}")
            values[f.name] = value
        return cls(**values)


@dataclass(frozen=True, slots=True)
class EfficiencyDelta:
    """Candidate minus baseline; negative means the candidate did less of it."""

    total_tool_calls: int
    duplicate_tool_calls: int
    duplicate_read_calls: int
    repeated_failed_commands: int
    poll_calls: int
    post_green_extra_calls: int
    retries: int
    input_tokens: int | None
    output_tokens: int | None
    cached_input_tokens: int | None
    wall_time_ms: int | None

    @property
    def wasted_calls(self) -> int:
        return (
            self.duplicate_tool_calls
            + self.repeated_failed_commands
            + self.poll_calls
            + self.post_green_extra_calls
        )

    def to_dict(self) -> dict[str, object]:
        body: dict[str, object] = {f.name: getattr(self, f.name) for f in fields(self)}
        body["wasted_calls"] = self.wasted_calls
        return body


def extract_tool_events(raw_stdout: str, *, provider: str) -> tuple[ToolCallEvent, ...]:
    """Parse tool calls from provider JSONL; non-JSON and unknown lines are skipped."""
    events: list[ToolCallEvent] = []
    pending: dict[str, int] = {}
    for line in raw_stdout.splitlines():
        if len(events) >= MAX_TOOL_EVENTS:
            break
        payload = _json_object(line)
        if payload is None:
            continue
        if provider in {"claude", "agy"}:
            _stream_event(payload, events, pending)
            continue
        if provider == "codex" or "item" in payload:
            event = _codex_event(payload)
        elif provider == "pi" or str(payload.get("type", "")).startswith("tool_execution_"):
            _pi_event(payload, events, pending)
            continue
        else:
            event = _generic_event(payload)
        if event is not None:
            events.append(event)
    return tuple(events)


def measure_efficiency(
    events: Iterable[ToolCallEvent],
    *,
    input_tokens: int | None,
    output_tokens: int | None,
    cached_input_tokens: int | None,
    wall_time_ms: int | None,
    retries: int,
) -> EfficiencyMetrics:
    calls = tuple(events)
    seen: set[tuple[str, str]] = set()
    failed: set[tuple[str, str]] = set()
    duplicates = duplicate_reads = repeated_failures = 0
    for event in calls:
        if event.kind == "write":
            # An edit changes what a re-read or re-run can observe.
            seen.clear()
            failed.clear()
            continue
        if event.key in seen:
            duplicates += 1
            duplicate_reads += event.kind == "read"
        seen.add(event.key)
        if event.succeeded is False:
            repeated_failures += event.key in failed
            failed.add(event.key)
        elif event.succeeded:
            failed.discard(event.key)
    return EfficiencyMetrics(
        total_tool_calls=len(calls),
        duplicate_tool_calls=duplicates,
        duplicate_read_calls=duplicate_reads,
        repeated_failed_commands=repeated_failures,
        poll_calls=sum(event.is_poll for event in calls),
        post_green_extra_calls=_post_green_extra(calls),
        retries=max(retries, 0),
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        cached_input_tokens=cached_input_tokens,
        wall_time_ms=wall_time_ms,
    )


def compare_efficiency(
    baseline: EfficiencyMetrics, candidate: EfficiencyMetrics
) -> EfficiencyDelta:
    values: dict[str, Any] = {}
    for f in fields(EfficiencyMetrics):
        before, after = getattr(baseline, f.name), getattr(candidate, f.name)
        values[f.name] = None if before is None or after is None else after - before
    return EfficiencyDelta(**values)


def _post_green_extra(calls: tuple[ToolCallEvent, ...]) -> int:
    last_green = next(
        (i for i in range(len(calls) - 1, -1, -1) if calls[i].is_check and calls[i].succeeded),
        None,
    )
    if last_green is None:
        return 0
    tail = calls[last_green + 1 :]
    return 0 if any(event.kind == "write" for event in tail) else len(tail)


def _json_object(line: str) -> dict[str, object] | None:
    stripped = line.strip()
    if not stripped.startswith("{") or len(stripped.encode()) > _MAX_LINE_BYTES:
        return None
    try:
        payload = json.loads(stripped)
    except (json.JSONDecodeError, UnicodeError, RecursionError):
        return None
    return payload if isinstance(payload, dict) else None


def _codex_event(payload: dict[str, object]) -> ToolCallEvent | None:
    item = payload.get("item")
    if payload.get("type") != "item.completed" or not isinstance(item, dict):
        return None
    item_type = item.get("type")
    status = item.get("status")
    succeeded = None if status is None else status not in {"failed", "declined"}
    if item_type == "command_execution":
        command = item.get("command")
        if not isinstance(command, str):
            return None
        exit_code = item.get("exit_code")
        if isinstance(exit_code, int) and not isinstance(exit_code, bool):
            succeeded = exit_code == 0
        return _shell_event(command, succeeded=succeeded)
    if item_type == "file_change":
        changes = item.get("changes")
        paths = sorted(
            str(change.get("path"))
            for change in (changes if isinstance(changes, list) else [])
            if isinstance(change, dict)
        )
        return ToolCallEvent("file_change", "write", _digest(paths), succeeded)
    if item_type == "mcp_tool_call":
        name = f"mcp:{item.get('server')}/{item.get('tool')}"
        return ToolCallEvent(name, "other", _digest(item.get("arguments")), succeeded)
    if item_type == "web_search":
        return ToolCallEvent("web_search", "read", _digest(item.get("query")), succeeded)
    return None


def _stream_event(
    payload: dict[str, object], events: list[ToolCallEvent], pending: dict[str, int]
) -> None:
    if payload.get("event") == "step_update":
        step = payload.get("step_update")
        if (
            isinstance(step, dict)
            and step.get("step_type") == "tool"
            and step.get("state") == "DONE"
            and len(events) < MAX_TOOL_EVENTS
        ):
            info = step.get("tool_info")
            info_dict = info if isinstance(info, dict) else {}
            name = step.get("tool_name") or info_dict.get("name")
            if isinstance(name, str):
                output = info_dict.get("output")
                succeeded: bool | None = True
                if isinstance(output, str) and (
                    "Command failed to run:" in output
                    or (
                        "Command exited with code " in output and "exited with code 0" not in output
                    )
                ):
                    succeeded = False
                events.append(
                    replace(_named_event(name, info_dict.get("parameters")), succeeded=succeeded)
                )
        return
    message = payload.get("message", payload)
    if not isinstance(message, dict):
        return
    blocks = message.get("content")
    if not isinstance(blocks, list):
        blocks = [payload]
    for block in blocks:
        if not isinstance(block, dict):
            continue
        call_id = block.get("id", block.get("tool_id"))
        name = block.get("name", block.get("tool_name"))
        if block.get("type") in ("tool_use", "tool_call") and isinstance(name, str):
            if len(events) >= MAX_TOOL_EVENTS:
                break
            if isinstance(call_id, str):
                if call_id in pending:
                    continue
                pending[call_id] = len(events)
            events.append(_named_event(name, block.get("input", block.get("parameters"))))
        elif block.get("type") == "tool_result":
            index = pending.get(str(block.get("tool_use_id", block.get("tool_id"))))
            if index is not None:
                events[index] = replace(
                    events[index],
                    succeeded=not bool(block.get("is_error"))
                    and block.get("status") not in ("error", "failed"),
                )


def _pi_event(
    payload: dict[str, object], events: list[ToolCallEvent], pending: dict[str, int]
) -> None:
    event_type = payload.get("type")
    call_id = payload.get("toolCallId")
    name = payload.get("toolName")
    if event_type == "tool_execution_start" and isinstance(name, str):
        if isinstance(call_id, str):
            pending[call_id] = len(events)
        events.append(_named_event(name, payload.get("args")))
    elif event_type == "tool_execution_end":
        is_error = payload.get("isError")
        succeeded = (not is_error) if isinstance(is_error, bool) else None
        index = pending.pop(call_id, None) if isinstance(call_id, str) else None
        if index is not None:
            events[index] = replace(events[index], succeeded=succeeded)
        elif isinstance(name, str):
            events.append(replace(_named_event(name, payload.get("args")), succeeded=succeeded))


def _generic_event(payload: dict[str, object]) -> ToolCallEvent | None:
    if payload.get("type") not in {"tool_call", "tool_use"}:
        return None
    name = next(
        (
            value
            for value in (payload.get(k) for k in ("toolName", "tool_name", "name", "tool"))
            if isinstance(value, str) and value
        ),
        None,
    )
    if name is None:
        return None
    arguments = next(
        (payload[k] for k in ("args", "arguments", "input", "rawInput") if k in payload), None
    )
    event = _named_event(name, arguments)
    for key in ("isError", "is_error"):
        flag = payload.get(key)
        if isinstance(flag, bool):
            return replace(event, succeeded=not flag)
    return event


def _named_event(name: str, arguments: object) -> ToolCallEvent:
    tool = name.strip().lower()[:128]
    if isinstance(arguments, str):
        with suppress(json.JSONDecodeError, RecursionError):
            arguments = json.loads(arguments)
    if tool in _SHELL_TOOLS and isinstance(arguments, dict):
        command = arguments.get("command", arguments.get("cmd", arguments.get("CommandLine")))
        if isinstance(command, list):
            command = shlex.join(str(part) for part in command)
        if isinstance(command, str):
            return _shell_event(command, succeeded=None)
    if tool in _POLL_TOOLS:
        return ToolCallEvent(tool, "other", _digest(arguments), is_poll=True)
    kind: ToolKind = "write" if tool in _WRITE_TOOLS else "read" if tool in _READ_TOOLS else "other"
    return ToolCallEvent(tool, kind, _digest(arguments))


def _shell_event(command: str, *, succeeded: bool | None) -> ToolCallEvent:
    tokens = _unwrap_shell(_tokens(command))
    normalized = " ".join(tokens)
    programs = _programs(tokens)
    return ToolCallEvent(
        tool="shell",
        kind=_shell_kind(tokens, programs),
        target_digest=_digest(normalized),
        succeeded=succeeded,
        is_check=_is_check(tokens),
        is_poll=bool(programs & _POLL_PROGRAMS)
        or ("tail" in programs and ("-f" in tokens or "-F" in tokens or "--follow" in tokens)),
    )


def _tokens(command: str) -> list[str]:
    lexer = shlex.shlex(command, posix=True, punctuation_chars=True)
    lexer.whitespace_split = True
    try:
        return list(lexer)
    except ValueError:
        return command.split()


def _unwrap_shell(tokens: list[str]) -> list[str]:
    while (
        len(tokens) >= 3
        and tokens[0] in _SHELL_WRAPPERS
        and tokens[1] in {"-c", "-lc", "-ic", "-euc", "-ec"}
    ):
        tokens = _tokens(tokens[2])
    return tokens


def _programs(tokens: list[str]) -> set[str]:
    programs: set[str] = set()
    expect = True
    for token in tokens:
        if token in _SEPARATORS or token in {"do", "then", "while", "until", "if"}:
            expect = True
            continue
        if expect and "=" not in token:
            programs.add(token.rsplit("/", 1)[-1])
            expect = False
    return programs


def _shell_kind(tokens: list[str], programs: set[str]) -> ToolKind:
    if (
        programs & _WRITE_PROGRAMS
        or _writes_redirect(tokens)
        or ("sed" in programs and any(t.startswith("-i") for t in tokens))
        or _git_verb(tokens) in _WRITE_GIT
    ):
        return "write"
    core = programs - _NEUTRAL_PROGRAMS
    if (
        core
        and core <= _READ_PROGRAMS | {"git"}
        and ("git" not in core or _git_verb(tokens) in _READ_GIT)
    ):
        return "read"
    return "command"


def _writes_redirect(tokens: list[str]) -> bool:
    for index, token in enumerate(tokens):
        operator = token.removeprefix("1")
        if not operator.startswith(">") or operator.startswith(">&"):
            continue
        target = operator.lstrip(">") or (tokens[index + 1] if index + 1 < len(tokens) else "")
        if target != "/dev/null":
            return True
    return False


def _git_verb(tokens: list[str]) -> str | None:
    for index, word in enumerate(tokens[:-1]):
        if word == "git":
            rest = [t for t in tokens[index + 1 :] if not t.startswith("-")]
            return rest[0] if rest else None
    return None


def _is_check(tokens: list[str]) -> bool:
    names = [token.rsplit("/", 1)[-1] for token in tokens]
    if any(name in _CHECK_PROGRAMS for name in names):
        return True
    return any(
        name in _CHECK_RUNNERS and any(t in _CHECK_VERBS for t in names[i + 1 : i + 4])
        for i, name in enumerate(names)
    )


def _digest(value: object) -> str:
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True, default=str)
    return hashlib.sha256(text.encode()).hexdigest()[:16]
