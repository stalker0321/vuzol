"""Shared stream-json contract for official Claude and Antigravity CLI harnesses.

Credentials remain owned by the CLI in its mounted state directory. This module
only consumes the CLI's public event stream, never account or OAuth files.
"""

import json
import math
from contextlib import suppress
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError, ValidationError

from vuzol.config.models import Capability, ProviderProfileConfig, ProviderRole
from vuzol.execution.efficiency import extract_tool_events
from vuzol.providers.domain import (
    WHOLE_TURN_POLICY,
    EffectiveProfileState,
    NormalizedUsage,
    ProviderErrorCategory,
    ProviderRequest,
    ProviderResult,
    ProviderResultStatus,
)
from vuzol.providers.errors import ProviderFailure
from vuzol.providers.ports import CodexInvocation, CodexProcessTransport
from vuzol.workflows.ports import CancellationContext

# Set in a lead request's durable task_draft when its reads go over native MCP. The
# adapter and the transport both derive the command from it, so neither can disagree.
LEAD_NATIVE_TOOLS_KEY = "lead_native_tools"
LEAD_READ_SERVER = "vuzol_lead"
LEAD_READ_MOUNT = Path("/lead-tools")
LEAD_READ_RELAY = "relay.py"
_LEAD_MCP_CONFIG = json.dumps(
    {
        "mcpServers": {
            LEAD_READ_SERVER: {
                "type": "stdio",
                # Absolute: the sandbox PATH starts with Safe Chain's python shim.
                "command": "/usr/bin/python3",
                "args": ["-I", "-S", str(LEAD_READ_MOUNT / LEAD_READ_RELAY)],
            }
        }
    },
    sort_keys=True,
)


def _cli_json_schema(provider: str, schema: dict[str, Any]) -> dict[str, Any]:
    """Flatten a top-level union for Claude, which rejects it in --json-schema.

    Only the CLI hint is relaxed; the response is still validated against the full schema.
    """
    if provider != "claude" or not any(key in schema for key in ("oneOf", "anyOf", "allOf")):
        return schema
    merged_props: dict[str, Any] = {}
    for key in ("oneOf", "anyOf", "allOf"):
        branches = schema.get(key)
        if isinstance(branches, list):
            for branch in branches:
                if isinstance(branch, dict) and isinstance(branch.get("properties"), dict):
                    merged_props.update(branch["properties"])
    flat: dict[str, Any] = {
        "type": "object",
        "additionalProperties": False,
        "properties": merged_props,
    }
    if "$defs" in schema:
        flat["$defs"] = schema["$defs"]
    return flat


def canonical_stream_argv(
    provider: str,
    model: str,
    *,
    reasoning_effort: str | None = None,
    read_only: bool = False,
    output_json_schema: dict[str, Any] | None = None,
    lead_read_tools: bool = False,
) -> tuple[str, ...]:
    if provider not in {"claude", "agy"}:
        raise ValueError("unsupported stream CLI")
    if lead_read_tools and (provider != "claude" or not read_only):
        raise ValueError("native lead read tools require a read-only claude command")
    if not model.strip():
        raise ValueError("CLI model is required")
    if provider == "claude":
        args = [
            "claude",
            "-p",
            "--output-format",
            "stream-json",
            "--disable-slash-commands",
            "--verbose",
        ]
    else:
        args = [
            "agy",
            "--input-format",
            "stream-json",
            "--output-format",
            "stream-json",
            "--disable-slash-commands",
        ]
    args.extend(["--model", model])
    efforts = {"low", "medium", "high", "xhigh", "max"}
    if provider == "agy":
        efforts.add("none")
    if reasoning_effort is not None:
        if reasoning_effort not in efforts:
            raise ValueError("unsupported CLI reasoning effort")
        args.extend(["--effort", reasoning_effort])
    args.extend(
        ["--permission-mode", "plan" if read_only else "bypassPermissions"]
        if provider == "claude"
        else ["--mode", "plan" if read_only else "accept-edits", "--dangerously-skip-permissions"]
    )
    if lead_read_tools:
        # No built-in tools at all: the session can call only the scoped read server.
        args.extend(
            [
                "--tools",
                "",
                "--strict-mcp-config",
                "--mcp-config",
                _LEAD_MCP_CONFIG,
                "--allowedTools",
                f"mcp__{LEAD_READ_SERVER}",
            ]
        )
    if output_json_schema is not None:
        args.extend(
            [
                "--json-schema",
                json.dumps(
                    _cli_json_schema(provider, output_json_schema),
                    ensure_ascii=False,
                    sort_keys=True,
                ),
            ]
        )
    return tuple(args)


def decode_stream_stdin(provider: str, stdin: str) -> object:
    """Decode the request JSON forwarded on stdin, unwrapping agy's NDJSON envelope."""
    parsed = json.loads(stdin)
    if provider != "agy":
        return parsed
    if (
        not isinstance(parsed, dict)
        or set(parsed) != {"event", "message"}
        or parsed.get("event") != "user"
    ):
        return None
    message = parsed.get("message")
    if (
        not isinstance(message, dict)
        or set(message) != {"content"}
        or not isinstance(message.get("content"), str)
    ):
        return None
    return json.loads(message["content"])


def extract_claude_rate_limits(
    events: list[dict[str, Any]], *, observed_at: datetime | None = None
) -> dict[str, Any] | None:
    """Extract secret-free 5h/7d utilization windows from Claude CLI rate_limit_event lines."""
    latest: dict[str, Any] | None = None
    for event in events:
        if event.get("type") == "rate_limit_event" and isinstance(
            event.get("rate_limit_info"), dict
        ):
            latest = event["rate_limit_info"]
    if latest is None:
        return None
    unified = latest.get("unifiedWindows")
    if not isinstance(unified, dict):
        return None
    out: dict[str, Any] = {
        "observed_at": (observed_at or datetime.now(UTC)).isoformat(),
    }
    for src_key, dst_key in (("five_hour", "five_hour"), ("seven_day", "weekly")):
        win = unified.get(src_key)
        if not isinstance(win, dict):
            continue
        util = win.get("utilization")
        resets_at = win.get("resetsAt")
        if isinstance(util, bool) or not isinstance(util, int | float) or not math.isfinite(util):
            continue
        remaining = max(0, min(100, round((1.0 - float(util)) * 100)))
        reset_iso: str | None = None
        if isinstance(resets_at, int | float) and not isinstance(resets_at, bool) and resets_at > 0:
            reset_iso = datetime.fromtimestamp(float(resets_at), UTC).isoformat()
        out[dst_key] = {"remaining_percent": remaining, "reset_at": reset_iso}
    return out if ("five_hour" in out or "weekly" in out) else None


def claude_rate_limit_snapshot_path(state_directory: Path, account_key: str) -> Path:
    safe_key = "".join(ch for ch in account_key if ch.isalnum() or ch in ("-", "_")) or "claude"
    return state_directory.parent / f".{safe_key}.rate-limits.json"


def record_claude_rate_limits(
    state_directory: Path, account_key: str, observation: dict[str, Any]
) -> None:
    """Best-effort atomic write of the latest Claude CLI rate-limit observation."""
    with suppress(OSError, ValueError):
        target = claude_rate_limit_snapshot_path(state_directory, account_key)
        tmp = target.with_suffix(".tmp")
        tmp.write_text(json.dumps(observation, ensure_ascii=False) + "\n", encoding="utf-8")
        tmp.replace(target)


def _events(stdout: str) -> list[dict[str, Any]]:
    # Also accept a single pretty-printed JSON object from the public JSON mode.
    try:
        single = json.loads(stdout)
    except (ValueError, RecursionError):
        single = None
    if isinstance(single, dict):
        return [single]
    events = []
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if isinstance(event, dict):
            events.append(event)
    return events


def _text(content: object) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(
            block["text"]
            for block in content
            if isinstance(block, dict)
            and block.get("type") == "text"
            and isinstance(block.get("text"), str)
        )
    return ""


def _event_error_text(event: dict[str, Any], event_body: dict[str, Any]) -> str:
    """Collect only error text, so metadata keys (e.g. usage) cannot steer classification."""
    candidates: list[object] = []
    for source in (event_body, event):
        candidates.append(source.get("api_error_type"))
        params = source.get("api_error_params")
        if isinstance(params, dict):
            candidates.append(params.get("server_message"))
        candidates.append(source.get("result"))
        error = source.get("error")
        if isinstance(error, dict):
            candidates.extend(error.get(key) for key in ("type", "category", "code", "message"))
        else:
            candidates.append(error)
        message = source.get("message")
        candidates.append(_text(message.get("content")) if isinstance(message, dict) else message)
        candidates.append(_text(source.get("content")))
        status = source.get("status")
        if isinstance(status, str) and status.lower() in ("cancelled", "canceled"):
            candidates.append(status)
    parts = (item for item in candidates if isinstance(item, str) and item.strip())
    return " ".join(dict.fromkeys(parts))


def _number(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    return int(value) if value >= 0 and (isinstance(value, int) or math.isfinite(value)) else None


def _error_category(message: str) -> ProviderErrorCategory:
    message = message.lower()
    groups = (
        (ProviderErrorCategory.CANCELLED, ("cancelled", "canceled", "aborted")),
        (
            ProviderErrorCategory.AUTHENTICATION,
            ("401", "unauthorized", "authentication", "expired", "login", "invalid_api_key"),
        ),
        (ProviderErrorCategory.QUOTA_EXHAUSTED, ("quota", "usage limit", "credit", "billing")),
        (ProviderErrorCategory.RATE_LIMITED, ("429", "rate_limit", "rate limit")),
        (ProviderErrorCategory.TIMEOUT, ("timeout", "timed out")),
        (
            ProviderErrorCategory.CONTEXT_TOO_LARGE,
            (
                "context_length",
                "context_too_large",
                "context limit",
                "context window",
                "prompt is too long",
                "max_tokens",
            ),
        ),
        (
            ProviderErrorCategory.PERMANENT_REQUEST,
            ("invalid_request_error", "input_schema does not support"),
        ),
        (ProviderErrorCategory.INVALID_STRUCTURED_OUTPUT, ("invalid output", "invalid_structured")),
    )
    for category, markers in groups:
        if any(marker in message for marker in markers):
            return category
    return ProviderErrorCategory.PROVIDER_UNAVAILABLE


class StreamCliAdapter:
    provider: str
    adapter_version: str

    def __init__(self, transport: CodexProcessTransport) -> None:
        self._transport = transport

    async def execute(
        self,
        request: ProviderRequest,
        profile: ProviderProfileConfig,
        cancellation: CancellationContext,
    ) -> ProviderResult:
        if profile.runtime_identity is None or profile.state_directory is None:
            raise ProviderFailure(
                ProviderErrorCategory.PERMANENT_REQUEST,
                retryable=False,
                request_sent=False,
                safe_summary="CLI profile isolation is incomplete",
            )
        if request.sandbox_reference is None:
            raise ProviderFailure(
                ProviderErrorCategory.UNSUPPORTED_CAPABILITY,
                retryable=False,
                request_sent=False,
                safe_summary="CLI execution requires an isolated sandbox",
            )
        validator = None
        if request.output_json_schema is not None:
            try:
                Draft202012Validator.check_schema(request.output_json_schema)
                validator = Draft202012Validator(request.output_json_schema)
            except SchemaError:
                raise ProviderFailure(
                    ProviderErrorCategory.PERMANENT_REQUEST,
                    retryable=False,
                    request_sent=False,
                    safe_summary="required output schema is invalid",
                ) from None
        if cancellation.requested:
            raise ProviderFailure(
                ProviderErrorCategory.CANCELLED,
                retryable=False,
                request_sent=False,
                safe_summary="CLI request cancelled before launch",
            )
        read_only = (
            Capability.CODE_EDIT not in request.required_capabilities
            or request.role in {ProviderRole.REVIEWER, ProviderRole.LEAD, ProviderRole.PLANNER}
            or request.sandbox_reference.startswith(("model-call:", "lead-turn:"))
        )
        lead_read_tools = (
            self.provider == "claude"
            and request.role is ProviderRole.LEAD
            and request.sandbox_reference.startswith("lead-turn:")
            and request.task_draft.get(LEAD_NATIVE_TOOLS_KEY) is True
        )
        payload_json = json.dumps(
            {
                "schema_version": request.schema_version,
                "role": request.role.value,
                "original_input": request.original_input,
                "task_draft": request.task_draft,
                "context": [item.model_dump(mode="json") for item in request.context],
                "output_schema": request.output_json_schema,
                "execution_policy": WHOLE_TURN_POLICY,
            },
            ensure_ascii=False,
        )
        stdin_payload = (
            json.dumps(
                {"event": "user", "message": {"content": payload_json}},
                ensure_ascii=False,
            )
            + "\n"
            if self.provider == "agy"
            else payload_json
        )
        invocation = CodexInvocation(
            argv=canonical_stream_argv(
                self.provider,
                profile.model,
                reasoning_effort=profile.model_reasoning_effort,
                read_only=read_only,
                output_json_schema=request.output_json_schema,
                lead_read_tools=lead_read_tools,
            ),
            stdin=stdin_payload,
            runtime_identity=profile.runtime_identity,
            state_directory=str(profile.state_directory),
            timeout_seconds=request.timeout_seconds,
            sandbox_reference=request.sandbox_reference,
            task_id=request.task_id,
            run_id=request.run_id,
            step_id=request.step_id,
            profile_id=profile.id,
            provider_attempt=request.provider_attempt,
            lease_generation=request.lease_generation,
        )
        try:
            result = await self._transport.run(invocation, cancellation)
        except RuntimeError as error:
            category = _error_category(str(error))
            raise ProviderFailure(
                category,
                retryable=category is not ProviderErrorCategory.CANCELLED,
                request_sent=True,
                safe_summary=f"{self.provider} supervised transport failed",
            ) from error
        events = _events(result.stdout)
        if self.provider == "claude":
            rate_limits = extract_claude_rate_limits(events)
            if rate_limits is not None:
                record_claude_rate_limits(
                    profile.state_directory,
                    profile.account_id or profile.id,
                    rate_limits,
                )
        final: dict[str, Any] = {}
        assistant: dict[str, Any] = {}
        failed = result.exit_code != 0
        errors = [result.stderr] if failed else []
        session_id = None
        for event in events:
            session_id = event.get("session_id", event.get("conversation_id", session_id))
            if event.get("type") == "assistant" or event.get("role") == "assistant":
                message = event.get("message", event)
                if isinstance(message, dict):
                    assistant = message
            # Antigravity nests its final payload under {"event": "result", "result": {...}}.
            if event.get("event") == "result" and isinstance(event.get("result"), dict):
                event_body: dict[str, Any] = event["result"]
                final = event_body
                session_id = event_body.get("conversation_id", session_id)
            else:
                event_body = event
                if event.get("type") == "result" or "result" in event:
                    final = event
            status = event_body.get("status")
            if (
                event_body.get("is_error")
                or event_body.get("type") == "error"
                or event_body.get("error")
                or (
                    isinstance(status, str)
                    and status.lower() in ("error", "failed", "cancelled", "canceled")
                )
            ):
                failed = True
                err_text = _event_error_text(event, event_body)
                if err_text:
                    errors.append(err_text)
        body = final or assistant or (events[-1] if events else {})
        usage = body.get("usage", {})
        usage = usage if isinstance(usage, dict) else {}
        cost = body.get("total_cost_usd")
        measured = NormalizedUsage(
            input_tokens=_number(usage.get("input_tokens", usage.get("prompt_tokens"))),
            output_tokens=_number(usage.get("output_tokens", usage.get("completion_tokens"))),
            cached_tokens=_number(
                usage.get(
                    "cache_read_input_tokens",
                    usage.get("cached_input_tokens", usage.get("cache_read_tokens")),
                )
            ),
            cache_creation_input_tokens=_number(usage.get("cache_creation_input_tokens")),
            cost_units=Decimal(str(cost)) if _number(cost) is not None else None,
            duration_ms=result.duration_ms,
        )
        if failed or cancellation.requested:
            error_text = "\n".join(e for e in errors if e.strip())
            category = (
                ProviderErrorCategory.CANCELLED
                if cancellation.requested
                else _error_category(error_text or _event_error_text(body, body))
            )
            raise ProviderFailure(
                category,
                retryable=category
                not in {
                    ProviderErrorCategory.CANCELLED,
                    ProviderErrorCategory.AUTHENTICATION,
                    ProviderErrorCategory.CONTEXT_TOO_LARGE,
                    ProviderErrorCategory.PERMANENT_REQUEST,
                },
                request_sent=True,
                execution_completed=True,
                usage=measured,
                safe_summary=f"{self.provider} CLI failed ({category.value})",
            )
        text = _text(
            body.get("result", body.get("response", body.get("text", body.get("content"))))
        )
        if self.provider == "agy" and not text:
            text = _text(assistant.get("content"))
        structured = None
        try:
            if validator is not None:
                structured = body.get("structured_output")
                if structured is None:
                    structured = json.loads(text)
                if not isinstance(structured, dict):
                    raise ValueError("expected object")
                validator.validate(structured)
            elif not text:
                raise ValueError("no final response")
        except (ValueError, ValidationError, RecursionError):
            raise ProviderFailure(
                ProviderErrorCategory.INVALID_STRUCTURED_OUTPUT,
                retryable=True,
                request_sent=True,
                execution_completed=True,
                usage=measured,
                safe_summary=f"{self.provider} CLI returned invalid output",
            ) from None
        finish = body.get("stop_reason", body.get("finished_reason"))
        return ProviderResult(
            status=ProviderResultStatus.SUCCEEDED,
            text=None if structured is not None else text,
            structured_output=structured,
            usage=measured,
            provider_session_id=session_id if isinstance(session_id, str) else None,
            provider_request_id=body.get("request_id")
            if isinstance(body.get("request_id"), str)
            else None,
            finish_reason=finish if isinstance(finish, str) else None,
            adapter_version=self.adapter_version,
            tool_events=extract_tool_events(result.stdout, provider=self.provider),
        )

    async def health(self, profile: ProviderProfileConfig) -> EffectiveProfileState:
        del profile
        return EffectiveProfileState()
