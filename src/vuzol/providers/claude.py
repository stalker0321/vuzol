"""Official claude CLI harness over the supervised sandbox transport."""

from typing import Any

from vuzol.providers.stream_cli import StreamCliAdapter, canonical_stream_argv


def canonical_claude_argv(
    model: str,
    *,
    reasoning_effort: str | None = None,
    read_only: bool = False,
    output_json_schema: dict[str, Any] | None = None,
    lead_read_tools: bool = False,
) -> tuple[str, ...]:
    return canonical_stream_argv(
        "claude",
        model,
        reasoning_effort=reasoning_effort,
        read_only=read_only,
        output_json_schema=output_json_schema,
        lead_read_tools=lead_read_tools,
    )


class ClaudeCliAdapter(StreamCliAdapter):
    provider = "claude"
    adapter_version = "claude-cli.v1"
