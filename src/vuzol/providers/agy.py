"""Official agy CLI harness over the supervised sandbox transport."""

from typing import Any

from vuzol.providers.stream_cli import StreamCliAdapter, canonical_stream_argv


def canonical_agy_argv(
    model: str,
    *,
    reasoning_effort: str | None = None,
    read_only: bool = False,
    output_json_schema: dict[str, Any] | None = None,
) -> tuple[str, ...]:
    return canonical_stream_argv(
        "agy",
        model,
        reasoning_effort=reasoning_effort,
        read_only=read_only,
        output_json_schema=output_json_schema,
    )


class AntigravityCliAdapter(StreamCliAdapter):
    provider = "agy"
    adapter_version = "agy-cli.v1"
