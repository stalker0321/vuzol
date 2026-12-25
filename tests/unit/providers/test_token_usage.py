"""Prompt size across providers that count cached tokens differently."""

import pytest

from vuzol.providers.token_usage import total_input_tokens


@pytest.mark.parametrize(
    ("provider", "input_tokens", "cached_tokens", "total"),
    [
        # Cache reads next to the uncached input.
        ("claude", 164_000, 4_000_000, 4_164_000),
        ("pi", 100, 300, 400),
        ("grok", 7, 3, 10),
        ("agy", 120, 40, 160),
        # Cached tokens as a part of the whole prompt.
        ("openai-compatible", 1518, 1024, 1518),
        ("codex", 143, 100, 143),
        ("unheard-of", 10, 4, 10),
        # A cached part larger than the prompt still cannot exceed 100%.
        ("codex", 100, 250, 250),
        ("claude", None, 5, 5),
        ("codex", None, None, 0),
    ],
)
def test_total_input_tokens(provider, input_tokens, cached_tokens, total) -> None:
    assert total_input_tokens(provider, input_tokens, cached_tokens) == total
