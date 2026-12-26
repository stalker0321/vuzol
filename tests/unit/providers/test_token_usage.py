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


@pytest.mark.parametrize(
    ("provider", "written", "total"),
    [
        ("claude", 30_000, 47_486),
        ("claude", None, 17_486),
        # Where cached tokens are a detail of the prompt, so are the written ones.
        ("codex", 30_000, 17_484),
    ],
)
def test_cache_writes_are_part_of_a_separately_counted_prompt(provider, written, total) -> None:
    assert total_input_tokens(provider, 2, 17_484, written) == total
