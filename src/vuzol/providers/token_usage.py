"""What ``usage_records`` token counts mean for each provider.

Adapters store the provider's own numbers, and providers disagree about the prompt count:

* Codex and OpenAI-compatible APIs report the whole prompt, with cached tokens as a detail
  of it (``prompt_tokens_details.cached_tokens``, ``cached_input_tokens``);
* the CLIs below report cache reads in a separate counter next to ``input_tokens``
  (``cache_read_input_tokens``, ``cache_read_tokens``, Pi's ``cacheRead``), so the prompt is
  the sum of the two. Claude also counts the tokens it writes to the cache apart
  (``cache_creation_input_tokens``); they are part of the prompt too.
"""

SEPARATE_CACHE_PROVIDERS = frozenset({"claude", "anthropic", "pi", "grok", "agy"})


def total_input_tokens(
    provider: str,
    input_tokens: int | None,
    cached_tokens: int | None,
    cache_creation_input_tokens: int | None = None,
) -> int:
    """The whole prompt, cached part included; never less than the cached part."""
    uncached_or_total = max(0, input_tokens or 0)
    cached = max(0, cached_tokens or 0)
    if provider in SEPARATE_CACHE_PROVIDERS:
        return uncached_or_total + max(0, cache_creation_input_tokens or 0) + cached
    return max(uncached_or_total, cached)
