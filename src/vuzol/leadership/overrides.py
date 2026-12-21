"""Per-step execution overrides: target node, worker profile, and batch LLM bridge."""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from vuzol.config.models import LaunchMode, ProviderProfileConfig, ProviderRole
from vuzol.config.settings import ExecutionNode

_LOCAL_ALIASES = frozenset({"local", "локально", "локалка", "main", "here", "местный", "тут"})

_WORKER_SHORTHANDS: dict[str, tuple[str | None, tuple[str, ...]]] = {
    "opus": ("claude", ("opus",)),
    "опус": ("claude", ("opus",)),
    "sonnet": ("claude", ("sonnet",)),
    "соннет": ("claude", ("sonnet",)),
    "neon": ("agy", ("neon",)),
    "неон": ("agy", ("neon",)),
    "helium": ("agy", ("helium",)),
    "гелий": ("agy", ("helium",)),
    # Legacy aliases keep resolving, now to Helium.
    "hydrogen": ("agy", ("helium",)),
    "гидроген": ("agy", ("helium",)),
    "deepseek": ("pi", ("deepseek",)),
    "дипсик": ("pi", ("deepseek",)),
    "pi": ("pi", ("deepseek",)),
    "muse": ("pi", ("muse",)),
    "мьюз": ("pi", ("muse",)),
    "spark": ("pi", ("muse", "spark")),
    "спарк": ("pi", ("muse", "spark")),
    "mimo": ("pi", ("mimo",)),
    "мимо": ("pi", ("mimo",)),
    "codex": ("codex", ()),
    "кодекс": ("codex", ()),
    "sol": ("codex", ("sol",)),
    "сол": ("codex", ("sol",)),
}

_BATCH_SHORTHANDS: dict[str, tuple[str | None, tuple[str, ...]]] = {
    "deepseek": (None, ("deepseek",)),
    "дипсик": (None, ("deepseek",)),
    "pi": ("pi", ("deepseek",)),
    "muse": (None, ("muse",)),
    "мьюз": (None, ("muse",)),
    "mimo": (None, ("mimo",)),
    "мимо": (None, ("mimo",)),
}


class StepOverride(BaseModel):
    """Normalized execution overrides bound to a goal or plan item."""

    model_config = ConfigDict(extra="forbid")

    worker_profile: str | None = None
    target_node: str | None = None
    batch_profile: str | None = None
    batch_max_concurrency: int | None = Field(default=None, ge=1, le=64)
    batch_max_requests: int | None = Field(default=None, ge=1, le=50_000)

    def as_compact_dict(self) -> dict[str, Any]:
        return {k: v for k, v in self.model_dump().items() if v is not None}


def resolve_node_selector(selector: str | None, nodes: Sequence[ExecutionNode]) -> str | None:
    """Resolve a user-facing node name/alias (e.g. 'nl', 'нл', 'local') to a canonical node id."""
    if selector is None:
        return None
    normalized = selector.strip().casefold()
    if not normalized:
        return None
    if normalized in _LOCAL_ALIASES:
        return "local"
    for node in nodes:
        candidates = [node.id, *([node.label] if node.label else []), *node.aliases]
        if any(candidate.strip().casefold() == normalized for candidate in candidates if candidate):
            return node.id
    raise ValueError(f"unknown target_node: {selector}")


def _match_profile(
    selector: str,
    candidates: tuple[ProviderProfileConfig, ...],
    shorthands: dict[str, tuple[str | None, tuple[str, ...]]],
    *,
    kind: str,
) -> str:
    normalized = selector.strip().casefold()
    for profile in candidates:
        if profile.id.casefold() == normalized:
            return profile.id
    spec = shorthands.get(normalized)
    if spec is not None:
        req_provider, needles = spec
        matched = [
            profile
            for profile in candidates
            if (req_provider is None or profile.provider == req_provider)
            and (
                not needles
                or any(
                    needle in profile.id.casefold() or needle in profile.model.casefold()
                    for needle in needles
                )
            )
        ]
        if matched:
            if req_provider == "pi" or any(p.provider == "pi" for p in matched):
                pi_matches = [p for p in matched if p.provider == "pi"]
                if pi_matches:
                    return sorted(pi_matches, key=lambda p: p.id)[0].id
            return sorted(matched, key=lambda p: p.id)[0].id
    substring_matches = [
        profile
        for profile in candidates
        if normalized in profile.model.casefold() or normalized in profile.id.casefold()
    ]
    if len(substring_matches) == 1:
        return substring_matches[0].id
    if len(substring_matches) > 1:
        ids = ", ".join(p.id for p in substring_matches[:5])
        raise ValueError(f"ambiguous {kind} '{selector}': matches {ids}")
    raise ValueError(f"unknown {kind}: {selector}")


def resolve_worker_profile(
    selector: str | None, profiles: Iterable[ProviderProfileConfig]
) -> str | None:
    """Resolve a profile id or shorthand (e.g. 'opus', 'neon') to an enabled CLI executor."""
    if selector is None or not selector.strip():
        return None
    candidates = tuple(
        profile
        for profile in profiles
        if profile.enabled
        and profile.launch_mode is LaunchMode.CLI
        and ProviderRole.EXECUTOR in profile.roles
    )
    return _match_profile(selector, candidates, _WORKER_SHORTHANDS, kind="worker_profile")


def resolve_batch_profile(
    selector: str | None, profiles: Iterable[ProviderProfileConfig]
) -> str | None:
    """Resolve a profile id or shorthand to an enabled pi or openai-compatible batch profile."""
    if selector is None or not selector.strip():
        return None
    candidates = tuple(
        profile
        for profile in profiles
        if profile.enabled and profile.provider in {"pi", "openai-compatible"}
    )
    return _match_profile(selector, candidates, _BATCH_SHORTHANDS, kind="batch_profile")


def validate_node_profile_pair(
    target_node: str | None,
    profile_id: str | None,
    profiles_by_id: Mapping[str, ProviderProfileConfig],
) -> None:
    """Remote nodes only execute pi CLI profiles; reject incompatible explicit pairs."""
    if target_node is None or target_node == "local" or profile_id is None:
        return
    profile = profiles_by_id.get(profile_id)
    if profile is None or profile.provider != "pi":
        raise ValueError(
            f"remote node '{target_node}' supports only pi profiles, not '{profile_id}'"
        )


def resolve_step_override(
    *,
    target_node: str | None = None,
    worker_profile: str | None = None,
    batch_profile: str | None = None,
    batch_max_concurrency: int | None = None,
    batch_max_requests: int | None = None,
    nodes: Sequence[ExecutionNode],
    profiles: Iterable[ProviderProfileConfig],
) -> StepOverride:
    """Resolve and validate raw override selectors against runtime configuration."""
    profile_tuple = tuple(profiles)
    by_id = {profile.id: profile for profile in profile_tuple}
    resolved_node = resolve_node_selector(target_node, nodes)
    resolved_worker = resolve_worker_profile(worker_profile, profile_tuple)
    resolved_batch = resolve_batch_profile(batch_profile, profile_tuple)
    validate_node_profile_pair(resolved_node, resolved_worker, by_id)
    return StepOverride(
        worker_profile=resolved_worker,
        target_node=resolved_node,
        batch_profile=resolved_batch,
        batch_max_concurrency=batch_max_concurrency,
        batch_max_requests=batch_max_requests,
    )


def describe_available_targets(
    nodes: Sequence[ExecutionNode],
    profiles: Iterable[ProviderProfileConfig],
) -> dict[str, Any]:
    """Summarize execution nodes and selectable worker/batch profiles for planners and MCP."""
    profile_tuple = tuple(profiles)
    node_list: list[dict[str, Any]] = [
        {
            "id": "local",
            "label": "Local control host",
            "aliases": ["local", "локально", "локалка"],
            "supports_all_cli_profiles": True,
            "fetch_policy": "neutral",
            "geo_region": "eu",
        }
    ]
    for node in nodes:
        node_list.append(
            {
                "id": node.id,
                "label": node.label or node.id,
                "aliases": list(node.aliases),
                "provider_parallelism": node.provider_parallelism,
                "model_call_parallelism": node.model_call_parallelism,
                "remote_pi_only": True,
                "fetch_policy": node.fetch_policy,
                "geo_region": node.geo_region,
            }
        )
    worker_profiles = [
        {
            "id": profile.id,
            "provider": profile.provider,
            "model": profile.model,
            "remote_capable": profile.provider == "pi",
        }
        for profile in profile_tuple
        if profile.enabled
        and profile.launch_mode is LaunchMode.CLI
        and ProviderRole.EXECUTOR in profile.roles
    ]
    batch_profiles = [
        {
            "id": profile.id,
            "provider": profile.provider,
            "model": profile.model,
        }
        for profile in profile_tuple
        if profile.enabled and profile.provider in {"pi", "openai-compatible"}
    ]
    return {
        "nodes": node_list,
        "worker_profiles": sorted(worker_profiles, key=lambda item: str(item["id"])),
        "batch_profiles": sorted(batch_profiles, key=lambda item: str(item["id"])),
    }
