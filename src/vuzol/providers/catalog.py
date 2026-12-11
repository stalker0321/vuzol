"""Installed transport adapters, independent of project roles and model names."""

from collections.abc import Callable

from vuzol.config.models import (
    LaunchMode,
    ProviderProfileConfig,
    conversation_compatible,
    supported_profile,
)
from vuzol.providers.agy import AntigravityCliAdapter
from vuzol.providers.claude import ClaudeCliAdapter
from vuzol.providers.codex import CodexCliAdapter
from vuzol.providers.grok import GrokCliAdapter
from vuzol.providers.kimi import KimiCliAdapter
from vuzol.providers.pi import PiCliAdapter
from vuzol.providers.ports import CodexProcessTransport, ProviderAdapter

CLI_ADAPTERS: dict[str, Callable[[CodexProcessTransport], ProviderAdapter]] = {
    "claude": ClaudeCliAdapter,
    "agy": AntigravityCliAdapter,
    "codex": CodexCliAdapter,
    "grok": GrokCliAdapter,
    "kimi": KimiCliAdapter,
    "pi": PiCliAdapter,
}

CONVERSATION_TASK_TYPE = "discussion_agent_internal"

__all__ = [
    "CLI_ADAPTERS",
    "CONVERSATION_TASK_TYPE",
    "cli_adapter",
    "conversation_compatible",
    "credential_access_policy",
    "supported_profile",
]


def cli_adapter(
    profile: ProviderProfileConfig, transport: CodexProcessTransport
) -> ProviderAdapter:
    if profile.launch_mode is not LaunchMode.CLI or profile.provider not in CLI_ADAPTERS:
        raise ValueError(f"unsupported CLI adapter: {profile.id}")
    return CLI_ADAPTERS[profile.provider](transport)


def credential_access_policy(
    profiles: tuple[ProviderProfileConfig, ...],
) -> dict[str, frozenset[str]]:
    """One account credential can serve several explicitly configured profiles."""
    policy: dict[str, set[str]] = {}
    for profile in profiles:
        if profile.credential_reference is not None:
            policy.setdefault(profile.credential_reference, set()).add(f"profile:{profile.id}")
    return {reference: frozenset(consumers) for reference, consumers in policy.items()}
