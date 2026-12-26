"""Build credential-injecting proxy LLM bridge configs for single-container batch jobs."""

from __future__ import annotations

import json
import secrets
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from vuzol.config.models import AccountConfig, LaunchMode, ProviderProfileConfig
from vuzol.config.registries import ConfigurationBundle
from vuzol.config.secrets import ScopedSecretResolver
from vuzol.providers.account_auth import read_go_key


@dataclass(frozen=True, slots=True)
class BatchBridgeSpec:
    proxy_config: dict[str, Any]
    sandbox_env: dict[str, str]
    allowed_hosts: tuple[str, ...]


def _pi_upstream_base_url(state_directory: Path, model: str) -> str:
    models_path = state_directory / "models.json"
    raw = json.loads(models_path.read_text(encoding="utf-8"))
    providers = raw.get("providers") if isinstance(raw, dict) else None
    if not isinstance(providers, dict):
        raise ValueError("pi models.json is missing providers")
    go = providers.get("opencode-go")
    if not isinstance(go, dict):
        raise ValueError("pi models.json is missing opencode-go")
    overrides = go.get("modelOverrides")
    if isinstance(overrides, dict):
        model_entry = overrides.get(model)
        if isinstance(model_entry, dict) and isinstance(model_entry.get("baseUrl"), str):
            return str(model_entry["baseUrl"])
    base_url = go.get("baseUrl")
    if not isinstance(base_url, str) or not base_url:
        raise ValueError("pi models.json is missing baseUrl")
    return base_url


def _resolve_upstream(
    profile: ProviderProfileConfig, resolver: ScopedSecretResolver | None
) -> tuple[str, str]:
    if profile.provider == "pi":
        if profile.state_directory is None or profile.runtime_identity is None:
            raise ValueError(f"pi batch profile '{profile.id}' has no state_directory")
        account = AccountConfig(
            id=profile.account_id or profile.id,
            service="opencode-go",
            provider="pi",
            launch_mode=LaunchMode.CLI,
            auth_method="static_api_key",
            state_directory=profile.state_directory,
            runtime_identity=profile.runtime_identity,
            concurrency_limit=profile.concurrency_limit,
        )
        key = read_go_key(account).get_secret_value()
        base_url = _pi_upstream_base_url(profile.state_directory, profile.model)
        return base_url, key
    if profile.provider == "openai-compatible":
        if profile.api_base_url is None or profile.credential_reference is None:
            raise ValueError(f"batch profile '{profile.id}' lacks api_base_url or credential")
        if resolver is None:
            raise ValueError("secret resolver is unavailable for batch bridge")
        key = resolver.get(profile.credential_reference, f"profile:{profile.id}").get_secret_value()
        return str(profile.api_base_url), key
    raise ValueError(f"provider '{profile.provider}' does not support batch bridge")


def build_batch_bridge_spec(
    batch_profile_id: str,
    registries: ConfigurationBundle,
    resolver: ScopedSecretResolver | None,
    *,
    max_concurrency: int = 32,
    max_requests: int = 5000,
    request_timeout_seconds: float = 120.0,
) -> BatchBridgeSpec:
    """Resolve an ephemeral proxy-only credential bridge for parallel LLM calls in a sandbox."""
    profile = registries.profiles.get(batch_profile_id)
    if not profile.enabled:
        raise ValueError(f"batch profile '{batch_profile_id}' is disabled")
    base_url, api_key = _resolve_upstream(profile, resolver)
    parsed = urlsplit(base_url)
    hostname = (parsed.hostname or "").lower()
    if parsed.scheme != "https" or not hostname or (parsed.port not in (None, 443)):
        raise ValueError(f"batch upstream URL must be HTTPS on port 443: {base_url}")
    path_prefix = parsed.path.rstrip("/")
    if not path_prefix:
        path_prefix = "/v1"
    ephemeral_token = secrets.token_hex(32)
    bounded_concurrency = max(1, min(int(max_concurrency), 64))
    bounded_requests = max(1, min(int(max_requests), 100_000))
    proxy_config: dict[str, Any] = {
        "token": ephemeral_token,
        "upstream_host": hostname,
        "upstream_port": 443,
        "upstream_path_prefix": path_prefix,
        "upstream_api_key": api_key,
        "allowed_models": [profile.model],
        "max_concurrency": bounded_concurrency,
        "max_requests": bounded_requests,
        "request_timeout_seconds": float(request_timeout_seconds),
    }
    if hostname == "opencode.ai":
        # OpenCode Go refuses requests without a per-conversation routing id.
        proxy_config["upstream_headers"] = {
            "x-opencode-session": str(uuid.uuid4()),
            "x-opencode-client": "vuzol",
        }
    sandbox_env = {
        "VUZOL_BATCH_BASE_URL": "http://vuzol-proxy:8888/v1",
        "VUZOL_BATCH_API_KEY": ephemeral_token,
        "VUZOL_BATCH_MODEL": profile.model,
        "VUZOL_BATCH_MAX_CONCURRENCY": str(bounded_concurrency),
        "VUZOL_BATCH_MAX_REQUESTS": str(bounded_requests),
    }
    return BatchBridgeSpec(
        proxy_config=proxy_config,
        sandbox_env=sandbox_env,
        allowed_hosts=(hostname,),
    )
