"""Frozen model calls reach the official harness in a workspace-free sandbox."""

import json
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.unit.execution._execution_helpers import _seccomp_profile
from tests.unit.providers.test_pi_adapter import profile
from vuzol.config.models import NetworkPolicy, SandboxNetworkMode, SandboxProfileConfig
from vuzol.execution.domain import MountMode
from vuzol.model_calls.queue import ModelCallClaim
from vuzol.model_calls.request import provider_request
from vuzol.model_calls.transport import ModelCallSandboxTransport
from vuzol.providers.agy import AntigravityCliAdapter
from vuzol.providers.claude import ClaudeCliAdapter
from vuzol.workflows.ports import CancellationContext


@pytest.mark.anyio
@pytest.mark.parametrize("adapter_type", [ClaudeCliAdapter, AntigravityCliAdapter])
async def test_frozen_model_call_schema_and_state_mount(tmp_path, monkeypatch, adapter_type):
    configured = profile().model_copy(
        update={
            "provider": adapter_type.provider,
            "state_directory": tmp_path,
            "runtime_network": NetworkPolicy.model_validate(
                {
                    "enabled": True,
                    "destinations": [
                        {"url": "https://provider.example", "purpose": "official CLI"}
                    ],
                }
            ),
        }
    )
    claim = ModelCallClaim(uuid.uuid4(), "executor", 1)
    call = SimpleNamespace(
        id=claim.call_id,
        profile_id=configured.id,
        purpose="test",
        timeout_seconds=60,
        request={
            "system": "Follow policy",
            "user": "untrusted input",
            "output_schema": {"type": "object"},
        },
    )
    req = provider_request(call, claim)
    capture = MagicMock(run=AsyncMock(side_effect=LookupError("captured")))
    with pytest.raises(LookupError, match="captured"):
        await adapter_type(capture).execute(req, configured, CancellationContext())
    invocation = capture.run.call_args.args[0]
    session = AsyncMock()
    session.get.return_value = call
    session.scalar.return_value = None
    session.add = MagicMock(side_effect=lambda row: setattr(row, "id", uuid.uuid4()))
    factory = MagicMock()
    factory.begin.return_value.__aenter__.return_value = session
    monkeypatch.setattr("vuzol.model_calls.transport.call_current", AsyncMock(return_value=True))
    seccomp, digest = _seccomp_profile(tmp_path)
    settings = SimpleNamespace(
        execution=SimpleNamespace(
            model_call_mcp_servers={},
            model_call_sandbox_profile="test",
            sandbox_seccomp_profile=seccomp,
            sandbox_seccomp_profile_sha256=digest,
        )
    )
    sandbox = SandboxProfileConfig(
        id="test", image="test@sha256:" + "a" * 64, network_mode=SandboxNetworkMode.HTTPS_PROXY
    )
    registries = SimpleNamespace(
        profiles=SimpleNamespace(get=lambda key: configured),
        sandboxes=SimpleNamespace(get=lambda key: sandbox),
    )
    transport = ModelCallSandboxTransport(MagicMock(), factory, settings, registries, MagicMock())
    envelope, targets, _ = await transport._prepare(invocation, claim)
    assert targets and envelope.sandbox.empty_workspace
    assert "plan" in envelope.argv
    assert json.loads(envelope.argv[-1]) == call.request["output_schema"]
    (mount,) = envelope.sandbox.mounts
    assert mount.source == tmp_path and mount.mode is MountMode.READ_WRITE
    assert str(mount.target) == f"/{adapter_type.provider}-home"
    changed = json.loads(invocation.stdin)
    changed["output_schema"] = {"type": "string"}
    from dataclasses import replace

    with pytest.raises(ValueError, match="frozen call"):
        await transport._prepare(replace(invocation, stdin=json.dumps(changed)), claim)
