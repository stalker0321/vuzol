"""Unit tests for the proxy batch LLM bridge and connect_proxy extensions."""

from __future__ import annotations

import asyncio
import json
import ssl
import uuid
from pathlib import Path
from unittest.mock import patch

import pytest
from pydantic import HttpUrl

from vuzol.config.models import CostClass, LaunchMode, ProviderProfileConfig, ProviderRole
from vuzol.config.registries import (
    ConfigurationBundle,
    ProfileRegistry,
    ProjectRegistry,
    SandboxRegistry,
    TopicRegistry,
)
from vuzol.config.secrets import ScopedSecretResolver, SecretResolutionError
from vuzol.execution.batch_bridge import build_batch_bridge_spec
from vuzol.execution.connect_proxy import (
    ConnectProxyError,
    ConnectProxyPolicy,
    _BridgeState,
    _handle_client,
)
from vuzol.execution.egress import AllowedConnectTarget
from vuzol.execution.proxy_service import _render_policy


def _base_policy_dict() -> dict[str, object]:
    return {
        "version": 1,
        "targets": [{"hostname": "opencode.ai", "port": 443}],
        "connect_timeout_seconds": 10,
        "idle_timeout_seconds": 60,
        "tunnel_timeout_seconds": 7200,
        "maximum_bytes_per_direction": 1_048_576,
    }


def test_render_policy_preserves_v1_shape_and_adds_optional_bridge() -> None:
    targets = (AllowedConnectTarget(hostname="opencode.ai", port=443, purpose="upstream"),)
    plain = json.loads(_render_policy(targets))
    assert "llm_bridge" not in plain
    assert plain["tunnel_timeout_seconds"] == 1800

    with_bridge = json.loads(
        _render_policy(
            targets,
            tunnel_timeout_seconds=7200,
            llm_bridge={
                "token": "secret-tok",
                "upstream_host": "opencode.ai",
                "upstream_port": 443,
                "upstream_path_prefix": "/inference/go/openai/v1",
                "upstream_api_key": "upstream-key",
                "allowed_models": ["deepseek-v4.1-flash"],
                "max_concurrency": 32,
                "max_requests": 5000,
                "request_timeout_seconds": 120.0,
            },
        )
    )
    assert with_bridge["tunnel_timeout_seconds"] == 7200
    assert with_bridge["llm_bridge"]["max_concurrency"] == 32


def test_connect_proxy_policy_loads_with_and_without_bridge(tmp_path: Path) -> None:
    p1 = tmp_path / "plain.json"
    p1.write_text(json.dumps(_base_policy_dict()), encoding="utf-8")
    loaded1 = ConnectProxyPolicy.load(p1)
    assert loaded1.llm_bridge is None
    assert loaded1.tunnel_timeout_seconds == 7200

    p2 = tmp_path / "bridge.json"
    p2.write_text(
        json.dumps(
            {
                **_base_policy_dict(),
                "llm_bridge": {
                    "token": "tok-123",
                    "upstream_host": "opencode.ai",
                    "upstream_port": 443,
                    "upstream_path_prefix": "/inference/go/openai/v1",
                    "upstream_api_key": "upstream-secret",
                    "allowed_models": ["deepseek-v4.1-flash"],
                    "max_concurrency": 16,
                    "max_requests": 100,
                    "request_timeout_seconds": 30,
                },
            }
        ),
        encoding="utf-8",
    )
    loaded2 = ConnectProxyPolicy.load(p2)
    assert loaded2.llm_bridge is not None
    assert loaded2.llm_bridge.allowed_models == frozenset({"deepseek-v4.1-flash"})
    assert loaded2.llm_bridge.max_concurrency == 16
    assert loaded2.llm_bridge.upstream_headers == ()

    p_headers = tmp_path / "bridge_headers.json"
    with_headers = json.loads(p2.read_text(encoding="utf-8"))
    with_headers["llm_bridge"]["upstream_headers"] = {
        "x-opencode-session": "ses-123",
        "x-opencode-client": "vuzol",
    }
    p_headers.write_text(json.dumps(with_headers), encoding="utf-8")
    loaded_headers = ConnectProxyPolicy.load(p_headers)
    assert loaded_headers.llm_bridge is not None
    assert loaded_headers.llm_bridge.upstream_headers == (
        ("x-opencode-session", "ses-123"),
        ("x-opencode-client", "vuzol"),
    )

    for bad_headers in (
        {"Authorization": "Bearer evil"},
        {"Host": "evil.example"},
        {"x-good": "val\r\nEvil: 1"},
        {"x-good": "не-ascii"},
        {"x good": "space-in-name"},
    ):
        p_bad_hdr = tmp_path / "bad_hdr.json"
        bad_hdr = json.loads(p2.read_text(encoding="utf-8"))
        bad_hdr["llm_bridge"]["upstream_headers"] = bad_headers
        p_bad_hdr.write_text(json.dumps(bad_hdr), encoding="utf-8")
        with pytest.raises(ConnectProxyError):
            ConnectProxyPolicy.load(p_bad_hdr)

    p_bad = tmp_path / "bad.json"
    bad = json.loads(p2.read_text(encoding="utf-8"))
    bad["llm_bridge"]["upstream_host"] = "localhost"
    p_bad.write_text(json.dumps(bad), encoding="utf-8")
    with pytest.raises(ConnectProxyError):
        ConnectProxyPolicy.load(p_bad)


def test_build_batch_bridge_spec_pi_and_openai_compatible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pi_state = tmp_path / "pi-go-a"
    pi_state.mkdir(mode=0o700)
    auth = pi_state / "auth.json"
    auth.write_text(json.dumps({"opencode-go": {"type": "api_key", "key": "sk-go-test"}}))
    auth.chmod(0o600)
    (pi_state / "models.json").write_text(
        json.dumps(
            {
                "providers": {
                    "opencode-go": {
                        "baseUrl": "https://opencode.ai/inference/go/openai/v1",
                    }
                }
            }
        )
    )

    pi_profile = ProviderProfileConfig(
        id="pi-opencode-go-a",
        provider="pi",
        model="deepseek-v4.1-flash",
        launch_mode=LaunchMode.CLI,
        roles=frozenset({ProviderRole.EXECUTOR}),
        capabilities=frozenset(),
        cost_class=CostClass.CHEAP,
        supported_task_types=frozenset({"code"}),
        runtime_identity="vuzol-sandbox",
        state_directory=pi_state,
        credential_required=False,
        concurrency_limit=4,
    )
    api_profile = ProviderProfileConfig(
        id="inbox-flash-a",
        provider="openai-compatible",
        model="deepseek-chat",
        launch_mode=LaunchMode.API,
        roles=frozenset({ProviderRole.SUMMARIZER}),
        capabilities=frozenset(),
        cost_class=CostClass.CHEAP,
        supported_task_types=frozenset({"code"}),
        api_base_url=HttpUrl("https://api.deepseek.com/v1"),
        credential_reference="env:BATCH_DEEPSEEK_KEY",
        credential_required=True,
        concurrency_limit=4,
    )
    monkeypatch.setenv("BATCH_DEEPSEEK_KEY", "sk-ds-test")

    projects = ProjectRegistry((), repository_root=tmp_path)
    registries = ConfigurationBundle(
        projects=projects,
        profiles=ProfileRegistry((pi_profile, api_profile)),
        topics=TopicRegistry((), projects=projects),
        sandboxes=SandboxRegistry(()),
        revision="rev-1",
    )
    resolver = ScopedSecretResolver(
        access_policy={"env:BATCH_DEEPSEEK_KEY": frozenset({"profile:inbox-flash-a"})},
        secret_file_root=tmp_path,
    )

    pi_spec = build_batch_bridge_spec(
        "pi-opencode-go-a", registries, resolver, max_concurrency=40, max_requests=1000
    )
    assert pi_spec.allowed_hosts == ("opencode.ai",)
    assert pi_spec.proxy_config["upstream_host"] == "opencode.ai"
    assert pi_spec.proxy_config["upstream_path_prefix"] == "/inference/go/openai/v1"
    assert pi_spec.proxy_config["upstream_api_key"] == "sk-go-test"
    assert pi_spec.proxy_config["upstream_headers"]["x-opencode-client"] == "vuzol"
    assert str(uuid.UUID(pi_spec.proxy_config["upstream_headers"]["x-opencode-session"]))
    assert pi_spec.sandbox_env["VUZOL_BATCH_BASE_URL"] == "http://vuzol-proxy:8888/v1"
    assert pi_spec.sandbox_env["VUZOL_BATCH_API_KEY"] == pi_spec.proxy_config["token"]
    assert pi_spec.sandbox_env["VUZOL_BATCH_MODEL"] == "deepseek-v4.1-flash"
    assert pi_spec.sandbox_env["VUZOL_BATCH_MAX_CONCURRENCY"] == "40"

    api_spec = build_batch_bridge_spec("inbox-flash-a", registries, resolver)
    assert api_spec.allowed_hosts == ("api.deepseek.com",)
    assert api_spec.proxy_config["upstream_path_prefix"] == "/v1"
    assert api_spec.proxy_config["upstream_api_key"] == "sk-ds-test"
    assert "upstream_headers" not in api_spec.proxy_config

    denied_resolver = ScopedSecretResolver(access_policy={}, secret_file_root=tmp_path)
    with pytest.raises(SecretResolutionError):
        build_batch_bridge_spec("inbox-flash-a", registries, denied_resolver)


async def _raw_http(port: int, payload: bytes) -> bytes:
    reader, writer = await asyncio.open_connection("127.0.0.1", port)
    writer.write(payload)
    await writer.drain()
    data = await reader.read()
    writer.close()
    await writer.wait_closed()
    return data


@pytest.mark.anyio
async def test_connect_proxy_bridge_auth_model_limit_and_relay(tmp_path: Path) -> None:
    policy_path = tmp_path / "policy.json"
    policy_path.write_text(
        json.dumps(
            {
                **_base_policy_dict(),
                "llm_bridge": {
                    "token": "ephemeral-secret",
                    "upstream_host": "opencode.ai",
                    "upstream_port": 443,
                    "upstream_path_prefix": "/inference/go/openai/v1",
                    "upstream_api_key": "real-upstream-key",
                    "allowed_models": ["deepseek-v4.1-flash"],
                    "max_concurrency": 4,
                    "max_requests": 2,
                    "request_timeout_seconds": 10,
                    "upstream_headers": {
                        "x-opencode-session": "ses-test-123",
                        "x-opencode-client": "vuzol",
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    policy = ConnectProxyPolicy.load(policy_path)
    state = _BridgeState(policy.llm_bridge)  # type: ignore[arg-type]

    async def fake_upstream(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        head = await reader.readuntil(b"\r\n\r\n")
        assert b"POST /inference/go/openai/v1/chat/completions HTTP/1.1" in head
        assert b"Authorization: Bearer real-upstream-key" in head
        assert b"x-opencode-session: ses-test-123" in head
        assert b"x-opencode-client: vuzol" in head
        resp = b'{"id":"1","choices":[]}'
        writer.write(
            b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
            + f"Content-Length: {len(resp)}\r\nConnection: close\r\n\r\n".encode("ascii")
            + resp
        )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    upstream_srv = await asyncio.start_server(fake_upstream, "127.0.0.1", 0)
    up_port = upstream_srv.sockets[0].getsockname()[1]

    async def fake_resolve(_host: str, _port: int) -> tuple[int, tuple[object, ...]]:
        import socket

        return socket.AF_INET, ("127.0.0.1", up_port)

    async def fake_open(
        family: int,
        sockaddr: tuple[object, ...],
        timeout_seconds: float,
        *,
        ssl_context: ssl.SSLContext | None = None,
        server_hostname: str | None = None,
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        del family, timeout_seconds, ssl_context, server_hostname
        return await asyncio.open_connection(str(sockaddr[0]), int(sockaddr[1]))  # type: ignore[call-overload]

    proxy_srv = await asyncio.start_server(
        lambda r, w: _handle_client(r, w, policy, state), "127.0.0.1", 0
    )
    proxy_port = proxy_srv.sockets[0].getsockname()[1]

    try:
        with (
            patch("vuzol.execution.connect_proxy._resolve_public", fake_resolve),
            patch("vuzol.execution.connect_proxy._open_pinned_connection", fake_open),
        ):
            r401 = await _raw_http(
                proxy_port,
                b"POST /v1/chat/completions HTTP/1.1\r\nHost: vuzol-proxy:8888\r\n"
                b"Authorization: Bearer wrong\r\nContent-Length: 2\r\n\r\n{}",
            )
            assert r401.startswith(b"HTTP/1.1 401 Unauthorized")

            bad_body = json.dumps({"model": "gpt-99"}).encode()
            r403 = await _raw_http(
                proxy_port,
                b"POST /v1/chat/completions HTTP/1.1\r\nHost: vuzol-proxy:8888\r\n"
                b"Authorization: Bearer ephemeral-secret\r\n"
                + f"Content-Length: {len(bad_body)}\r\n\r\n".encode("ascii")
                + bad_body,
            )
            assert r403.startswith(b"HTTP/1.1 403 Forbidden")

            good_body = json.dumps({"model": "deepseek-v4.1-flash", "messages": []}).encode()
            r200a = await _raw_http(
                proxy_port,
                b"POST http://vuzol-proxy:8888/v1/chat/completions HTTP/1.1\r\n"
                b"Host: vuzol-proxy:8888\r\n"
                b"Authorization: Bearer ephemeral-secret\r\n"
                + f"Content-Length: {len(good_body)}\r\n\r\n".encode("ascii")
                + good_body,
            )
            assert r200a.startswith(b"HTTP/1.1 200 OK")
            assert b'{"id":"1","choices":[]}' in r200a

            r200b = await _raw_http(
                proxy_port,
                b"POST /v1/chat/completions HTTP/1.1\r\nHost: vuzol-proxy:8888\r\n"
                b"Authorization: Bearer ephemeral-secret\r\n"
                + f"Content-Length: {len(good_body)}\r\n\r\n".encode("ascii")
                + good_body,
            )
            assert r200b.startswith(b"HTTP/1.1 200 OK")

            r429 = await _raw_http(
                proxy_port,
                b"POST /v1/chat/completions HTTP/1.1\r\nHost: vuzol-proxy:8888\r\n"
                b"Authorization: Bearer ephemeral-secret\r\n"
                + f"Content-Length: {len(good_body)}\r\n\r\n".encode("ascii")
                + good_body,
            )
            assert r429.startswith(b"HTTP/1.1 429 Too Many Requests")
    finally:
        proxy_srv.close()
        await proxy_srv.wait_closed()
        upstream_srv.close()
        await upstream_srv.wait_closed()


@pytest.mark.anyio
@pytest.mark.parametrize("ending", ["invalid_body", "disconnect"])
async def test_a_request_still_sending_its_body_already_counts(tmp_path: Path, ending: str) -> None:
    policy_path = tmp_path / "policy.json"
    bridge = {
        "token": "ephemeral-secret",
        "upstream_host": "opencode.ai",
        "upstream_port": 443,
        "upstream_path_prefix": "/v1",
        "upstream_api_key": "real-upstream-key",
        "allowed_models": ["deepseek-v4.1-flash"],
        "max_concurrency": 4,
        "max_requests": 1,
        "request_timeout_seconds": 10,
    }
    policy_path.write_text(json.dumps({**_base_policy_dict(), "llm_bridge": bridge}))
    policy = ConnectProxyPolicy.load(policy_path)
    assert policy.llm_bridge is not None
    state = _BridgeState(policy.llm_bridge)
    head = (
        b"POST /v1/chat/completions HTTP/1.1\r\nHost: vuzol-proxy:8888\r\n"
        b"Authorization: Bearer ephemeral-secret\r\nContent-Length: 2\r\n\r\n"
    )
    proxy = await asyncio.start_server(
        lambda reader, writer: _handle_client(reader, writer, policy, state), "127.0.0.1", 0
    )
    port = proxy.sockets[0].getsockname()[1]
    try:
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        writer.write(head)
        async with asyncio.timeout(2):
            while state.request_count == 0:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
        # The only slot is taken, although the first body has not arrived.
        assert (await _raw_http(port, head + b"{}")).startswith(b"HTTP/1.1 429")

        # Nothing went upstream, so the slot comes back.
        if ending == "invalid_body":
            writer.write(b"[]")
            assert (await reader.read()).startswith(b"HTTP/1.1 400")
        writer.close()
        await writer.wait_closed()
        async with asyncio.timeout(2):
            while state.request_count:  # noqa: ASYNC110
                await asyncio.sleep(0.01)
    finally:
        proxy.close()
        await proxy.wait_closed()
