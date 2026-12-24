"""Leads see which servers are connected, and nothing that would open one."""

import asyncio
import json
import tempfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from tests.unit.leadership.test_read_tools import run_read
from tests.unit.leadership.test_tool_loop import profile, snapshot

from vuzol.config.models import LaunchMode, ProviderRole
from vuzol.config.settings import ExecutionNode
from vuzol.leadership import node_inventory as inventory_module
from vuzol.leadership.node_inventory import node_inventory, probe_node
from vuzol.leadership.provider_model import _prompt
from vuzol.storage.models import ServerOpRequest

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def sockets() -> Any:
    # pytest's tmp_path can exceed the 108-byte Unix socket path limit.
    with tempfile.TemporaryDirectory(prefix="vz") as directory:
        yield Path(directory)


@asynccontextmanager
async def docker(path: Path, answer: bytes | None) -> AsyncIterator[None]:
    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        if answer is None:
            await asyncio.sleep(1)
        else:
            writer.write(answer)
            await writer.drain()
        writer.close()

    async with await asyncio.start_unix_server(serve, path=str(path)):
        yield


def _node(name: str, socket: Path, **changes: Any) -> ExecutionNode:
    return ExecutionNode(id=name, docker_socket=socket, **changes)


async def test_probe_tells_a_dead_tunnel_from_a_dead_node(
    sockets: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(inventory_module, "_PROBE_SECONDS", 0.2)
    path = sockets / "node.sock"
    assert await probe_node(path) == "tunnel_down"
    assert await probe_node(sockets / "elsewhere/node.sock") == "unknown"
    async with docker(path, b"HTTP/1.0 200 OK\r\n\r\nOK"):
        assert await probe_node(path) == "reachable"
    # The socket file outlives the server, as after a killed ssh.
    path.unlink(missing_ok=True)
    for answer in (None, b"", b"HTTP/1.0 500 Internal Server Error\r\n\r\n", b"x" * 100_000):
        async with docker(path, answer):
            assert await probe_node(path) == "not_responding"
        path.unlink(missing_ok=True)


async def test_inventory_describes_nodes_without_any_access_detail(sockets: Path) -> None:
    pi = profile().model_copy(
        update={
            "id": "pi_worker",
            "provider": "pi",
            "launch_mode": LaunchMode.CLI,
            "roles": frozenset({ProviderRole.EXECUTOR}),
        }
    )
    claude = pi.model_copy(update={"id": "claude_worker", "provider": "claude"})
    socket = sockets / "vps.sock"
    nodes = [
        _node("vps-ua", socket, label="Kyiv VPS", geo_region="ua", provider_parallelism=2),
        _node("workstation", sockets / "none.sock"),
    ]
    async with docker(socket, b"HTTP/1.0 200 OK\r\n\r\nOK"):
        local, vps, workstation = await node_inventory(nodes, [pi, claude])
    assert (local["id"], local["remote_ops"]) == ("local", False)
    assert set(local["worker_profiles"]) == {"pi_worker", "claude_worker"}
    assert (vps["label"], vps["reachability"], vps["geo_region"]) == ("Kyiv VPS", "reachable", "ua")
    assert (vps["worker_profiles"], vps["remote_ops"]) == (["pi_worker"], True)
    # No coding lanes, and no runbook names it.
    assert (workstation["worker_profiles"], workstation["remote_ops"]) == ([], False)
    assert workstation["reachability"] == "tunnel_down"
    rendered = json.dumps([local, vps, workstation])
    assert not [word for word in (".sock", str(sockets), "ssh", "key", "@") if word in rendered]


async def test_every_lead_sees_the_inventory_and_can_read_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    nodes = [{"id": "local"}, {"id": "vps-ua", "reachability": "reachable", "remote_ops": True}]
    source = replace(snapshot(), project_id="ua-vpn", result_context={"node_inventory": nodes})
    prompt = _prompt(source)
    assert '"id": "vps-ua"' in prompt and "read_node_inventory" in prompt

    done = ServerOpRequest(
        id=source.goal_id,
        project_id="ua-vpn",
        op_id="remote_node_status",
        params={"node": "vps-ua"},
        state="succeeded",
        created_at=datetime(2026, 12, 24, tzinfo=UTC),
        output="up 3 days",
    )
    session = AsyncMock()
    session.scalars.return_value = [done]
    result = await run_read(monkeypatch, "read_node_inventory", {}, source=source, session=session)
    local, vps = result["nodes"]
    assert local == {"id": "local"}
    assert vps["last_server_op"]["output"] == "up 3 days"
    query = str(session.scalars.await_args.args[0])
    assert "server_op_requests.project_id =" in query
