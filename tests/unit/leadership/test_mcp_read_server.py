"""Native lead reads: a real MCP client, the real relay process, the real read tools."""

import asyncio
import json
import os
import shutil
import sys
import tempfile
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

pytest.importorskip("mcp")
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from tests.unit.leadership.test_read_tools import Factory, repository  # noqa: F401 - shared fixture
from tests.unit.leadership.test_tool_loop import snapshot

from vuzol.config.settings import HardLimits
from vuzol.leadership import mcp_read_server, read_tools
from vuzol.leadership.fencing import TurnClaim
from vuzol.leadership.invocation_context import TurnInvocationContext, current_turn
from vuzol.leadership.mcp_read_server import current_lead_reads, lead_read_session
from vuzol.leadership.model import LeadModelUnavailable

pytestmark = pytest.mark.anyio

COMMON = {
    "read_status",
    "read_result",
    "recall",
    "read_job",
    "read_node_inventory",
    "list_files",
    "read_file",
    "search_code",
    "git_inspect",
}


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
def root():
    # pytest's tmp_path can exceed the 108-byte Unix socket path limit.
    path = Path(tempfile.mkdtemp(prefix="vz"))
    yield path
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
def row(monkeypatch):
    monkeypatch.setattr(read_tools, "invocation_current", AsyncMock(return_value=True))
    return SimpleNamespace(state="sending", tool_audit=[])


@asynccontextmanager
async def serving(root, row, *, source=None, repository=None, **limits):  # noqa: F811
    source = source or snapshot()
    db = AsyncMock()
    db.scalar.return_value = row
    context = TurnInvocationContext(
        TurnClaim(source.goal_id, uuid.uuid4(), "worker", 1, 1),
        uuid.uuid4(),
        source.project_id,
        1,
        1,
        1,
    )
    token = current_turn.set(context)
    try:
        async with lead_read_session(
            Factory(db), source, root=root, limits=HardLimits(**limits), repository=repository
        ) as session:
            yield session
    finally:
        current_turn.reset(token)


@asynccontextmanager
async def client(session):
    parameters = StdioServerParameters(
        command=sys.executable, args=["-I", "-S", str(session.directory / "relay.py")]
    )
    async with stdio_client(parameters) as streams, ClientSession(*streams) as connected:
        await connected.initialize()
        yield connected


def value(result):
    return json.loads(result.content[0].text)


async def test_lists_only_the_projects_read_tools_with_the_validated_schemas(root, row):
    from dataclasses import replace

    async with serving(root, row) as session:
        assert not session.connected
        async with client(session) as mcp:
            tools = {tool.name: tool for tool in (await mcp.list_tools()).tools}
        assert session.connected
    assert set(tools) == COMMON
    assert all(tool.annotations.readOnlyHint for tool in tools.values())
    assert tools["read_file"].inputSchema == read_tools.ReadFileArgs.model_json_schema()
    assert tools["read_file"].inputSchema["additionalProperties"] is False
    async with (
        serving(root, row, source=replace(snapshot(), project_id="vuzol")) as session,
        client(session) as mcp,
    ):
        names = {tool.name for tool in (await mcp.list_tools()).tools}
    assert names == COMMON | {"read_system_diagnostics"}


async def test_reads_the_repository_and_rejects_escapes_and_secrets(
    root,
    row,
    repository,  # noqa: F811
):
    (repository / "outside").symlink_to("/etc/passwd")
    async with (
        serving(root, row, repository=repository, lead_tool_calls_per_round=16) as session,
        client(session) as mcp,
    ):
        good = await mcp.call_tool("read_file", {"path": "src/app.py"})
        assert "needle2" in value(good)["content"] and not good.isError
        for path in ("../x", "/etc/passwd", ".env", ".git/config", "outside"):
            refused = await mcp.call_tool("read_file", {"path": path})
            assert refused.isError, path
            assert value(refused)["error"] in {"unsafe_path", "sensitive_path_blocked"}
        diff = await mcp.call_tool("git_inspect", {"action": "show"})
        assert "rotated" not in diff.content[0].text
        assert "[redacted sensitive file]" in value(diff)["output"]
        items = session.results(0)
    assert [audit["name"] for audit in row.tool_audit] == ["read_file"] * 6 + ["git_inspect"]
    assert all("result" not in audit for audit in row.tool_audit)
    assert items[0].source == "untrusted_lead_tool_result"


async def test_bad_arguments_unknown_tools_and_foreign_diagnostics_are_errors(root, row):
    async with serving(root, row) as session, client(session) as mcp:
        for name, args in (
            ("read_file", {}),
            ("read_status", {"goal_id": str(uuid.uuid4())}),
            ("Bash", {"command": "id"}),
        ):
            result = await mcp.call_tool(name, args)
            assert result.isError and value(result) == {"error": "invalid_tool_call"}
        result = await mcp.call_tool("read_system_diagnostics", {})
        assert value(result) == {"error": "system_diagnostics_forbidden"}
    assert row.tool_audit[2]["name"] == "Bash"


async def test_call_and_byte_limits_hold_for_the_whole_session(root, row, monkeypatch):
    monkeypatch.setattr(read_tools, "execute_read", AsyncMock(return_value={"text": "я" * 500}))
    limits = {"lead_tool_rounds": 1, "lead_tool_calls_per_round": 2}
    async with serving(root, row, **limits) as session, client(session) as mcp:
        # Parallel calls share one budget.
        results = await asyncio.gather(*(mcp.call_tool("read_status", {}) for _ in range(3)))
        assert [r.isError for r in results].count(True) == 1
        assert {"tool_call_limit"} == {value(r)["error"] for r in results if r.isError}
    row.tool_audit = []
    async with serving(root, row, lead_tool_total_bytes=300) as session, client(session) as mcp:
        assert value(await mcp.call_tool("read_status", {}))["truncated"] is True
        assert value(await mcp.call_tool("read_status", {}))["error"] == "tool_byte_limit"
    assert sum(audit["result_bytes"] for audit in row.tool_audit) <= 300


async def test_an_identical_native_read_returns_a_hint(root, row, monkeypatch):
    execute = AsyncMock(return_value={"content": "text"})
    monkeypatch.setattr(read_tools, "execute_read", execute)
    async with serving(root, row) as session, client(session) as mcp:
        # Parallel calls too: the first one runs, the second finds its result.
        first, again = await asyncio.gather(
            *(mcp.call_tool("read_file", {"path": "a.py"}) for _ in range(2))
        )
        other = await mcp.call_tool("read_file", {"path": "b.py"})
    assert value(first) == value(other) == {"content": "text"}
    assert "already read earlier in this turn" in value(again)["hint"] and not again.isError
    assert execute.await_count == 2
    assert [audit.get("duplicate", False) for audit in row.tool_audit] == [False, True, False]


@pytest.mark.parametrize(
    "error,expected",
    [
        (LeadModelUnavailable("lead_model_unavailable"), "read_authority_unavailable"),
        (RuntimeError("postgresql://user:hunter2@db"), "tool_failed"),  # pragma: allowlist secret
    ],
)
async def test_failures_do_not_leak_details(root, row, monkeypatch, error, expected):
    monkeypatch.setattr(read_tools, "execute_read", AsyncMock(side_effect=error))
    async with serving(root, row) as session, client(session) as mcp:
        result = await mcp.call_tool("read_status", {})
    assert result.isError and value(result) == {"error": expected}


async def test_calls_after_the_send_is_settled_are_refused(root, row, monkeypatch):
    monkeypatch.setattr(read_tools, "execute_read", AsyncMock(return_value={"secret": 1}))
    row.state = "unknown"
    async with serving(root, row) as session, client(session) as mcp:
        result = await mcp.call_tool("read_status", {})
    assert value(result) == {"error": "read_authority_unavailable"}


async def test_other_methods_and_garbage_do_not_break_the_connection(root, row):
    async with serving(root, row) as session:
        reader, writer = await asyncio.open_unix_connection(session.directory / "lead.sock")
        writer.write(b'not json\n{"jsonrpc":"2.0","id":7,"method":"server/discover"}\n')
        writer.write(b'{"jsonrpc":"2.0","id":8,"method":"ping"}\n')
        answers = {}
        while 8 not in answers:
            message = json.loads(await asyncio.wait_for(reader.readline(), 5))
            answers[message.get("id")] = message
        writer.close()
    assert answers[7]["error"]["code"] == -32601
    assert not row.tool_audit


async def test_session_directory_is_private_scoped_and_removed(root, row):
    stale = root / mcp_read_server.SESSION_DIR_NAME / "old"
    stale.mkdir(parents=True)
    past = time.time() - 7200
    os.utime(stale, (past, past))
    async with serving(root, row) as session:
        assert not stale.exists()
        assert session.directory.parent.stat().st_mode & 0o777 == 0o700
        assert sorted(p.name for p in session.directory.iterdir()) == ["lead.sock", "relay.py"]
        assert current_lead_reads.get() is session
        directory = session.directory
    assert current_lead_reads.get() is None
    assert not directory.exists()


async def test_unusable_root_or_missing_mcp_extra_falls_back(root, row, monkeypatch):
    async with serving(root / ("x" * 120), row) as session:
        assert session is None
    monkeypatch.setitem(sys.modules, "mcp.server.lowlevel", None)
    async with serving(root, row) as session:
        assert session is None and current_lead_reads.get() is None
    assert list((root / mcp_read_server.SESSION_DIR_NAME).iterdir()) == []


async def test_errors_of_the_turn_itself_are_not_swallowed(root, row):
    with pytest.raises(OSError, match="provider"):
        async with serving(root, row):
            raise OSError("provider")
