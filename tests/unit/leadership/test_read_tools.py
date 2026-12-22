"""The lead read protocol is exclusive, strict at execution, and byte bounded."""

import json
import subprocess
import uuid
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from jsonschema import Draft202012Validator
from pydantic import ValidationError
from sqlalchemy.dialects import postgresql
from sqlalchemy.sql.elements import TextClause
from tests.unit.leadership.test_tool_loop import snapshot

from vuzol.config.settings import HardLimits
from vuzol.leadership.fencing import TurnClaim
from vuzol.leadership.invocation_context import TurnInvocationContext, current_turn
from vuzol.leadership.model import LeadSnapshot
from vuzol.leadership.persistence import LeadershipInference, ManagedGoal
from vuzol.leadership.provider_model import decision_schema, parse_lead_response
from vuzol.leadership.read_tools import execute_read, parse_tool_call
from vuzol.storage.models import (
    InboxItem,
    InboxMessage,
    SubscriptionLimitSnapshotRow,
    Task,
    TransactionalOutbox,
)
from vuzol.storage.types import DeliveryStatus, TaskStatus


@pytest.fixture
def anyio_backend():
    return "asyncio"


NOW = datetime(2026, 12, 22, tzinfo=UTC)


def test_schema_accepts_exclusive_decision_or_reads_and_preserves_legacy_parser():
    schema = decision_schema(tools_allowed=True)
    assert decision_schema(tools_allowed=True)["type"] == "object"
    validator = Draft202012Validator(schema)
    final = {"reply": "", "commands": []}
    reads = {"tool_calls": [{"name": "read_status", "args": {}}]}
    assert validator.is_valid(final)
    assert validator.is_valid(reads)
    assert not validator.is_valid({**final, **reads})
    assert not validator.is_valid({**reads, "extra": True})
    assert not validator.is_valid({"tool_calls": []})
    assert not Draft202012Validator(decision_schema(tools_allowed=False)).is_valid(reads)
    legacy = {"reply": "", "commands": [{"name": "read_status", "payload": {}, "reason": ""}]}
    assert not validator.is_valid(legacy)
    assert parse_lead_response(legacy).commands[0].name == "read_status"
    assert "recall" in json.dumps(schema)


@pytest.mark.parametrize(
    "call",
    [
        None,
        {"name": "delete", "args": {}},
        {"name": "read_status", "args": {"goal_id": str(uuid.uuid4())}},
        {"name": "read_result", "args": {}, "extra": True},
        {"name": "recall", "args": {}},
        {"name": "recall", "args": {"query": " "}},
        {"name": "recall", "args": {"query": "x" * 201}},
        {"name": "recall", "args": {"query": "x", "project": "another"}},
        {"name": "recall", "args": {"query": "x", "limit": 9}},
        {"name": "recall", "args": {"query": "x", "limit": True}},
        {"name": "recall", "args": {"query": "x", "limit": "2"}},
    ],
)
def test_malformed_calls_reach_the_server_for_a_tool_error(call):
    # Adapters validate this envelope before the server can report a tool error.
    assert Draft202012Validator(decision_schema(tools_allowed=True)).is_valid(
        {"tool_calls": [call]}
    )
    with pytest.raises(ValidationError):
        parse_tool_call(call)


def test_recall_defaults_and_hard_limits():
    call = parse_tool_call({"name": "recall", "args": {"query": " previous approach "}})
    assert call.args.model_dump() == {"query": "previous approach", "project": "this", "limit": 8}
    limits = HardLimits()
    assert limits.lead_tool_rounds == 3
    assert limits.lead_tool_calls_per_round == 4
    assert limits.lead_tool_result_bytes == 8192
    assert limits.lead_tool_total_bytes == 24576


def test_read_job_is_a_strict_scoped_read():
    job_id = str(uuid.uuid4())
    call = parse_tool_call({"name": "read_job", "args": {"job_id": job_id}})
    assert call.args.model_dump() == {"job_id": job_id}
    for args in ({}, {"job_id": "bad"}, {"job_id": job_id, "goal_id": str(uuid.uuid4())}):
        with pytest.raises(ValidationError):
            parse_tool_call({"name": "read_job", "args": args})
    assert "read_job" in json.dumps(decision_schema(tools_allowed=True))


def _git(repository: Path, *args: str) -> None:
    subprocess.run(["git", "-C", str(repository), *args], check=True, capture_output=True)


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    root = tmp_path / "project"
    (root / "src").mkdir(parents=True)
    _git(root, "init", "-q", "-b", "main")
    _git(root, "config", "user.email", "t@example.com")
    _git(root, "config", "user.name", "T")
    (root / "src" / "app.py").write_text("def hello():\n    return 'needle'\n")
    (root / "README.md").write_text("needle in docs\n")
    (root / ".env").write_text("TOKEN=supersecret\n")
    (root / ".gitignore").write_text("*.pyc\n")
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", "init")
    (root / "src" / "app.py").write_text("def hello():\n    return 'needle2'\n")
    (root / ".env").write_text("TOKEN=rotated\n")
    _git(root, "commit", "-qam", "change")
    return root


class Factory:
    def __init__(self, session: Any) -> None:
        self.session = session

    @asynccontextmanager
    async def begin(self):
        yield self.session


async def run_read(
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    args: dict[str, Any],
    *,
    repository: Path | None = None,
    source: LeadSnapshot | None = None,
    session: Any = None,
) -> dict[str, Any]:
    source = source or snapshot()
    session = session or AsyncMock()
    monkeypatch.setattr(
        "vuzol.leadership.read_tools.invocation_current", AsyncMock(return_value=True)
    )
    token = current_turn.set(
        TurnInvocationContext(
            TurnClaim(source.goal_id, uuid.uuid4(), "worker", 1, 1),
            uuid.uuid4(),
            source.project_id,
            1,
            1,
            1,
        )
    )
    try:
        return await execute_read(
            Factory(session),  # type: ignore[arg-type]
            source,
            parse_tool_call({"name": name, "args": args}),
            repository=repository,
        )
    finally:
        current_turn.reset(token)


@pytest.mark.parametrize(
    "name,args",
    [
        ("list_files", {"limit": 501}),
        ("read_file", {}),
        ("read_file", {"path": "a", "start_line": 0}),
        ("search_code", {"query": ""}),
        ("search_code", {"query": "a", "limit": 101}),
        ("git_inspect", {"action": "push"}),
        ("read_system_diagnostics", {"section": "secrets"}),
        ("read_system_diagnostics", {"limit": 31}),
    ],
)
def test_new_tools_reject_invalid_arguments(name, args):
    with pytest.raises(ValidationError):
        parse_tool_call({"name": name, "args": args})


@pytest.mark.anyio
async def test_list_and_read_files(monkeypatch, repository):
    listing = await run_read(monkeypatch, "list_files", {}, repository=repository)
    assert set(listing["files"]) == {".gitignore", "README.md", "src/app.py"}
    nested = await run_read(monkeypatch, "list_files", {"path": "src"}, repository=repository)
    assert nested["files"] == ["src/app.py"]
    head = await run_read(
        monkeypatch, "read_file", {"path": "src/app.py", "start_line": 2}, repository=repository
    )
    assert head["content"] == "2:     return 'needle2'"
    old = await run_read(
        monkeypatch, "read_file", {"path": "./src/app.py", "ref": "HEAD~1"}, repository=repository
    )
    assert "return 'needle'" in old["content"]
    dotfile = await run_read(
        monkeypatch, "read_file", {"path": ".gitignore"}, repository=repository
    )
    assert dotfile["content"] == "1: *.pyc"


@pytest.mark.anyio
async def test_search_code_narrows_by_path_and_glob(monkeypatch, repository):
    async def paths(**args: Any) -> list[str]:
        found = await run_read(monkeypatch, "search_code", args, repository=repository)
        return [match["path"] for match in found["matches"]]

    assert await paths(query="needle") == ["README.md", "src/app.py"]
    assert await paths(query="needle", path="src") == ["src/app.py"]
    assert await paths(query="needle", glob="*.md") == ["README.md"]
    assert await paths(query="needle", path="src", glob="*.py") == ["src/app.py"]
    assert await paths(query="needle", path="src", glob="*.md") == []
    assert await paths(query="rotated") == []


@pytest.mark.anyio
async def test_git_inspect_actions_hide_secret_files(monkeypatch, repository):
    async def inspect(**args: Any) -> dict[str, Any]:
        return await run_read(monkeypatch, "git_inspect", args, repository=repository)

    log = await inspect()
    assert [commit["subject"] for commit in log["commits"]] == ["change", "init"]
    branches = await inspect(action="branches")
    assert [branch["branch"] for branch in branches["branches"]] == ["main"]
    for action in ("diff", "show"):
        output = (await inspect(action=action))["output"]
        assert "needle2" in output and "rotated" not in output
    (repository / "src" / "app.py").write_text("changed\n")
    (repository / ".env").write_text("TOKEN=again\n")
    status = await inspect(action="status")
    assert "src/app.py" in status["output"] and ".env" not in status["output"]


@pytest.mark.anyio
@pytest.mark.parametrize(
    "name,args,error",
    [
        ("read_file", {"path": ".env"}, "sensitive_path_blocked"),
        ("read_file", {"path": "./.env"}, "sensitive_path_blocked"),
        ("read_file", {"path": "notes.txt"}, "sensitive_path_blocked"),
        ("read_file", {"path": "../outside"}, "unsafe_path"),
        ("read_file", {"path": "/etc/passwd"}, "unsafe_path"),
        ("list_files", {"path": ".git"}, "unsafe_path"),
        ("search_code", {"query": "x", "path": ".env"}, "sensitive_path_blocked"),
        ("git_inspect", {"action": "show", "ref": "--output=x"}, "invalid_git_ref"),
    ],
)
async def test_repository_tools_return_errors_for_blocked_input(
    monkeypatch, repository, name, args, error
):
    (repository / "notes.txt").symlink_to(".env")
    assert await run_read(monkeypatch, name, args, repository=repository) == {"error": error}


@pytest.mark.anyio
@pytest.mark.parametrize("missing", [True, False])
async def test_unavailable_repository(monkeypatch, tmp_path, missing):
    result = await run_read(
        monkeypatch, "list_files", {}, repository=tmp_path / "absent" if missing else None
    )
    assert result == {"error": "repository_unavailable"}


class DiagnosticsSession:
    """Answers each read with the rows registered for its mapped class."""

    def __init__(self, rows: dict[type, list[Any]]) -> None:
        self.rows = rows
        self.statements: list[Any] = []

    async def execute(self, statement: Any) -> SimpleNamespace:
        self.statements.append(statement)
        if isinstance(statement, TextClause):
            return SimpleNamespace(all=list)
        entity = statement.column_descriptions[0]["entity"]
        return SimpleNamespace(all=lambda: self.rows.get(entity, []))


@pytest.mark.anyio
async def test_system_diagnostics_is_forbidden_outside_vuzol(monkeypatch):
    session = DiagnosticsSession({})
    result = await run_read(monkeypatch, "read_system_diagnostics", {}, session=session)
    assert result == {"error": "system_diagnostics_forbidden"}
    assert [str(statement) for statement in session.statements] == ["SET TRANSACTION READ ONLY"]


def limit_row() -> SimpleNamespace:
    return SimpleNamespace(
        profile_id="lead",
        company="openai",
        five_hour_remaining_percent=40,
        five_hour_reset_at=NOW,
        weekly_remaining_percent=None,
        ok=True,
        detail=None,
        observed_at=NOW,
    )


@pytest.mark.anyio
async def test_system_diagnostics_overview_for_vuzol(monkeypatch):
    failed = SimpleNamespace(
        phase="lead",
        profile_id="lead",
        state="received",
        result={
            "status": "failed",
            "failure": {"category": "timeout"},
            "usage": {"input_tokens": 7},
            "text": "not reported",
        },
        created_at=NOW,
    )
    session = DiagnosticsSession(
        {
            ManagedGoal: [("active", 2)],
            LeadershipInference: [failed],
            TransactionalOutbox: [(DeliveryStatus.DEAD_LETTER, 3)],
            SubscriptionLimitSnapshotRow: [limit_row()],
        }
    )
    result = await run_read(
        monkeypatch,
        "read_system_diagnostics",
        {},
        source=replace(snapshot(), project_id="vuzol"),
        session=session,
    )
    assert result["section"] == "overview"
    assert result["goals"] == {"active": 2, "waiting": 0}
    assert result["outbox"] == {"dead_letter": 3}
    assert result["limits"][0]["five_hour_reset_at"] == NOW.isoformat()
    inference = result["failed_inferences"][0]
    assert inference["failure_category"] == "timeout"
    assert inference["input_tokens"] == 7 and inference["output_tokens"] is None
    assert "not reported" not in json.dumps(result)
    assert str(session.statements[0]) == "SET TRANSACTION READ ONLY"
    compiled = [s.compile(dialect=postgresql.dialect()) for s in session.statements[1:]]
    assert any("failed" in query.params.values() for query in compiled)


@pytest.mark.anyio
@pytest.mark.parametrize("section", ["goals", "tasks", "outbox", "limits", "inbox"])
async def test_system_diagnostics_sections(monkeypatch, section):
    row_id = uuid.uuid4()
    session = DiagnosticsSession(
        {
            ManagedGoal: [
                SimpleNamespace(
                    id=row_id,
                    project_id="vuzol",
                    lifecycle="waiting",
                    waiting_reason="model_idle",
                    version=4,
                    updated_at=NOW,
                )
            ],
            Task: [
                SimpleNamespace(
                    id=row_id, project_id=None, status=TaskStatus.FAILED, updated_at=NOW
                )
            ],
            TransactionalOutbox: [
                SimpleNamespace(
                    destination="telegram",
                    operation_type="send",
                    status=DeliveryStatus.AMBIGUOUS,
                    last_error_category="timeout",
                    created_at=NOW,
                )
            ],
            SubscriptionLimitSnapshotRow: [limit_row()],
            InboxItem: [SimpleNamespace(title="Book", kind="book", created_at=NOW)],
            InboxMessage: [SimpleNamespace(received_at=NOW, forward_label=None, body="x" * 500)],
        }
    )
    result = await run_read(
        monkeypatch,
        "read_system_diagnostics",
        {"section": section},
        source=replace(snapshot(), project_id="vuzol"),
        session=session,
    )
    assert result["section"] == section
    json.dumps(result)
    if section == "inbox":
        assert result["items"][0]["title"] == "Book"
        assert len(result["messages"][0]["body"]) == 200
    else:
        assert len(result[section]) == 1


@pytest.mark.anyio
async def test_system_diagnostics_latest_inferences(monkeypatch):
    pending = SimpleNamespace(
        phase="planner", profile_id="p", state="sending", result=None, created_at=NOW
    )
    result = await run_read(
        monkeypatch,
        "read_system_diagnostics",
        {"section": "inferences"},
        source=replace(snapshot(), project_id="vuzol"),
        session=DiagnosticsSession({LeadershipInference: [pending]}),
    )
    assert result["inferences"][0]["state"] == "sending"
    assert result["inferences"][0]["status"] is None
