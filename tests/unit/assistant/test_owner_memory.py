# ruff: noqa: RUF001
"""The assistant reads and writes the global owner memory shared with the project leads."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any, ClassVar
from unittest.mock import AsyncMock, Mock

import pytest

from vuzol.assistant import service
from vuzol.assistant.schemas import RememberNote, Turn
from vuzol.assistant.service import AssistantWorker
from vuzol.leadership.notebooks import NOTEBOOK_BYTES
from vuzol.storage.repositories.memory_units import Notebook
from vuzol.storage.types import MemoryScope, MemoryUnitStatus


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class FakeUnits:
    """In-memory stand-in for the notebook part of MemoryUnitRepository."""

    rows: ClassVar[list[Any]] = []

    def __init__(self, session: Any) -> None:
        pass

    async def lock_notebook(self, scope: MemoryScope, project_id: str | None) -> None:
        return None

    async def lock_note(self, note_id: uuid.UUID) -> Any:
        return next((row for row in self.rows if row.id == note_id), None)

    async def notebook(self, *, scope: MemoryScope, project_id: str | None = None) -> Notebook:
        notes = tuple(
            row
            for row in self.rows
            if row.scope == scope
            and row.project_id == project_id
            and row.status == MemoryUnitStatus.OBSERVATION
        )
        return Notebook(notes, sum(len(row.text.encode("utf-8")) for row in notes))

    async def create_unit(self, **values: Any) -> Any:
        row = SimpleNamespace(id=uuid.uuid4(), superseded_by=None, **values)
        self.rows.append(row)
        return row

    async def retract_note(self, note: Any) -> bool:
        note.status = MemoryUnitStatus.RETRACTED
        return True

    async def supersede_note(self, note: Any, *, superseded_by: uuid.UUID) -> bool:
        note.status = MemoryUnitStatus.SUPERSEDED
        note.superseded_by = superseded_by
        return True


@pytest.fixture
def units(monkeypatch: pytest.MonkeyPatch) -> Iterator[type[FakeUnits]]:
    FakeUnits.rows = []
    monkeypatch.setattr(service, "MemoryUnitRepository", FakeUnits)
    yield FakeUnits
    FakeUnits.rows = []


def _worker() -> AssistantWorker:
    return object.__new__(AssistantWorker)


def _note(text: str, *, scope: MemoryScope = MemoryScope.GLOBAL) -> Any:
    return SimpleNamespace(
        id=uuid.uuid4(),
        text=text,
        scope=scope,
        project_id=None if scope == MemoryScope.GLOBAL else "demo",
        status=MemoryUnitStatus.OBSERVATION,
        unit_type="notebook_note",
    )


def _turn(**values: Any) -> Turn:
    return Turn(reply="Ок", **values)


def _texts(rows: list[Any]) -> list[str]:
    return [row.text for row in rows if row.status == MemoryUnitStatus.OBSERVATION]


@pytest.mark.anyio
async def test_context_includes_global_owner_memory(units: type[FakeUnits]) -> None:
    kept = _note("Живёт в Амстердаме")
    units.rows += [kept, _note("Проектная заметка", scope=MemoryScope.PROJECT)]
    session = AsyncMock()
    session.scalars.return_value = []

    @asynccontextmanager
    async def factory() -> Any:
        yield session

    worker = _worker()
    worker._factory = factory  # type: ignore[assignment]
    worker._settings = SimpleNamespace(
        history_turns=0, chat_id=1, message_thread_id=2, timezone="Europe/Amsterdam"
    )  # type: ignore[assignment]
    worker._projects_view = AsyncMock(return_value=[])  # type: ignore[method-assign]
    worker._pending_reminders = AsyncMock(return_value=[])  # type: ignore[method-assign]
    worker._pending_watches = AsyncMock(return_value=[])  # type: ignore[method-assign]
    worker._replied_news = AsyncMock(return_value=[])  # type: ignore[method-assign]
    entry = SimpleNamespace(
        id=uuid.uuid4(),
        role="owner",
        body="привет",
        chat_id=1,
        message_thread_id=2,
        reply_to_message_id=None,
    )

    context = await worker._context(entry, {}, 1)  # type: ignore[arg-type]

    assert context["owner_memory"] == [{"id": str(kept.id), "text": "Живёт в Амстердаме"}]


@pytest.mark.anyio
async def test_remember_creates_global_notes_visible_to_leads(units: type[FakeUnits]) -> None:
    lines = await _worker()._keep_owner_memory(
        Mock(), _turn(remember=[RememberNote(text="  Любит эспрессо  ")])
    )

    assert lines == ["📌 Запомнила: Любит эспрессо"]
    (row,) = units.rows
    assert (row.scope, row.project_id, row.unit_type, row.status) == (
        MemoryScope.GLOBAL,
        None,
        "notebook_note",
        MemoryUnitStatus.OBSERVATION,
    )
    notebook = await FakeUnits(None).notebook(scope=MemoryScope.GLOBAL)
    assert [note.text for note in notebook.notes] == ["Любит эспрессо"]


@pytest.mark.anyio
async def test_replaces_supersedes_and_forget_retracts(units: type[FakeUnits]) -> None:
    old, stale = _note("Живёт в Берлине"), _note("Старый факт")
    units.rows += [old, stale]

    lines = await _worker()._keep_owner_memory(
        Mock(),
        _turn(
            remember=[RememberNote(text="Живёт в Амстердаме", replaces=str(old.id))],
            forget=[str(stale.id), "not-a-uuid", str(uuid.uuid4())],
        ),
    )

    assert old.status == MemoryUnitStatus.SUPERSEDED
    assert stale.status == MemoryUnitStatus.RETRACTED
    assert _texts(units.rows) == ["Живёт в Амстердаме"]
    assert lines == ["🧹 Забыла: Старый факт", "📌 Запомнила: Живёт в Амстердаме"]


@pytest.mark.anyio
async def test_bad_replaces_still_saves_the_note(units: type[FakeUnits]) -> None:
    lines = await _worker()._keep_owner_memory(
        Mock(), _turn(remember=[RememberNote(text="Работает ночью", replaces="garbage")])
    )

    assert lines == ["📌 Запомнила: Работает ночью"]
    assert _texts(units.rows) == ["Работает ночью"]


@pytest.mark.anyio
async def test_budget_overflow_and_secrets_are_rejected_gracefully(
    units: type[FakeUnits],
) -> None:
    filler = _note("я" * 590)  # 1180 bytes
    units.rows += [_note("я" * 590) for _ in range(3)] + [filler]
    assert sum(len(row.text.encode()) for row in units.rows) > NOTEBOOK_BYTES[MemoryScope.GLOBAL]

    lines = await _worker()._keep_owner_memory(
        Mock(),
        _turn(
            remember=[
                RememberNote(text="Ещё один факт"),
                RememberNote(text="password: hunter2 api_key=sk-abcdefghijklmnop"),
            ]
        ),
    )

    assert len(lines) == 1 and lines[0].startswith("⚠️ Память о тебе заполнена")
    assert "Ещё один факт" not in _texts(units.rows)
    assert len(units.rows) == 4


@pytest.mark.anyio
async def test_replacing_a_note_frees_its_budget(units: type[FakeUnits]) -> None:
    big = [_note("я" * 590) for _ in range(3)]  # 3540 bytes of 4000
    units.rows += big

    lines = await _worker()._keep_owner_memory(
        Mock(), _turn(remember=[RememberNote(text="ю" * 590, replaces=str(big[0].id))])
    )

    assert lines == [f"📌 Запомнила: {'ю' * 590}"]
    assert big[0].status == MemoryUnitStatus.SUPERSEDED
