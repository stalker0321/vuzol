"""The clock is the last thing the model reads, so everything before it can be cached."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest

from vuzol.assistant.mail import BRIEFING_PROMPT, MAIL_PROMPT, Briefing, MailOffers
from vuzol.assistant.research import Finding, Researcher
from vuzol.assistant.schemas import TURN_PROMPT, Turn
from vuzol.assistant.service import AssistantWorker
from vuzol.config.settings import AssistantSettings


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


class Model:
    model = "fake"

    def __init__(self, *answers: Any) -> None:
        self.answers = list(answers)
        self.systems: list[str] = []
        self.users: list[dict[str, Any]] = []

    async def ask(self, output: Any, *, system: str, user: str, images: Any = ()) -> Any:
        self.systems.append(system)
        self.users.append(json.loads(user))
        return self.answers.pop(0)


def worker(model: Model, **kwargs: Any) -> AssistantWorker:
    return AssistantWorker(
        AsyncMock(),
        AssistantSettings(search_rounds=1),
        model=model,  # type: ignore[arg-type]
        projects=lambda: [],
        submit=AsyncMock(),
        send=AsyncMock(),
        clear_buttons=AsyncMock(),
        **kwargs,
    )


def clocked(user: dict[str, Any]) -> bool:
    return list(user)[-1] == "now" and datetime.fromisoformat(user["now"]).tzinfo is not None


def test_no_prompt_has_a_place_for_the_clock() -> None:
    for prompt in (TURN_PROMPT, MAIL_PROMPT, BRIEFING_PROMPT):
        assert "{now}" not in prompt


@pytest.mark.anyio
async def test_a_turn_keeps_its_system_prompt_and_ends_with_the_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = Model(Turn(reply="Ищу", searches=["a"]), Turn(reply="Ок"))
    assistant = worker(model, search=AsyncMock())
    monkeypatch.setattr(
        assistant, "_look_up", AsyncMock(return_value={"searches": {"a": []}, "pages": []})
    )
    clock = iter(["2026-12-26T10:00+01:00", "2026-12-26T10:07+01:00"])
    monkeypatch.setattr(assistant, "_now", lambda: next(clock))
    await assistant._think({"owner_memory": [], "projects": [], "latest_owner_message": "?"})

    assert model.systems[0] == model.systems[1]
    assert "2026-12-26" not in model.systems[0]
    assert [user["now"][11:16] for user in model.users] == ["10:00", "10:07"]
    # What every round changes comes after what it only adds to.
    assert list(model.users[1]) == [
        "owner_memory",
        "projects",
        "latest_owner_message",
        "web",
        "searches_left",
        "now",
    ]


@pytest.mark.anyio
async def test_research_ends_with_the_clock() -> None:
    model = Model(Finding(answer="Да"))
    await Researcher(
        model,
        AsyncMock(),
        AsyncMock(),
        rounds=1,
        per_round=2,
        timezone="Europe/Amsterdam",
    ).run("?")
    assert clocked(model.users[0])
    assert model.users[0]["now"][:10] not in model.systems[0]


@pytest.mark.anyio
async def test_mail_and_briefing_end_with_the_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    google = AsyncMock()
    google.mail.return_value = [{"subject": "Билеты"}]
    google.events.return_value = []
    model = Model(
        MailOffers(enrich_urls=["https://example.com"]), MailOffers(), Briefing(text="Свободно")
    )
    assistant = worker(model, google=google, mail_model=model, read_link=AsyncMock())
    assistant._read_link.return_value = "страница"  # type: ignore[attr-defined]
    monkeypatch.setattr(assistant, "_projects_view", AsyncMock(return_value=[]))
    monkeypatch.setattr(assistant, "_pending_reminders", AsyncMock(return_value=[]))
    until = datetime.now(UTC)
    monkeypatch.setattr(assistant, "_factory", _session)
    await assistant._mail_offers(until - timedelta(hours=1), until)
    await assistant._briefing(until - timedelta(hours=1), until, [], [])

    assert len(model.users) == 3 and all(clocked(user) for user in model.users)
    assert "enrichment" in model.users[1]
    assert not any(model.users[0]["now"][:10] in system for system in model.systems)


class _session:
    async def __aenter__(self) -> AsyncMock:
        return AsyncMock()

    async def __aexit__(self, *_: object) -> None:
        return None
