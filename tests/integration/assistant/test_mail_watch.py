"""Owner 2026-11-25: new mail is read every hour and the assistant offers what to do with it."""

import json
import uuid
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest
from sqlalchemy import func, select, update

from tests.integration.assistant.test_assistant import (
    ASSISTANT,
    PROJECTS,
    THREAD,
    FakeModel,
    admit,
    drain,
    press,
    reminders,
    sessions,
    topic,
    worker_for,
)
from tests.integration.assistant.test_memory_review import remember
from tests.integration.leadership.test_managed_goal_flow import OWNER, _factory
from vuzol.assistant import service
from vuzol.assistant.google import GoogleError
from vuzol.assistant.mail import Briefing, MailOffers, Offer, quiet
from vuzol.assistant.schemas import NewEvent, Reminder, Turn
from vuzol.leadership.persistence import GoalDelegation, ManagedGoal
from vuzol.storage.models import (
    AssistantEntry,
    InboxItem,
    ProjectDiscussionSession,
    TransactionalOutbox,
)
from vuzol.storage.types import DeliveryStatus

pytestmark = [pytest.mark.postgresql, pytest.mark.anyio]
CONCERT = datetime(2027, 1, 12, 19, tzinfo=UTC)


@pytest.fixture
def anyio_backend():
    return "asyncio"


class Mailbox:
    def __init__(self, *, fail=False):
        self.queries = []
        self.added = []
        self.fail = fail

    async def mail(self, query, *, limit=6):
        if self.fail:
            raise GoogleError("gmail_503")
        self.queries.append((query, limit))
        return [{"id": "m1", "from": "Ticketmaster", "subject": "Билеты", "text": "12.01 20:00"}]

    async def events(self, start, end):
        return [{"title": "Стоматолог", "start": "2027-01-05T10:00:00+01:00", "end": None}]

    async def add_event(self, event_id, **event):
        self.added.append((event_id, event))
        return True


def offers(*items):
    return MailOffers(offers=list(items))


CONCERT_OFFER = Offer(
    kind="event",
    text="Билеты на концерт 12.01 в 20:00 — добавить в календарь?",
    label="Концерт 12.01",
    event=NewEvent(title="Концерт", start=CONCERT),
)
SPOTIFY_OFFER = Offer(
    kind="remind",
    text="Spotify списал 11 €, следующее списание 25.12 — напомнить за два дня?",
    label="Spotify",
    remind=Reminder(at=datetime.now(UTC) + timedelta(days=28), text="Spotify спишет 11 € 25.12"),
)
PROMO_OFFER = Offer(
    kind="notice", text="Промокод на 12 € в Thuisbezorgd, сгорает сегодня", label="Промокод"
)


def watcher(factory, model, mailbox, **settings):
    worker, telegram, _ = worker_for(factory, model)
    worker._google = mailbox
    worker._mail_model = model
    worker._settings = worker._settings.model_copy(update={"briefing": False, **settings})
    return worker, telegram


async def checks(factory):
    async with factory() as session:
        return list(
            await session.scalars(
                select(TransactionalOutbox)
                .where(TransactionalOutbox.idempotency_key.like("assistant:mailcheck:%"))
                .order_by(TransactionalOutbox.created_at)
            )
        )


async def run_check(worker):
    async with worker._factory.begin() as session:
        await session.execute(
            update(TransactionalOutbox)
            .where(
                TransactionalOutbox.idempotency_key.like("assistant:mailcheck:%"),
                TransactionalOutbox.status == DeliveryStatus.PENDING,
            )
            .values(
                available_at=datetime.now(UTC) - timedelta(seconds=1),
                # Keys hold the minute; checks of one test run within the same one.
                idempotency_key=func.concat(
                    TransactionalOutbox.idempotency_key, ":", func.gen_random_uuid()
                ),
            )
        )
    assert await worker.process_one()
    await drain(worker)


async def offered(factory):
    async with factory() as session:
        return await session.scalar(
            select(AssistantEntry).where(AssistantEntry.offers.is_not(None))
        )


def awake():
    """Quiet hours that never include the current hour."""
    hour = datetime.now(ZoneInfo(ASSISTANT.timezone)).hour
    return ((hour + 1) % 24, (hour + 2) % 24)


async def test_new_mail_becomes_offers_acted_on_with_buttons(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        mailbox = Mailbox()
        model = FakeModel(offers(CONCERT_OFFER, SPOTIFY_OFFER, PROMO_OFFER))
        worker, telegram = watcher(factory, model, mailbox, mail_quiet_hours=awake())
        await worker.start_mail_watch()
        await worker.start_mail_watch()
        (first,) = await checks(factory)
        started = datetime.fromisoformat(first.payload["since"])

        await run_check(worker)

        ((query, limit),) = mailbox.queries
        assert f"after:{int(started.timestamp())} before:" in query and "-in:spam" in query
        assert limit == 30
        assert model.calls[0]["mail"] == [
            {
                "from": "Ticketmaster",
                "subject": "Билеты",
                "date": None,
                "snippet": None,
                "text": "12.01 20:00",
            }
        ]
        assert model.calls[0]["calendar"][0]["title"] == "Стоматолог"
        (message,) = telegram.sent
        assert message["thread"] == THREAD
        assert "Промокод на 12 €" in message["html"] and "Spotify" in message["html"]
        entry = await offered(factory)
        assert [row[0][0] for row in message["buttons"]] == [
            "📅 Концерт 12.01",
            "⏰ Spotify",
            "🙅 Не надо",
        ]
        # The next check reads from where this one stopped, an hour later.
        _, following = await checks(factory)
        assert following.status == DeliveryStatus.PENDING
        assert datetime.fromisoformat(following.payload["since"]) > started
        assert following.available_at > datetime.now(UTC) + timedelta(minutes=55)

        await admit(factory, press(1, "m0", entry.id), press(2, "m0", entry.id))
        await drain(worker)
        ((event_id, event),) = mailbox.added
        assert event_id == f"{entry.id.hex}m0" and event["start"] == CONCERT
        assert "📅 Добавил в календарь" in telegram.sent[1]["html"]
        assert "Это уже сделано" in telegram.sent[2]["html"]
        assert telegram.cleared == []

        await admit(factory, press(3, "m1", entry.id))
        await drain(worker)
        (reminder,) = await reminders(factory)
        assert reminder.payload["text"] == "Spotify спишет 11 € 25.12"
        assert "⏰ Напомню" in telegram.sent[3]["html"]
        # Every offer with a button is done: the buttons go.
        assert telegram.cleared == [9001]
        entry = await offered(factory)
        assert [o["state"] for o in entry.offers] == ["done", "done", "open"]


async def test_dismissing_clears_the_buttons_and_nothing_is_done(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        mailbox = Mailbox()
        worker, telegram = watcher(
            factory, FakeModel(offers(CONCERT_OFFER)), mailbox, mail_quiet_hours=awake()
        )
        await worker.start_mail_watch()
        await run_check(worker)
        entry = await offered(factory)
        await admit(factory, press(1, "x", entry.id))
        await drain(worker)
        assert mailbox.added == [] and telegram.cleared == [9001]
        assert (await offered(factory)).offers[0]["state"] == "dismissed"


async def test_quiet_mail_sends_nothing(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        worker, telegram = watcher(
            factory, FakeModel(offers()), Mailbox(), mail_quiet_hours=awake()
        )
        await worker.start_mail_watch()
        await run_check(worker)
        assert telegram.sent == [] and await offered(factory) is None


@pytest.mark.parametrize("why", ["failure", "night"])
async def test_a_failed_or_night_check_leaves_its_mail_for_the_next(postgres_dsn, why):
    hour = datetime.now(ZoneInfo(ASSISTANT.timezone)).hour
    async with _factory(postgres_dsn) as factory:
        model = FakeModel()
        worker, telegram = watcher(
            factory,
            model,
            Mailbox(fail=why == "failure"),
            mail_quiet_hours=(hour, (hour + 1) % 24) if why == "night" else awake(),
        )
        await worker.start_mail_watch()
        await run_check(worker)
        first, following = await checks(factory)
        assert first.status == DeliveryStatus.DELIVERED
        assert following.payload["since"] == first.payload["since"]
        assert telegram.sent == [] and model.calls == []


def test_quiet_hours_may_wrap_midnight():
    assert [h for h in range(24) if quiet(h, (23, 8))] == [0, 1, 2, 3, 4, 5, 6, 7, 23]
    assert [h for h in range(24) if quiet(h, (1, 3))] == [1, 2]


async def live_goals(factory):
    """The briefing lists only projects with live, unpaused work; give each project some."""
    await sessions(factory)
    async with factory.begin() as session:
        discussion = {
            row.project_id: row.id
            for row in await session.scalars(select(ProjectDiscussionSession))
        }
        for ref in PROJECTS:
            delegation = GoalDelegation(
                project_id=ref.project_id,
                owner_user_id=OWNER,
                agent_principal_id=f"agent:lead-{ref.project_id}",
                policy_revision="p1",
                integration_branch="vuzol/goal",
            )
            session.add(delegation)
            await session.flush()
            session.add(
                ManagedGoal(
                    project_id=ref.project_id,
                    owner_user_id=OWNER,
                    discussion_session_id=discussion[ref.project_id],
                    delegation_id=delegation.id,
                    original_request="Работа",
                    scope_text="Работа",
                    integration_branch="vuzol/goal",
                    lifecycle="active",
                )
            )


async def test_the_first_check_of_the_morning_is_a_briefing_once_a_day(postgres_dsn, monkeypatch):
    monkeypatch.setattr(service, "_BRIEFING_LATEST_HOUR", 24)
    async with _factory(postgres_dsn) as factory:
        await live_goals(factory)
        mailbox = Mailbox()
        model = FakeModel(
            Briefing(text="**Сегодня**\n• Стоматолог в 10:00", offers=[CONCERT_OFFER]),
            offers(),
        )
        worker, telegram = watcher(factory, model, mailbox, mail_quiet_hours=awake(), briefing=True)
        await worker.start_mail_watch()
        await run_check(worker)

        seen = model.calls[0]
        assert {"today", "calendar", "reminders", "projects", "mail"} <= set(seen)
        assert [p["project_id"] for p in seen["projects"]] == ["diplom", "site"]
        assert seen["mail"][0]["subject"] == "Билеты"
        (message,) = telegram.sent
        assert message["html"].startswith("<b>☀️ Доброе утро</b>")
        assert "<b>Сегодня</b>" in message["html"] and "Стоматолог в 10:00" in message["html"]
        assert [row[0][0] for row in message["buttons"]] == ["📅 Концерт 12.01", "🙅 Не надо"]

        # Later checks the same day read mail as usual.
        await run_check(worker)
        assert len(model.calls) == 2 and "projects" not in model.calls[1]
        assert len(telegram.sent) == 1


async def test_the_briefing_lists_every_goal_that_waits_for_the_owner(postgres_dsn, monkeypatch):
    monkeypatch.setattr(service, "_BRIEFING_LATEST_HOUR", 24)
    async with _factory(postgres_dsn) as factory:
        await live_goals(factory)
        asked = datetime.now(UTC) - timedelta(days=5, hours=1)
        async with factory.begin() as session:
            goals = {goal.project_id: goal for goal in await session.scalars(select(ManagedGoal))}
            goal = goals["diplom"]
            goal.lifecycle, goal.waiting_reason = "waiting", "owner"
            goal.wakeup_condition = {
                "kind": "owner",
                "question": "Как быть с проверкой 480 авторов? Напиши подробно.",
                "asked_version": 7,
            }
            # The goal was touched just now, but the question is five days old.
            session.add(
                TransactionalOutbox(
                    destination="telegram",
                    operation_type="send_message",
                    linked_entity_type="chat_notice",
                    linked_entity_id=uuid.uuid4(),
                    idempotency_key=f"lead:question:{goal.id}:7",
                    payload={},
                    status=DeliveryStatus.DELIVERED,
                    created_at=asked,
                )
            )
            goals["site"].lifecycle, goals["site"].waiting_reason = "paused", "owner_pause"
        model = FakeModel(*[Briefing(text="День свободен. " * 200)] * 2)
        worker, telegram = watcher(
            factory, model, Mailbox(), mail_quiet_hours=awake(), briefing=True
        )
        await worker.start_mail_watch()
        await run_check(worker)
        line = "• Диплом: Как быть с проверкой 480 авторов? · 5 д"
        assert model.calls[0]["waiting_goals"] == [line]
        (message,) = telegram.sent
        assert message["html"].endswith(f"<b>Ждут тебя</b>\n{line}")
        assert "Сайт" not in message["html"]


@pytest.mark.parametrize(
    ("lifecycle", "reason", "closing", "shown"),
    [
        ("waiting", "goal_stalled", False, True),
        ("waiting", "wait_for", False, False),
        ("waiting", "planner_quota", False, False),
        ("waiting", "pending_close", True, False),
        ("active", None, False, False),
        ("paused", "lead_pause", False, False),
    ],
)
async def test_only_waits_on_the_owner_are_listed(postgres_dsn, lifecycle, reason, closing, shown):
    async with _factory(postgres_dsn) as factory:
        await live_goals(factory)
        now = datetime.now(UTC)
        async with factory.begin() as session:
            await session.execute(
                update(ManagedGoal)
                .where(ManagedGoal.project_id == "diplom")
                .values(
                    lifecycle=lifecycle,
                    waiting_reason=reason,
                    constraints={"pending_close": {"task_ids": []}} if closing else {},
                    updated_at=now - timedelta(days=30),
                )
            )
        worker, _ = watcher(factory, FakeModel(), Mailbox())
        async with factory() as session:
            lines = await worker._waiting_goals(session, {r.project_id: r for r in PROJECTS}, now)
        assert [line.endswith(" · 30 д") for line in lines] == ([True] if shown else [])


async def test_a_quiet_morning_still_gets_its_briefing(postgres_dsn, monkeypatch):
    monkeypatch.setattr(service, "_BRIEFING_LATEST_HOUR", 24)
    async with _factory(postgres_dsn) as factory:
        model = FakeModel(Briefing(text="День свободен."))
        worker, telegram = watcher(
            factory, model, Mailbox(), mail_quiet_hours=awake(), briefing=True
        )
        await worker.start_mail_watch()
        await run_check(worker)
        (message,) = telegram.sent
        assert "День свободен." in message["html"] and message["buttons"] == []


async def decided(factory, states):
    """A mail post per state, the oldest first, with one offer each."""
    async with factory.begin() as session:
        for index, state in enumerate(states):
            session.add(
                AssistantEntry(
                    chat_id=ASSISTANT.chat_id,
                    message_thread_id=THREAD,
                    role="assistant",
                    body=f"📬 Из почты:\n• {index}",
                    dispatches=[],
                    created_at=datetime.now(UTC) - timedelta(days=9) + timedelta(minutes=index),
                    offers=[
                        {
                            "kind": "event",
                            "text": f"Афиша {index}",
                            "label": "Афиша",
                            "state": state,
                        }
                    ],
                )
            )


async def test_the_mail_model_knows_past_decisions_and_the_owner(postgres_dsn):
    async with _factory(postgres_dsn) as factory:
        await decided(factory, ["done", "open", *["dismissed"] * 20])
        await remember(factory, "Живёт в Амстердаме")
        model = FakeModel(offers())
        worker, _ = watcher(factory, model, Mailbox(), mail_quiet_hours=awake())
        await worker.start_mail_watch()
        await run_check(worker)
        seen = model.calls[0]
        assert seen["owner_memory"] == ["Живёт в Амстердаме"]
        assert [o["text"] for o in seen["past_offers"]] == [f"Афиша {n}" for n in range(21, 1, -1)]
        assert seen["past_offers"][0] == {
            "kind": "event",
            "label": "Афиша",
            "text": "Афиша 21",
            "outcome": "dismissed",
        }


async def test_what_can_wait_waits_for_the_briefing(postgres_dsn, monkeypatch):
    urgent = PROMO_OFFER.model_copy(update={"expires_at": datetime.now(UTC) + timedelta(hours=5)})
    monkeypatch.setattr(service, "_BRIEFING_LATEST_HOUR", 0)
    async with _factory(postgres_dsn) as factory:
        async with factory.begin() as session:
            session.add(
                InboxItem(
                    owner_user_id=OWNER,
                    chat_id=OWNER,
                    kind="note",
                    title="Купить лампу",
                    todo_state="open",
                )
            )
        model = FakeModel(
            MailOffers(offers=[CONCERT_OFFER, urgent], promo_events=["Джаз в Paradiso 30.12"]),
            offers(SPOTIFY_OFFER),
            Briefing(text="День свободен.", promo="Джаз в Paradiso\n30.12", offers=[CONCERT_OFFER]),
            offers(),
        )
        worker, telegram = watcher(
            factory, model, Mailbox(), mail_quiet_hours=awake(), briefing=True
        )
        worker._owner_user_id = OWNER
        await worker.start_mail_watch()
        await run_check(worker)
        (message,) = telegram.sent
        assert "Промокод" in message["html"] and "Концерт" not in message["html"]
        await run_check(worker)
        assert len(telegram.sent) == 1

        monkeypatch.setattr(service, "_BRIEFING_LATEST_HOUR", 24)
        await run_check(worker)
        seen = model.calls[2]
        assert [t["title"] for t in seen["todos"]] == ["Купить лампу"]
        assert seen["waiting_offers"] == [CONCERT_OFFER.text, SPOTIFY_OFFER.text]
        assert seen["promo_events"] == ["Джаз в Paradiso 30.12"]
        briefing = telegram.sent[1]
        assert "🎟 Джаз в Paradiso 30.12" in briefing["html"]
        # The concert was found twice and is shown once.
        assert [row[0][0] for row in briefing["buttons"]] == [
            "📅 Концерт 12.01",
            "⏰ Spotify",
            "🙅 Не надо",
        ]
        await run_check(worker)
        following = (await checks(factory))[-1]
        assert following.payload["waiting"] == [] and following.payload["promos"] == []


async def test_a_one_time_code_reaches_neither_the_model_nor_the_topic(postgres_dsn):
    class Codes(Mailbox):
        async def mail(self, query, *, limit=6):
            return [{"from": "GitHub", "subject": "Your sign-in code", "text": "Code: 493817"}]

    leak = Offer(kind="notice", text="Код подтверждения GitHub: 493817", label="Код GitHub")
    async with _factory(postgres_dsn) as factory:
        model = FakeModel(
            offers(leak), Turn(reply="?", mail=["код"]), Turn(reply="Код входа 493817")
        )
        worker, telegram = watcher(factory, model, Codes(), mail_quiet_hours=awake())
        await worker.start_mail_watch()
        await run_check(worker)
        await admit(factory, topic(1, "какой код пришёл?"))
        await drain(worker)
        assert "493817" not in json.dumps(model.calls, ensure_ascii=False)
        assert len(telegram.sent) == 2
        assert not any("493817" in message["html"] for message in telegram.sent)
        async with factory() as session:
            entries = list(await session.scalars(select(AssistantEntry)))
            jobs = list(await session.scalars(select(TransactionalOutbox.payload)))
        stored = json.dumps([[e.body, e.offers] for e in entries] + jobs, ensure_ascii=False)
        assert "493817" not in stored and "Код подтверждения GitHub" in stored


async def test_a_long_briefing_is_cut_to_one_message(postgres_dsn, monkeypatch):
    monkeypatch.setattr(service, "_BRIEFING_LATEST_HOUR", 24)
    many = [Offer(kind="notice", text=f"{n} " + "я" * 880, label=str(n)) for n in range(6)]
    async with _factory(postgres_dsn) as factory:
        worker, telegram = watcher(
            factory,
            FakeModel(Briefing(text="Сводка", offers=many)),
            Mailbox(),
            mail_quiet_hours=awake(),
            briefing=True,
        )
        await worker.start_mail_watch()
        await run_check(worker)
        assert len(telegram.sent[0]["html"]) < 4096
