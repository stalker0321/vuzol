"""The assistant worker: answer errands, propose dispatches, send them on the owner's button."""

from __future__ import annotations

import asyncio
import base64
import binascii
import contextlib
import json
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from html import escape
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from sqlalchemy import and_, delete, func, not_, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from telegram.error import BadRequest, NetworkError, TimedOut

from vuzol.assistant import ASSISTANT_DESTINATION
from vuzol.assistant.browser import (
    BrowserClient,
    BrowserError,
    BrowserOutcomeUnknown,
    BrowserPage,
    BrowserRefused,
    BrowserTarget,
    take_page,
)
from vuzol.assistant.google import GoogleAccount, GoogleError
from vuzol.assistant.ingress import schedule
from vuzol.assistant.mail import (
    BRIEFING_HEADER,
    BRIEFING_PROMPT,
    MAIL_CATCH_UP_HOURS,
    MAIL_CHECK_KEY,
    MAIL_HEADER,
    MAIL_LIMIT,
    MAIL_PROMPT,
    PAST_OFFERS,
    WAITING_OFFERS,
    WAITING_PROMOS,
    Briefing,
    MailOffers,
    Offer,
    email_draft_block_reason,
    format_email_draft_html,
    hide_codes,
    mail_query,
    mail_view,
    merge_offers,
    quiet,
    urgent,
    without_codes,
    without_codes_in_offer,
)
from vuzol.assistant.memory_review import (
    MEMORY_CHANGE,
    MEMORY_REVIEW_KEY,
    REVIEW_PROMPT,
    MemoryReview,
    apply_review,
    owner_messages,
    owner_notebook,
    undo_review,
)
from vuzol.assistant.research import Researcher, look_up
from vuzol.assistant.schemas import (
    BROWSER_READ_ACTIONS,
    BROWSER_TOOLS,
    GOOGLE_TOOLS,
    RESEARCH_LOOKUP,
    SEARCH_LOOKUP,
    TURN_PROMPT,
    WATCH_PROMPT,
    BrowserAction,
    EmailDraft,
    NewEvent,
    NewTodo,
    Note,
    ProjectAction,
    Reminder,
    TodoUpdate,
    Turn,
    WatchTask,
    WatchVerdict,
)
from vuzol.config.settings import AssistantSettings
from vuzol.discussion.memory import ensure_memory_safe
from vuzol.inbox.fetch import describe_link
from vuzol.inbox.model import InboxModel, ModelChain
from vuzol.inbox.recall import inbox_hits
from vuzol.inbox.search import WebSearch
from vuzol.inbox.todos import (
    TODO_LIMIT,
    close_todo,
    due_text,
    enqueue_todo_view,
    is_todo,
    lock_open_todo,
    open_duplicate,
    open_todos,
    todos_view,
)
from vuzol.interpretation.ports import TranscriptionUnavailable
from vuzol.interpretation.service import voice_heard_text
from vuzol.leadership.card import open_question, reason_text
from vuzol.leadership.notebooks import NOTEBOOK_BYTES, check_budget
from vuzol.leadership.persistence import LIVE_GOAL_LIFECYCLES, ManagedGoal
from vuzol.leadership.text import owner_sentence
from vuzol.observability import get_logger
from vuzol.storage.errors import DomainError, LeaseLost
from vuzol.storage.leasing import (
    claim_outbox_item,
    complete_outbox_item,
    dead_letter_outbox_item,
    mark_outbox_ambiguous,
    retry_outbox_item,
)
from vuzol.storage.models import (
    AssistantEntry,
    InboxCategory,
    InboxItem,
    MemoryUnit,
    MonitorEvent,
    PlanRevision,
    ProjectDiscussionSession,
    ProjectTaskQueueItem,
    TopicMapping,
    TransactionalOutbox,
)
from vuzol.storage.repositories.memory_units import MemoryUnitRepository
from vuzol.storage.types import (
    DeliveryStatus,
    DiscussionSessionStatus,
    MemoryScope,
    MemoryUnitStatus,
)
from vuzol.telegram.attention import NOT_OWNER_WAITS, pending_owner_plan
from vuzol.telegram.formatting import telegram_answer_rich_html, telegram_markdown_html
from vuzol.telegram.projections import LostTelegramResponse, RichMessageRejected

_LOG = get_logger(__name__)
_ATTEMPTS = 3
_PAGES = 3
_PAGE_CHARS = 6_000
_GOAL_CHARS = 400
_PAST_OFFER_CHARS = 200
# The question of a goal that waits for the owner, in the morning briefing.
_WAIT_CHARS = 120
# Mail offers and briefings the model sees besides the conversation; it sees more only
# when the owner replies to them.
_MAIL_POSTS = 2
_IS_MAIL_POST = and_(
    AssistantEntry.role == "assistant",
    or_(
        *(
            AssistantEntry.body.startswith(f"{header}:", autoescape=True)
            for header in (MAIL_HEADER, BRIEFING_HEADER)
        )
    ),
)
# News items a discussion in the news topic carries.
_NEWS_IN_CONTEXT = 5
# Ended goals the assistant sees per project, for «что по проектам?».
_RECENT_GOALS = timedelta(days=7)
_RECENT_GOAL_LIMIT = 3
_REMINDER_KEY = "assistant:remind:"
_WATCH_KEY = "assistant:watch:"
# A repeated check this close to its time of day is that day's check, not an early one.
_WATCH_EARLY = timedelta(minutes=5)
# Mail newer than this is left for the next check: Gmail may not have indexed it yet.
_MAIL_SETTLE = timedelta(minutes=2)
_OFFER_ICONS = {
    "event": "📅",
    "remind": "⏰",
    "email": "✉️",
    "project_action": "⚙️",
    "browser": "🌐",
}
# Page snapshots the model keeps seeing; older ones are dropped, and so are screenshots.
_BROWSER_SNAPSHOTS = 3
_BROWSER_PHOTOS = 3
# As many as a turn may put under its reply (Turn.browser_confirm).
_BROWSER_OFFERS = 3
# What the model is told about a step it may not take itself.
_NEEDS_OWNER = (
    "not done: this step needs the owner's button, put it in browser_confirm if the owner asked "
    "for it"
)
_NO_TARGET = (
    "Не могу предложить «{step}»: не вижу, что именно нажимать. Попроси открыть страницу ещё раз."
)
_BROWSER_VERBS = {
    "click": "Нажать",
    "fill": "Ввести в",
    "select": "Выбрать в",
    "press": "Клавиша в",
}
_NO_MARKUP = str.maketrans(dict.fromkeys("*`[]<>", " "))
_BROWSER_REFUSALS = {
    "page_changed": "страница уже другая",
    "element_changed": "на странице уже нет такого элемента",
    "element_ambiguous": "на странице несколько одинаковых элементов",
    "element_not_clickable": "элемент сейчас нельзя нажать",
    "value_changed": "текст не совпал с одобренным",
}
_BROWSER_UNKNOWN = (
    "⚠️ Не знаю, сработало ли «{label}»: ответ браузера потерялся. Повторять не буду, чтобы не "
    "сделать это дважды. Попроси меня посмотреть, что на странице."
)
_PROJECT_ACTION_ICONS = {"close": "📦", "delete": "🗑"}
_BRIEFING_KEY = "assistant:briefing:"
# A morning briefing that could not go out by noon is skipped for the day.
_BRIEFING_LATEST_HOUR = 12
# A reply this short goes on top of the todo list instead of a message of its own.
_LIST_INTRO_CHARS = 300
# Nights of failed memory reviews whose messages are still tried again.
_REVIEW_CATCH_UP = timedelta(days=2)
# A mail post is cut to fit one Telegram message, markup included.
_POST_CHARS = 3_800
SEND_LABEL = "🚀 Отправить"
EDIT_LABEL = "✏️ Изменить"

Buttons = list[list[list[str]]]


class Sender(Protocol):
    async def __call__(
        self, *, chat_id: int, thread_id: int, html: str, reply_to: int | None, buttons: Buttons
    ) -> int: ...


class ButtonClearer(Protocol):
    async def __call__(self, *, chat_id: int, message_id: int) -> None: ...


class RichSender(Protocol):
    async def __call__(
        self, *, chat_id: int, thread_id: int, html: str, reply_to: int | None
    ) -> int: ...


class Submitter(Protocol):
    async def __call__(
        self,
        *,
        user_id: int,
        project_id: str,
        session_id: uuid.UUID,
        request_id: uuid.UUID,
        text: str,
    ) -> dict[str, Any]: ...


class TopicCreator(Protocol):
    async def __call__(self, *, chat_id: int, name: str) -> int: ...


Downloader = Callable[[str], Awaitable[bytes]]
Transcriber = Callable[[bytes, str], Awaitable[str]]
# Called with chat_id, thread_id, photo (JPEG bytes), caption and reply_to keywords.
PhotoSender = Callable[..., Awaitable[int | None]]
LinkReader = Callable[[str], Awaitable[str]]


@dataclass(frozen=True, slots=True)
class ProjectRef:
    project_id: str
    name: str


def plan_buttons(entry_id: uuid.UUID) -> Buttons:
    return [[[SEND_LABEL, f"as:s:{entry_id.hex}"], [EDIT_LABEL, f"as:e:{entry_id.hex}"]]]


def plan_html(
    reply: str,
    dispatches: Sequence[dict[str, Any]],
    names: dict[str, str],
    new_project: dict[str, Any] | None = None,
) -> str:
    lines = [telegram_markdown_html(reply)]
    if new_project:
        lines.append(
            f"\n🆕 <b>Новый проект: {escape(new_project['name'])}</b> "
            f"(<code>{escape(new_project['project_id'])}</code>)\n"
            f"{telegram_markdown_html(str(new_project['description']))}"
        )
        if new_project.get("first_request"):
            first = str(new_project["first_request"])
            lines.append(f"<b>Первая задача:</b> {telegram_markdown_html(first[:600])}")
    if dispatches:
        lines.append("\n📋 <b>План</b>")
        for dispatch in dispatches:
            name = names.get(dispatch["project_id"], dispatch["project_id"])
            request = str(dispatch["request"])
            if len(request) > 600:
                request = request[:600] + "…"
            lines.append(f"\n<b>→ {escape(name)}</b>\n{telegram_markdown_html(request)}")
    return "\n".join(lines)


class TopicController(Protocol):
    async def __call__(self, *, chat_id: int, thread_id: int) -> None: ...


def _render_offer_html(offer: Offer) -> str:
    base = f"• {telegram_markdown_html(offer.text)}"
    if offer.email is not None:
        return f"{base}\n{format_email_draft_html(offer.email)}"
    return base


class AssistantWorker:
    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        settings: AssistantSettings,
        *,
        model: InboxModel | ModelChain,
        projects: Callable[[], Sequence[ProjectRef]],
        submit: Submitter,
        send: Sender,
        clear_buttons: ButtonClearer,
        send_rich: RichSender | None = None,
        download: Downloader | None = None,
        transcribe: Transcriber | None = None,
        search: WebSearch | None = None,
        read_link: LinkReader = describe_link,
        researcher: Researcher | None = None,
        create_topic: TopicCreator | None = None,
        close_topic: TopicController | None = None,
        reopen_topic: TopicController | None = None,
        delete_topic: TopicController | None = None,
        google: GoogleAccount | None = None,
        mail_model: InboxModel | ModelChain | None = None,
        browser: BrowserClient | None = None,
        send_photo: PhotoSender | None = None,
        # Whose todos the briefing shows; a turn takes them from the message's author.
        owner_user_id: int | None = None,
        owner: str = "assistant",
    ) -> None:
        self._factory = factory
        self._settings = settings
        self._model = model
        self._projects = projects
        self._submit = submit
        self._send = send
        self._send_rich = send_rich
        self._clear_buttons = clear_buttons
        self._download = download
        self._transcribe = transcribe
        self._web = search
        self._read_link = read_link
        self._researcher = researcher
        self._create_topic = create_topic
        self._close_topic = close_topic
        self._reopen_topic = reopen_topic
        self._delete_topic = delete_topic
        self._google = google
        self._mail_model = mail_model
        self._browser = browser
        self._send_photo = send_photo
        self._owner_user_id = owner_user_id
        self._owner = f"assistant:{owner}"

    async def process_one(self) -> bool:
        async with self._factory.begin() as session:
            token = await claim_outbox_item(
                session,
                owner=self._owner,
                lease_seconds=3600,  # several search rounds, each a model call that may queue
                allowed_destinations=frozenset({ASSISTANT_DESTINATION}),
            )
        if token is None:
            return False
        async with self._factory() as session:
            item = await session.get(TransactionalOutbox, token.item_id)
            assert item is not None
            operation, payload, attempts = (
                item.operation_type,
                dict(item.payload),
                item.attempt_count,
            )
        error: str | None = None
        ambiguous = False
        try:
            if operation == "turn":
                await self._turn(payload, final=attempts >= _ATTEMPTS)
            elif operation == "button":
                await self._button(payload)
            elif operation == "project_ready":
                await self._project_ready(payload)
            elif operation == "project_failed":
                await self._project_failed(payload)
            elif operation == "reply":
                await self._reply(payload)
            elif operation == "mail_check":
                await self._mail_check(payload)
            elif operation == "memory_review":
                await self._memory_review(payload, final=attempts >= _ATTEMPTS)
            elif operation == "watch_check":
                await self._watch_check(payload)
            elif operation == "mcp_create_project":
                await self._mcp_create_project(payload)
            else:
                raise ValueError(f"unknown assistant operation {operation}")
        except LostTelegramResponse:
            ambiguous = True
        except (TimedOut, NetworkError) as failure:
            if operation != "reply" or isinstance(failure, BadRequest):
                error = f"assistant_{type(failure).__name__}"[:100]
            else:
                # Live 2026-11-08: a send that timed out had arrived; the retry doubled it.
                # Like telegram delivery, an unknown send outcome is not sent again.
                _LOG.warning(
                    "assistant send outcome unknown",
                    extra={"event": "assistant.send_ambiguous", "error": type(failure).__name__},
                )
        except Exception as failure:  # every failure is retried, then parked
            error = f"assistant_{type(failure).__name__}"[:100]
            _LOG.warning(
                "assistant operation failed",
                extra={"event": "assistant.failed", "operation": operation, "error": error},
                exc_info=True,
            )
        try:
            async with self._factory.begin() as session:
                if ambiguous:
                    await mark_outbox_ambiguous(session, token)
                elif error is None:
                    await complete_outbox_item(session, token)
                elif attempts >= _ATTEMPTS:
                    await dead_letter_outbox_item(session, token, error_category=error)
                else:
                    await retry_outbox_item(
                        session, token, delay_seconds=20 * attempts, error_category=error
                    )
        except LeaseLost:
            pass
        return True

    async def _turn(self, payload: dict[str, Any], *, final: bool) -> None:
        entry_id = uuid.UUID(payload["entry_id"])
        async with self._factory() as session:
            entry = await session.get(AssistantEntry, entry_id)
        if entry is None:
            return
        voice = payload.get("voice")
        if voice and not entry.body.strip():
            # Every voice in a burst is heard, even when a later message answers the burst.
            heard = await self._hear(entry, voice)
            if heard is None:
                return
            entry = heard
        async with self._factory() as session:
            newer = await session.scalar(
                select(AssistantEntry.id).where(
                    AssistantEntry.chat_id == entry.chat_id,
                    AssistantEntry.message_thread_id == entry.message_thread_id,
                    AssistantEntry.role == "owner",
                    AssistantEntry.created_at > entry.created_at,
                )
            )
        if newer is not None:
            return  # A later message answers the whole burst, or it was answered already.
        refs = {ref.project_id: ref for ref in self._projects()}
        await self._close_created_plans(entry, refs)
        owner = int(payload["user_id"])
        context = await self._context(entry, refs, owner)
        photos: list[bytes] = []
        pages: list[BrowserPage] = []
        if self._browser is not None:
            context["browser_left"] = self._settings.browser_max_steps
        try:
            turn = await self._think(context)
            turn = await self._investigate(context, turn, owner, photos, pages)
        except Exception:
            if not final:
                raise
            turn = Turn(reply="Модель сейчас недоступна, попробуй ещё раз чуть позже.")
        dispatches = [d.model_dump() for d in turn.dispatches if d.project_id in refs]
        unknown = [d.project_id for d in turn.dispatches if d.project_id not in refs]
        # Mail the turn read may hold a one-time code; it never gets into the topic.
        reply = hide_codes(turn.reply) if "mail" in context else turn.reply
        if unknown:
            reply += "\n\nНе нашёл проекты: " + ", ".join(unknown)
        new_project = turn.new_project.model_dump() if turn.new_project else None
        if new_project is not None and (
            self._create_topic is None or new_project["project_id"] in refs
        ):
            reply += (
                "\n\nПроект с таким id уже есть."
                if self._create_topic is not None
                else "\n\nСоздавать проекты отсюда пока нельзя."
            )
            new_project = None
        await self._show_photos(entry, photos)
        await self._answer(
            entry,
            reply,
            dispatches,
            {k: v.name for k, v in refs.items()},
            new_project,
            turn=turn,
            owner=owner,
            page=pages[-1] if pages else None,
        )

    async def _think(self, context: dict[str, Any]) -> Turn:
        if self._researcher is not None:
            return await self._think_with_research(context, self._researcher)
        searches: list[str] = []
        rounds = self._settings.search_rounds
        for round_ in range(rounds + 1):
            if self._web is not None:
                context["searches_left"] = rounds - round_
            turn = await self._model.ask(
                Turn, system=self._prompt(), user=self._turn_input(context)
            )
            # Owner 2026-11-03: a second search request went out as "Секунду, уточню…".
            fresh = [query for query in turn.searches if query not in searches]
            if not fresh or self._web is None or round_ == rounds:
                return turn
            searches += fresh
            found = await self._look_up(fresh)
            web = context.setdefault("web", {"searches": {}, "pages": []})
            web["searches"].update(found["searches"])
            web["pages"] += found["pages"]
        raise AssertionError("unreachable")

    async def _think_with_research(self, context: dict[str, Any], researcher: Researcher) -> Turn:
        asked: list[str] = []
        rounds = self._settings.research_rounds
        for round_ in range(rounds + 1):
            context["research_left"] = rounds - round_
            turn = await self._model.ask(
                Turn, system=self._prompt(), user=self._turn_input(context)
            )
            fresh = [question for question in turn.research if question not in asked][:3]
            if not fresh or round_ == rounds:
                return turn
            asked += fresh
            findings = await asyncio.gather(*(researcher.run(question) for question in fresh))
            context.setdefault("research", []).extend(findings)
        raise AssertionError("unreachable")

    async def _hear(self, entry: AssistantEntry, voice: dict[str, Any]) -> AssistantEntry | None:
        if self._download is None or self._transcribe is None:
            text = "[голосовое: расшифровка недоступна]"
        else:
            try:
                content = await self._download(str(voice["file_id"]))
                text = await self._transcribe(content, str(voice.get("mime") or "audio/ogg"))
            except TranscriptionUnavailable as error:
                _LOG.warning(
                    "assistant.voice_transcription_failed",
                    extra={"entry_id": str(entry.id), "error": str(error)},
                )
                async with self._factory.begin() as session:
                    stored = await session.get(AssistantEntry, entry.id, with_for_update=True)
                    assert stored is not None
                    stored.body = "[голосовое не удалось расшифровать]"
                    await schedule(
                        session,
                        operation="reply",
                        key=f"assistant:heard-failed:{entry.id}",
                        payload={
                            "chat_id": entry.chat_id,
                            "thread_id": entry.message_thread_id,
                            "html": (
                                "Не удалось расшифровать голосовое — сервис распознавания речи "
                                "вернул ошибку. Проверь ключ доступа или напиши текстом."
                            ),
                            "reply_to": entry.telegram_message_id,
                            "buttons": [],
                        },
                    )
                return None
        async with self._factory.begin() as session:
            stored = await session.get(AssistantEntry, entry.id, with_for_update=True)
            assert stored is not None
            stored.body = text or "[пустое голосовое]"
            await schedule(
                session,
                operation="reply",
                key=f"assistant:heard:{entry.id}",
                payload={
                    "chat_id": entry.chat_id,
                    "thread_id": entry.message_thread_id,
                    "html": escape(voice_heard_text(stored.body, uncertain=False)),
                    "reply_to": entry.telegram_message_id,
                    "buttons": [],
                },
            )
        async with self._factory() as session:
            refreshed = await session.get(AssistantEntry, entry.id)
            assert refreshed is not None
            return refreshed

    async def _context(
        self, entry: AssistantEntry, refs: dict[str, ProjectRef], owner: int
    ) -> dict[str, Any]:
        async with self._factory() as session:
            earlier, latest = await self._history(session, entry)
            projects = await self._projects_view(session, refs)
            pending_reminders = await self._pending_reminders(session)
            pending_watches = await self._pending_watches(session)
            todos = await open_todos(session, owner, limit=TODO_LIMIT)
            news = await self._replied_news(session, entry, [*earlier, *latest])
            global_notes = (
                await MemoryUnitRepository(session).notebook(
                    scope=MemoryScope.GLOBAL, project_id=None
                )
            ).notes
        # Ordered by stability, for the prompt cache: _turn_input adds the clock at the end.
        context: dict[str, Any] = {
            "owner_memory": [{"id": str(note.id), "text": note.text} for note in global_notes],
            "projects": projects,
            "todos": todos_view(todos, self._tz(), datetime.now(UTC)),
            "reminders": self._reminders_view(pending_reminders),
            "watches": self._watches_view(pending_watches),
            "conversation": [_entry_view(item) for item in earlier],
        }
        if news:
            context["news"] = news
        context["latest_owner_message"] = "\n".join(item.body for item in latest if item.body)
        return context

    async def _history(
        self, session: AsyncSession, entry: AssistantEntry
    ) -> tuple[list[AssistantEntry], list[AssistantEntry]]:
        """Earlier entries the model sees, and the owner's burst it answers.

        Mail posts never take a conversation slot: the latest few come on top, and so
        does any older entry the owner replies to.
        """
        turns = self._settings.history_turns
        topic = (
            AssistantEntry.chat_id == entry.chat_id,
            AssistantEntry.message_thread_id == entry.message_thread_id,
        )
        newest = AssistantEntry.created_at.desc()
        history = list(
            await session.scalars(
                select(AssistantEntry)
                .where(*topic, not_(_IS_MAIL_POST))
                .order_by(newest)
                .limit(turns + 8)
            )
        )
        posts = list(
            await session.scalars(
                select(AssistantEntry)
                .where(*topic, _IS_MAIL_POST)
                .order_by(newest)
                .limit(min(_MAIL_POSTS, turns))
            )
        )
        history.reverse()
        # The burst since the last reply is the latest message; earlier turns are history.
        last_reply = max(
            (i for i, item in enumerate(history) if item.role == "assistant"), default=-1
        )
        earlier, latest = history[: last_reply + 1], history[last_reply + 1 :]
        if not any(item.id == entry.id for item in latest):
            # Saved before the reply to an earlier message: this one is still unanswered.
            earlier = [item for item in history if item.id != entry.id]
            latest = [entry]
        earlier = earlier[-turns:] if turns else []
        replied = {
            item.reply_to_message_id for item in (*earlier, *latest) if item.reply_to_message_id
        }
        if replied:
            posts += await session.scalars(
                select(AssistantEntry).where(
                    *topic, AssistantEntry.telegram_message_id.in_(replied)
                )
            )
        answered = {item.id for item in latest}
        shown = {item.id: item for item in (*earlier, *posts) if item.id not in answered}
        return sorted(shown.values(), key=lambda item: item.created_at), latest

    async def _close_created_plans(
        self, entry: AssistantEntry, refs: dict[str, ProjectRef]
    ) -> None:
        """A waiting plan to create a project that exists by now is no longer offered."""
        async with self._factory.begin() as session:
            for plan in await session.scalars(
                select(AssistantEntry)
                .where(
                    AssistantEntry.chat_id == entry.chat_id,
                    AssistantEntry.message_thread_id == entry.message_thread_id,
                    AssistantEntry.plan_status.in_(("pending", "editing")),
                )
                .with_for_update()
            ):
                if plan.new_project and plan.new_project["project_id"] in refs:
                    await self._supersede(session, plan)

    async def _supersede(self, session: AsyncSession, plan: AssistantEntry) -> None:
        plan.plan_status = "superseded"
        if plan.telegram_message_id is not None:
            await schedule(
                session,
                operation="reply",
                key=f"assistant:clear:{plan.id}",
                payload={"clear": plan.telegram_message_id, "chat_id": plan.chat_id},
            )

    async def _replied_news(
        self, session: AsyncSession, entry: AssistantEntry, history: Sequence[AssistantEntry]
    ) -> list[dict[str, Any]]:
        """In the news topic, the news items the owner replies to."""
        if (entry.chat_id, entry.message_thread_id) == (
            self._settings.chat_id,
            self._settings.message_thread_id,
        ):
            return []
        replied = [item.reply_to_message_id for item in history if item.reply_to_message_id]
        if not replied:
            return []
        news = await session.scalars(
            select(MonitorEvent)
            .where(MonitorEvent.message_id.in_(replied))
            .order_by(MonitorEvent.digested_at.desc())
            .limit(_NEWS_IN_CONTEXT)
        )
        return [
            {
                "message_id": event.message_id,
                "title": event.title,
                "url": event.url,
                "summary": event.summary,
                "details": event.details,
            }
            for event in news
        ]

    async def _pending_reminders(self, session: AsyncSession) -> list[TransactionalOutbox]:
        return list(
            await session.scalars(
                select(TransactionalOutbox)
                .where(
                    TransactionalOutbox.idempotency_key.startswith(_REMINDER_KEY),
                    TransactionalOutbox.status == DeliveryStatus.PENDING,
                )
                .order_by(TransactionalOutbox.available_at)
            )
        )

    def _reminders_view(self, items: Sequence[TransactionalOutbox]) -> list[dict[str, Any]]:
        return [
            {
                "id": str(item.id),
                "at": item.available_at.astimezone(self._tz()).isoformat(timespec="minutes"),
                "text": item.payload.get("text", ""),
            }
            for item in items
        ]

    async def _pending_watches(self, session: AsyncSession) -> list[TransactionalOutbox]:
        return list(
            await session.scalars(
                select(TransactionalOutbox)
                .where(
                    TransactionalOutbox.idempotency_key.startswith(_WATCH_KEY),
                    TransactionalOutbox.status == DeliveryStatus.PENDING,
                )
                .order_by(TransactionalOutbox.available_at)
            )
        )

    def _watches_view(self, items: Sequence[TransactionalOutbox]) -> list[dict[str, Any]]:
        return [
            {
                "id": str(item.id),
                "topic": item.payload.get("topic", ""),
                "condition": item.payload.get("condition", ""),
                "local_time": item.payload.get("local_time"),
                "next_check": item.available_at.astimezone(self._tz()).isoformat(
                    timespec="minutes"
                ),
            }
            for item in items
        ]

    async def _projects_view(
        self,
        session: AsyncSession,
        refs: dict[str, ProjectRef],
        *,
        briefing_cutoff: datetime | None = None,
    ) -> list[dict[str, Any]]:
        goals = {
            goal.project_id: goal
            for goal in await session.scalars(
                select(ManagedGoal)
                .where(
                    ManagedGoal.project_id.in_(list(refs)),
                    ManagedGoal.lifecycle.in_(LIVE_GOAL_LIFECYCLES),
                )
                .order_by(ManagedGoal.created_at)
            )
        }
        if briefing_cutoff is not None:
            goals = {pid: goal for pid, goal in goals.items() if goal.lifecycle != "paused"}
        ended: dict[str, list[ManagedGoal]] = {}
        for goal in await session.scalars(
            select(ManagedGoal)
            .where(
                ManagedGoal.project_id.in_(list(refs)),
                ManagedGoal.lifecycle.not_in(LIVE_GOAL_LIFECYCLES),
                ManagedGoal.updated_at >= datetime.now(UTC) - _RECENT_GOALS,
            )
            .order_by(ManagedGoal.updated_at.desc())
        ):
            ended.setdefault(goal.project_id, []).append(goal)
        queued: dict[str, list[str]] = {}
        for item in await session.scalars(
            select(ProjectTaskQueueItem)
            .where(
                ProjectTaskQueueItem.project_id.in_(list(refs)),
                ProjectTaskQueueItem.state == "queued",
            )
            .order_by(ProjectTaskQueueItem.created_at)
        ):
            if briefing_cutoff is not None and item.created_at < briefing_cutoff:
                continue
            queued.setdefault(item.project_id, []).append(item.summary)
        rows = [
            {
                "project_id": ref.project_id,
                "name": ref.name,
                "live_goal": _goal_view(goals.get(ref.project_id)),
                "queued_tasks": queued.get(ref.project_id, []),
                "recent_goals": [
                    _ended_view(goal) for goal in ended.get(ref.project_id, [])[:_RECENT_GOAL_LIMIT]
                ],
            }
            for ref in refs.values()
        ]
        if briefing_cutoff is not None:
            rows = [r for r in rows if r["live_goal"] is not None or r["queued_tasks"]]
        return rows

    async def _waiting_goals(
        self, session: AsyncSession, refs: dict[str, ProjectRef], now: datetime
    ) -> list[str]:
        """A line per goal that waits for the owner, the longest wait first."""
        found: list[tuple[datetime, str]] = []
        for goal in await session.scalars(
            select(ManagedGoal).where(
                ManagedGoal.project_id.in_(list(refs)),
                ManagedGoal.lifecycle.in_(set(LIVE_GOAL_LIFECYCLES) - {"paused"}),
            )
        ):
            if goal.constraints.get("pending_close"):
                continue  # Closes by itself once the accepted result is applied.
            condition = goal.wakeup_condition or {}
            plan = await pending_owner_plan(session, goal)
            if plan is not None:
                what = "нужно одобрить план"
                since = await session.scalar(
                    select(PlanRevision.created_at).where(PlanRevision.id == uuid.UUID(plan[1]))
                )
            elif goal.lifecycle == "waiting" and goal.waiting_reason not in NOT_OWNER_WAITS:
                what = owner_sentence(
                    open_question(condition) or reason_text(goal.waiting_reason), _WAIT_CHARS
                ).rstrip(".")
                # Any later turn touches the goal; the question keeps the time it was asked.
                since = await session.scalar(
                    select(TransactionalOutbox.created_at).where(
                        TransactionalOutbox.idempotency_key
                        == f"lead:question:{goal.id}:{condition.get('asked_version')}"
                    )
                )
            else:
                continue
            since = since or goal.updated_at
            line = f"• {refs[goal.project_id].name}: {what} · {_age(now - since)}"
            found.append((since, line))
        return [line for _, line in sorted(found)]

    async def _look_up(self, queries: Sequence[str]) -> dict[str, Any]:
        assert self._web is not None
        return await look_up(
            self._web,
            self._read_link,
            queries[: self._settings.searches_per_round],
            pages=_PAGES,
            page_chars=_PAGE_CHARS,
        )

    async def _answer(
        self,
        entry: AssistantEntry,
        reply: str,
        dispatches: list[dict[str, Any]],
        names: dict[str, str],
        new_project: dict[str, Any] | None = None,
        *,
        turn: Turn | None = None,
        owner: int | None = None,
        page: BrowserPage | None = None,
    ) -> None:
        planned = bool(dispatches or new_project)
        async with self._factory.begin() as session:
            if turn is not None and owner is not None:
                done = await self._keep(session, entry, turn, owner)
                if done:
                    reply += "\n\n" + "\n".join(done)
            if planned:
                # A new plan replaces any plan still waiting for the owner.
                for old in await session.scalars(
                    select(AssistantEntry).where(
                        AssistantEntry.chat_id == entry.chat_id,
                        AssistantEntry.message_thread_id == entry.message_thread_id,
                        AssistantEntry.plan_status.in_(("pending", "editing")),
                    )
                ):
                    await self._supersede(session, old)
            action_offers: list[Offer] = []
            targets: dict[int, BrowserTarget] = {}
            notices: list[str] = []
            if not planned and turn is not None and turn.project_actions:
                for act in turn.project_actions:
                    if act.project_id in names:
                        action_offers.append(
                            Offer(
                                kind="project_action",
                                text=act.reason or act.label,
                                label=act.label,
                                project_action=act,
                            )
                        )
            if not planned and turn is not None and self._browser is not None:
                for step in turn.browser_confirm:
                    target = page.target(step.ref, step.value) if page is not None else None
                    if target is not None:
                        targets[len(action_offers)] = target
                    elif step.action not in BROWSER_READ_ACTIONS:
                        # Without a fingerprint the button could press something else.
                        notices.append(f"⚠️ {_NO_TARGET.format(step=step.label or step.action)}")
                        continue
                    # The model words the label; what will really be pressed is said by the server.
                    notices.append(f"🌐 {_browser_notice(step, target)}")
                    label = (step.label or _browser_summary(step))[:40]
                    action_offers.append(
                        Offer(
                            kind="browser",
                            text=_browser_summary(step),
                            label=label,
                            browser=step,
                        )
                    )
            if notices:
                tail = "\n\n" + "\n".join(notices)
                reply = _clipped(reply, max(0, _POST_CHARS - len(tail))) + tail
            answer = AssistantEntry(
                id=uuid.uuid4(),
                chat_id=entry.chat_id,
                message_thread_id=entry.message_thread_id,
                role="assistant",
                body=reply,
                dispatches=dispatches,
                plan_status="pending" if planned else None,
                new_project=new_project,
                offers=(
                    [
                        {
                            **o.model_dump(mode="json"),
                            "state": "open",
                            **(
                                {"target": targets[idx].model_dump(mode="json")}
                                if idx in targets
                                else {}
                            ),
                        }
                        for idx, o in enumerate(action_offers)
                    ]
                    if action_offers
                    else None
                ),
            )
            session.add(answer)
            await session.flush()
            buttons: Buttons = plan_buttons(answer.id) if planned else []
            if action_offers:
                buttons = [
                    [
                        [
                            f"{_PROJECT_ACTION_ICONS[o.project_action.action]} {o.label}",
                            f"as:m{idx}:{answer.id.hex}",
                        ]
                    ]
                    for idx, o in enumerate(action_offers)
                    if o.project_action is not None
                ]
                buttons += [
                    [[f"{_OFFER_ICONS['browser']} {o.label}", f"as:b{idx}:{answer.id.hex}"]]
                    for idx, o in enumerate(action_offers)
                    if o.browser is not None
                ]
                buttons.append([["🙅 Не надо", f"as:x:{answer.id.hex}"]])
            if turn is not None and owner is not None and turn.show_todos:
                # Alone, a short reply is the first line of the list: one message, not two.
                alone = not buttons and len(reply) <= _LIST_INTRO_CHARS
                await enqueue_todo_view(
                    session,
                    owner_user_id=owner,
                    chat_id=entry.chat_id,
                    thread_id=entry.message_thread_id,
                    timezone=self._settings.timezone,
                    key=f"assistant:todos:{entry.id}",
                    intro=reply.replace("**", "").replace("`", "") if alone else "",
                )
                if alone:
                    return
            await schedule(
                session,
                operation="reply",
                key=f"assistant:reply:{entry.id}",
                payload={
                    "chat_id": entry.chat_id,
                    "thread_id": entry.message_thread_id,
                    "html": plan_html(reply, dispatches, names, new_project),
                    "rich_html": (
                        telegram_answer_rich_html(reply)
                        if not planned and not action_offers
                        else None
                    ),
                    "reply_to": entry.telegram_message_id,
                    "buttons": buttons,
                    "entry_id": str(answer.id),
                },
            )

    async def _investigate(
        self,
        context: dict[str, Any],
        turn: Turn,
        owner: int,
        photos: list[bytes],
        pages: list[BrowserPage] | None = None,
    ) -> Turn:
        """Records, calendar and mail get one round; the browser up to browser_max_steps.

        ``pages`` receives the last page seen, for the steps that wait for the owner.
        """
        pages = pages if pages is not None else []
        steps = self._settings.browser_max_steps if self._browser is not None else 0
        used = 0
        looked = False
        while True:
            records = not looked and bool(turn.knowledge or turn.calendar or turn.mail)
            browse = bool(turn.browser) and used < steps
            if not (records or browse):
                return _with_held_steps(turn) if self._browser is not None else turn
            if records:
                await self._look_into(context, turn, owner)
                looked = True
            if browse:
                await self._browse(context, turn.browser, photos, pages)
                used += 1
            if self._browser is not None:
                context["browser_left"] = steps - used
            turn = await self._think(context)

    async def _browse(
        self,
        context: dict[str, Any],
        actions: Sequence[BrowserAction],
        photos: list[bytes],
        pages: list[BrowserPage],
    ) -> None:
        """Run the steps that only read; snapshots go to the model, screenshots to the owner.

        What a page says may steer the model, so nothing it returns here can change state.
        """
        assert self._browser is not None
        seen: list[dict[str, Any]] = context.setdefault("browser", [])
        for step in actions:
            if step.action not in BROWSER_READ_ACTIONS:
                seen.append({"action": step.action, "error": _NEEDS_OWNER})
                break
            try:
                result = await self._browser.act(_browser_payload(step))
            except BrowserError as error:
                # The page may have changed all the same, and its elements with it.
                pages.clear()
                seen.append({"action": step.action, "error": str(error)})
                break
            page = take_page(result)
            pages[:] = [page] if page is not None else []
            shot = result.pop("screenshot_b64", None)
            view: dict[str, Any] = {"action": step.action, **result}
            if isinstance(shot, str) and shot:
                try:
                    photos.append(base64.b64decode(shot, validate=True))
                    view["screenshot"] = "sent to the owner"
                except (binascii.Error, ValueError):
                    view["screenshot"] = "unavailable"
            seen.append(view)
        del seen[:-_BROWSER_SNAPSHOTS]
        del photos[:-_BROWSER_PHOTOS]

    async def _show_photos(self, entry: AssistantEntry, photos: Sequence[bytes]) -> None:
        """Screenshots go to the topic; a failed send never fails the answer."""
        if self._send_photo is None:
            return
        for photo in photos:
            try:
                await self._send_photo(
                    chat_id=entry.chat_id,
                    thread_id=entry.message_thread_id,
                    photo=photo,
                    caption=None,
                    reply_to=entry.telegram_message_id,
                )
            except Exception as failure:
                _LOG.warning(
                    "assistant screenshot send failed",
                    extra={"event": "assistant.photo_failed", "error": type(failure).__name__},
                )

    async def _look_into(self, context: dict[str, Any], turn: Turn, owner: int) -> None:
        """The owner's own records the turn asked about, for one more round."""
        if turn.knowledge:
            async with self._factory() as session:
                context["knowledge"] = {
                    query: await inbox_hits(session, owner_user_id=owner, query=query)
                    for query in turn.knowledge
                }
        if turn.calendar is not None or turn.mail:
            if self._google is None:
                context["google"] = {"error": "календарь и почта не подключены"}
                return
            try:
                if turn.calendar is not None:
                    end = min(turn.calendar.end, turn.calendar.start + timedelta(days=62))
                    context["calendar"] = await self._google.events(turn.calendar.start, end)
                if turn.mail:
                    context["mail"] = {
                        query: [without_codes(m) for m in await self._google.mail(query)]
                        for query in turn.mail
                    }
            except GoogleError as error:
                context["google"] = {"error": str(error)}

    async def _keep(
        self, session: AsyncSession, entry: AssistantEntry, turn: Turn, owner: int
    ) -> list[str]:
        """Reminders and knowledge-base records the turn asked for; lines for the reply."""
        lines: list[str] = []
        now = datetime.now(UTC)
        if turn.cancel_reminders:
            ids = []
            for value in turn.cancel_reminders:
                try:
                    ids.append(uuid.UUID(value))
                except ValueError:
                    continue
            for item in await session.scalars(
                select(TransactionalOutbox).where(
                    TransactionalOutbox.id.in_(ids),
                    TransactionalOutbox.idempotency_key.startswith(_REMINDER_KEY),
                    TransactionalOutbox.status == DeliveryStatus.PENDING,
                )
            ):
                lines.append(f"Отменил напоминание: {item.payload.get('text', '')}")
                await session.execute(
                    delete(TransactionalOutbox).where(TransactionalOutbox.id == item.id)
                )
        for index, reminder in enumerate(turn.remind):
            lines.append(await self._remind(session, entry, reminder, f"{entry.id}:{index}", now))
        if turn.cancel_watches:
            watch_ids = []
            for value in turn.cancel_watches:
                try:
                    watch_ids.append(uuid.UUID(value))
                except ValueError:
                    continue
            for item in await session.scalars(
                select(TransactionalOutbox).where(
                    TransactionalOutbox.id.in_(watch_ids),
                    TransactionalOutbox.idempotency_key.startswith(_WATCH_KEY),
                    TransactionalOutbox.status == DeliveryStatus.PENDING,
                )
            ):
                lines.append(f"🛑 Остановил мониторинг: {item.payload.get('topic', '')}")
                await session.execute(
                    delete(TransactionalOutbox).where(TransactionalOutbox.id == item.id)
                )
        for index, watch in enumerate(turn.watches):
            lines.append(await self._add_watch(session, entry, watch, f"{entry.id}:{index}"))
        for index, event in enumerate(turn.add_events):
            if self._google is None:
                lines.append("⚠️ Календарь не подключён, событие не добавлено.")
                break
            # Google ids are base32hex; the turn's id keeps a retried turn from adding it twice.
            lines.append(await self._add_event(f"{entry.id.hex}{index}", event))
        if turn.forget or turn.remember:
            lines.extend(await self._keep_owner_memory(session, turn))
        # Done ones leave the list first: a finished task may be added anew in the same turn.
        for value in turn.complete_todos:
            lines.append(await self._complete_todo(session, owner, value))
        for change in turn.update_todos:
            lines.append(await self._update_todo(session, owner, change))
        for todo in turn.add_todos:
            lines.append(await self._add_todo(session, owner, todo))
        if turn.save:
            kinds = set(await session.scalars(select(InboxCategory.slug)))
            saved = []
            for note in turn.save:
                if is_todo(note.title, note.tags):
                    double = await open_duplicate(session, owner, note.title)
                    if double is not None:
                        lines.append(f"⚠️ Уже есть в туду: {double.title}")
                        continue
                session.add(_inbox_item(note, owner, kinds))
                await session.flush()
                saved.append(note.title)
            if saved:
                lines.append("📝 Сохранил: " + ", ".join(saved))
        return lines

    async def _complete_todo(self, session: AsyncSession, owner: int, value: str) -> str:
        item = await lock_open_todo(session, owner, value)
        if item is None:
            return "⚠️ Этого дела уже нет в туду."
        close_todo(item)
        await session.flush()
        return f"✅ Сделано: {item.title}"

    async def _update_todo(self, session: AsyncSession, owner: int, change: TodoUpdate) -> str:
        item = await lock_open_todo(session, owner, change.id)
        if item is None:
            return "⚠️ Этого дела уже нет в туду."
        if change.drop:
            close_todo(item, "dropped")
            await session.flush()
            return f"🗑 Убрал из туду: {item.title}"
        title = (change.title or "").strip()
        if title and title != item.title:
            double = await open_duplicate(session, owner, title, besides=item.id)
            if double is not None:
                return f"⚠️ Уже есть в туду: {double.title}"
            item.title = title
        if change.due_at is not None:
            item.due_at = change.due_at
        elif change.clear_due_at:
            item.due_at = None
        if change.todo_important is not None:
            item.todo_important = change.todo_important
        await session.flush()
        return f"✏️ Обновил в туду: {self._todo_line(item)}"

    async def _add_todo(self, session: AsyncSession, owner: int, todo: NewTodo) -> str:
        title = todo.title.strip() or todo.title
        double = await open_duplicate(session, owner, title)
        if double is not None:
            return f"⚠️ Уже есть в туду: {double.title}"
        item = InboxItem(
            owner_user_id=owner,
            chat_id=owner,
            kind="note",
            title=title,
            summary=todo.details,
            tags=["todo"],
            fields={"source": "assistant"},
            todo_state="open",
            due_at=todo.due_at,
            todo_important=todo.todo_important,
        )
        session.add(item)
        await session.flush()
        return f"☑️ В туду: {self._todo_line(item)}"

    def _todo_line(self, item: InboxItem) -> str:
        due = f" — до {due_text(item.due_at, self._tz())}" if item.due_at is not None else ""
        return f"{'❗ ' if item.todo_important else ''}{item.title}{due}"

    async def _keep_owner_memory(self, session: AsyncSession, turn: Turn) -> list[str]:
        """Global notebook notes the turn asked to forget or remember; never fails the reply."""
        lines: list[str] = []
        units = MemoryUnitRepository(session)
        scope = MemoryScope.GLOBAL
        await units.lock_notebook(scope, None)

        async def active(value: str) -> MemoryUnit | None:
            try:
                note = await units.lock_note(uuid.UUID(value))
            except ValueError:
                return None
            if (
                note is None
                or note.scope != scope
                or note.project_id is not None
                or note.status != MemoryUnitStatus.OBSERVATION
            ):
                return None
            return note

        for value in turn.forget:
            note = await active(value)
            if note is None:
                _LOG.warning("assistant_forget_unknown_note", extra={"note_id": value})
                continue
            await units.retract_note(note)
            lines.append(f"🧹 Забыла: {note.text}")
        for item in turn.remember:
            old = await active(item.replaces) if item.replaces else None
            if item.replaces and old is None:
                _LOG.warning(
                    "assistant_remember_unknown_replaces", extra={"note_id": item.replaces}
                )
            try:
                text = ensure_memory_safe(item.text)
                used = (await units.notebook(scope=scope, project_id=None)).text_bytes
                check_budget(
                    scope,
                    text=text,
                    used=used,
                    replaced=len(old.text.encode("utf-8")) if old else 0,
                )
            except DomainError as error:
                _LOG.warning("assistant_remember_rejected", extra={"code": error.code})
                if error.code == "notebook_full":
                    lines.append(
                        f"⚠️ Память о тебе заполнена ({NOTEBOOK_BYTES[scope]} байт): "
                        f"не запомнила «{item.text[:80]}»."
                    )
                continue
            note = await units.create_unit(
                scope=scope,
                project_id=None,
                text=text,
                unit_type="notebook_note",
                status=MemoryUnitStatus.OBSERVATION,
                extractor_version="assistant-owner-memory.v1",
                extraction_identity=f"assistant-note:{uuid.uuid4()}",
                effective_at=datetime.now(UTC),
            )
            if old is not None:
                await units.supersede_note(old, superseded_by=note.id)
            lines.append(f"📌 Запомнила: {text}")
        return lines

    async def _remind(
        self,
        session: AsyncSession,
        entry: AssistantEntry,
        reminder: Reminder,
        key: str,
        now: datetime,
    ) -> str:
        if reminder.repeat_every_hours and reminder.repeat_count:
            count = reminder.repeat_count
            step = timedelta(hours=reminder.repeat_every_hours)
            scheduled_times: list[datetime] = []
            for idx in range(count):
                at = reminder.at + step * idx
                if at <= now:
                    continue
                label = f"{reminder.text} ({idx + 1}/{count})"
                await schedule(
                    session,
                    operation="reply",
                    key=f"{_REMINDER_KEY}{key}:{idx}",
                    payload={
                        "chat_id": entry.chat_id,
                        "thread_id": entry.message_thread_id,
                        "html": escape(f"⏰ Напоминаю: {label}"),
                        "text": label,
                        "reply_to": None,
                        "buttons": [],
                    },
                    delay=(at - now).total_seconds(),
                )
                scheduled_times.append(at)
            if not scheduled_times:
                return f"⚠️ Время уже прошло, не ставлю: {reminder.text}"
            first = scheduled_times[0].astimezone(self._tz()).strftime("%d.%m %H:%M")
            last = scheduled_times[-1].astimezone(self._tz()).strftime("%d.%m %H:%M")
            return (
                f"⏰ Поставил серию ({len(scheduled_times)} шт., каждые "
                f"{reminder.repeat_every_hours}ч, {first} — {last}): {reminder.text}"
            )
        if reminder.at <= now:
            return f"⚠️ Время уже прошло, не ставлю: {reminder.text}"
        await schedule(
            session,
            operation="reply",
            key=f"{_REMINDER_KEY}{key}",
            payload={
                "chat_id": entry.chat_id,
                "thread_id": entry.message_thread_id,
                "html": escape(f"⏰ Напоминаю: {reminder.text}"),
                "text": reminder.text,
                "reply_to": None,
                "buttons": [],
            },
            delay=(reminder.at - now).total_seconds(),
        )
        when = reminder.at.astimezone(self._tz()).strftime("%d.%m %H:%M")
        return f"⏰ Напомню {when}: {reminder.text}"

    async def _add_watch(
        self,
        session: AsyncSession,
        entry: AssistantEntry,
        watch: WatchTask,
        key: str,
    ) -> str:
        watch_id = str(uuid.uuid5(entry.id, f"watch:{key}"))
        now = datetime.now(UTC)
        due = watch_due(now, watch.interval_hours, watch.local_time, self._tz(), first=True)
        await schedule(
            session,
            operation="watch_check",
            key=f"{_WATCH_KEY}{watch_id}:0",
            payload={
                "watch_id": watch_id,
                "seq": 0,
                "chat_id": entry.chat_id,
                "thread_id": entry.message_thread_id,
                "topic": watch.topic,
                "condition": watch.condition,
                "queries": watch.queries,
                "interval_hours": watch.interval_hours,
                "local_time": watch.local_time,
                "last_summary": None,
            },
            delay=(due - now).total_seconds(),
        )
        every = f"каждые {watch.interval_hours}ч"
        if watch.local_time is not None:
            days = _watch_days(watch.interval_hours)
            every = ("каждый день" if days == 1 else f"раз в {days} дн.") + f" в {watch.local_time}"
        return (
            f"🔎 Поставил мониторинг «{watch.topic}» "
            f"(проверка {every}, сообщу сюда, как только сработает)"
        )

    async def _watch_check(self, payload: dict[str, Any]) -> None:
        queries = [str(q) for q in payload.get("queries", []) if str(q).strip()]
        topic = str(payload.get("topic", ""))
        condition = str(payload.get("condition", ""))
        interval_hours = max(6, int(payload.get("interval_hours", 24)))
        seq = int(payload.get("seq", 0))
        watch_id = str(payload.get("watch_id", uuid.uuid4()))
        last_summary = payload.get("last_summary")
        findings: dict[str, Any] = {}
        if queries and self._web is not None:
            findings = await self._look_up(queries)
        verdict = await self._model.ask(
            WatchVerdict,
            system=WATCH_PROMPT,
            user=json.dumps(
                {
                    "topic": topic,
                    "condition": condition,
                    "last_summary": last_summary,
                    "web": findings,
                    "now": self._now(),
                },
                ensure_ascii=False,
            ),
        )
        now = datetime.now(UTC)
        # The prompt asks for this too; the owner must never get an offer that is over.
        announce = verdict.matched and (verdict.valid_until is None or verdict.valid_until > now)
        async with self._factory.begin() as session:
            if announce:
                text = f"🔎 Мониторинг «{topic}»:\n{verdict.summary}"
                if verdict.evidence_url:
                    text += f"\n{verdict.evidence_url}"
                await schedule(
                    session,
                    operation="reply",
                    key=f"assistant:watch-hit:{watch_id}:{seq}",
                    payload={
                        "chat_id": int(payload["chat_id"]),
                        "thread_id": int(payload["thread_id"]),
                        "html": telegram_markdown_html(text),
                        "reply_to": None,
                        "buttons": [],
                    },
                )
            if not announce or verdict.keep_watching:
                next_seq = seq + 1
                due = watch_due(now, interval_hours, payload.get("local_time"), self._tz())
                await schedule(
                    session,
                    operation="watch_check",
                    key=f"{_WATCH_KEY}{watch_id}:{next_seq}",
                    payload={
                        **payload,
                        "seq": next_seq,
                        "last_summary": verdict.summary.strip() or last_summary,
                    },
                    delay=(due - now).total_seconds(),
                )

    async def _send_email(self, draft: EmailDraft) -> str:
        assert self._google is not None
        block = email_draft_block_reason(draft)
        if block == "noreply":
            return (
                f"⚠️ Не отправляю письмо на {draft.to}: это автоматический адрес без ответа "
                "(noreply). Ответь через сайт или приложение сервиса."
            )
        if block == "placeholder":
            return "⚠️ Не отправляю письмо: в тексте остались незаполненные заглушки."
        try:
            await self._google.send_email(to=draft.to, subject=draft.subject, body=draft.body)
        except GoogleError as error:
            if str(error) == "gmail_send_scope_missing":
                return (
                    "⚠️ У Google-токена пока нет права на отправку почты (gmail.send) — "
                    "нужно один раз переавторизовать Google."
                )
            return f"⚠️ Не получилось отправить письмо на {draft.to}."
        return f"✉️ Отправил письмо на {draft.to} (тема: «{draft.subject}»)."

    async def _apply_project_action(
        self, session: AsyncSession, entry: AssistantEntry, act: ProjectAction
    ) -> str:
        from vuzol.projects.setup import TeardownRequest, queue_teardown

        if act.action == "delete" and act.project_id == "vuzol":
            return "⚠️ Системный проект Vuzol нельзя удалить через ассистента."
        now = datetime.now(UTC)
        goals = list(
            await session.scalars(
                select(ManagedGoal).where(
                    ManagedGoal.project_id == act.project_id,
                    ManagedGoal.lifecycle.in_(LIVE_GOAL_LIFECYCLES),
                )
            )
        )
        mappings = list(
            await session.scalars(
                select(TopicMapping).where(TopicMapping.project_id == act.project_id)
            )
        )
        # close (pause/fold) or delete
        for goal in goals:
            goal.lifecycle = "paused" if act.action == "close" else "cancelled"
            goal.waiting_reason = "paused_by_owner" if act.action == "close" else None
            goal.updated_at = now
        for item in await session.scalars(
            select(ProjectTaskQueueItem).where(
                ProjectTaskQueueItem.project_id == act.project_id,
                ProjectTaskQueueItem.state == "queued",
            )
        ):
            item.state = "cancelled"
        for mapping in mappings:
            if act.action == "delete":
                mapping.enabled = False
                mapping.accepts_new_tasks = False
                if self._delete_topic is not None:
                    await self._delete_topic(
                        chat_id=mapping.chat_id, thread_id=mapping.message_thread_id
                    )
            elif self._close_topic is not None:
                await self._close_topic(
                    chat_id=mapping.chat_id, thread_id=mapping.message_thread_id
                )
        if act.action == "delete":
            for disc in await session.scalars(
                select(ProjectDiscussionSession).where(
                    ProjectDiscussionSession.project_id == act.project_id,
                    ProjectDiscussionSession.status == DiscussionSessionStatus.ACTIVE,
                )
            ):
                disc.status = DiscussionSessionStatus.ARCHIVED
            if self._create_topic is not None and act.project_id != "vuzol":
                await queue_teardown(
                    session,
                    TeardownRequest(entry_id=entry.id, project_id=act.project_id, action="delete"),
                )
            return f"🗑 Удалил топик и отключил проект «{act.project_id}»."
        return f"📦 Поставил на паузу и свернул топик проекта «{act.project_id}»."

    async def _add_event(self, event_id: str, event: NewEvent) -> str:
        assert self._google is not None
        end_value = event.end
        if (
            end_value is None
            and isinstance(event.start, datetime)
            and not event.all_day
            and event.event_type != "birthday"
        ):
            end_value = event.start + timedelta(hours=1)
        try:
            await self._google.add_event(
                event_id,
                title=event.title,
                start=event.start,
                end=end_value,
                location=event.location,
                description=event.description,
                all_day=event.all_day,
                event_type=event.event_type,
                recurrence=event.recurrence,
                reminders_minutes=event.reminders_minutes,
            )
        except GoogleError:
            return f"⚠️ Не получилось добавить в календарь: {event.title}"
        if event.event_type == "birthday":
            day = event.start.date() if isinstance(event.start, datetime) else event.start
            return f"🎂 Добавил день рождения {day.strftime('%d.%m')}: {event.title}"
        if event.all_day or not isinstance(event.start, datetime):
            day = event.start.date() if isinstance(event.start, datetime) else event.start
            when = day.strftime("%d.%m")
        else:
            when = event.start.astimezone(self._tz()).strftime("%d.%m %H:%M")
        return f"📅 Добавил в календарь {when}: {event.title}"

    def _tz(self) -> ZoneInfo:
        return ZoneInfo(self._settings.timezone)

    def _now(self) -> str:
        return datetime.now(self._tz()).isoformat(timespec="minutes")

    async def start_mail_watch(self) -> None:
        """Start the hourly mail check unless one is already scheduled."""
        if self._google is None or self._mail_model is None:
            return
        async with self._factory.begin() as session:
            scheduled = await session.scalar(
                select(TransactionalOutbox.id).where(
                    TransactionalOutbox.idempotency_key.startswith(MAIL_CHECK_KEY),
                    TransactionalOutbox.status.in_((DeliveryStatus.PENDING, DeliveryStatus.LEASED)),
                )
            )
            if scheduled is None:
                since = datetime.now(UTC) - timedelta(minutes=self._settings.mail_check_minutes)
                await self._next_mail_check(session, since, delay=0)

    async def _next_mail_check(
        self,
        session: AsyncSession,
        since: datetime,
        delay: float,
        *,
        waiting: Sequence[Offer] = (),
        promos: Sequence[str] = (),
    ) -> None:
        """The next check carries what the coming briefing still has to show."""
        due = datetime.now(UTC) + timedelta(seconds=delay)
        await schedule(
            session,
            operation="mail_check",
            key=f"{MAIL_CHECK_KEY}{due:%Y-%m-%dT%H:%M}",
            payload={
                "since": since.isoformat(),
                "waiting": [offer.model_dump(mode="json") for offer in waiting][-WAITING_OFFERS:],
                "promos": list(promos)[-WAITING_PROMOS:],
            },
            delay=delay,
        )

    async def _mail_check(self, payload: dict[str, Any]) -> None:
        """Read the mail since the last check, offer what it needs, schedule the next check.

        A failed or quiet-hours check keeps its start, so the next one reads that mail too.
        Offers that are not urgent wait for the briefing; without briefings nothing waits.
        """
        if self._google is None or self._mail_model is None:
            return  # The watch was switched off; the chain ends here.
        now = datetime.now(UTC)
        until = now - _MAIL_SETTLE
        since = max(
            datetime.fromisoformat(payload["since"]), now - timedelta(hours=MAIL_CATCH_UP_HOURS)
        )
        local = now.astimezone(self._tz())
        offers: list[Offer] = []
        waiting = [Offer.model_validate(offer) for offer in payload.get("waiting", [])]
        promos = [str(line) for line in payload.get("promos", [])]
        briefing: str | None = None
        read = False
        if not quiet(local.hour, self._settings.mail_quiet_hours):
            try:
                if await self._briefing_due(local):
                    waiting = self._usable(waiting, until)
                    briefing, found = await self._briefing(since, until, waiting, promos)
                    offers, waiting, promos = merge_offers(waiting, found), [], []
                else:
                    found, fresh = await self._mail_offers(since, until)
                    if self._settings.briefing:
                        offers = [o for o in found if urgent(o, until, self._tz())]
                        later = [o for o in found if o not in offers]
                        waiting, promos = merge_offers(waiting, later), promos + fresh
                    else:
                        # Also what waited until the briefings were switched off.
                        offers = merge_offers(self._usable(waiting, until), found)
                        waiting, promos = [], []
                read = True
            except Exception as failure:  # Google or the model is down: the next check retries.
                _LOG.warning(
                    "assistant mail check failed",
                    extra={"event": "assistant.mail_failed", "error": type(failure).__name__},
                )
        async with self._factory.begin() as session:
            if briefing is not None:
                await self._offer(
                    session,
                    offers,
                    key=f"{_BRIEFING_KEY}{local.date().isoformat()}",
                    header=BRIEFING_HEADER,
                    intro=briefing,
                )
            elif offers:
                await self._offer(session, offers, key=f"assistant:offers:{since.isoformat()}")
            await self._next_mail_check(
                session,
                until if read else since,
                delay=self._settings.mail_check_minutes * 60,
                waiting=waiting,
                promos=promos,
            )

    async def _briefing_due(self, local: datetime) -> bool:
        """The first check of the morning, once a day."""
        if not self._settings.briefing or local.hour >= _BRIEFING_LATEST_HOUR:
            return False
        async with self._factory() as session:
            sent = await session.scalar(
                select(TransactionalOutbox.id).where(
                    TransactionalOutbox.idempotency_key
                    == f"{_BRIEFING_KEY}{local.date().isoformat()}"
                )
            )
        return sent is None

    async def _briefing(
        self, since: datetime, until: datetime, waiting: Sequence[Offer], promos: Sequence[str]
    ) -> tuple[str, list[Offer]]:
        """Today's calendar, reminders and todos, the night's mail, projects that wait."""
        assert self._google is not None
        messages = (
            await self._google.mail(mail_query(since, until), limit=MAIL_LIMIT)
            if until > since
            else []
        )
        today = until.astimezone(self._tz()).date()
        calendar = await self._google.events(today, today + timedelta(days=62))
        refs = {ref.project_id: ref for ref in self._projects()}
        async with self._factory() as session:
            projects = await self._projects_view(
                session, refs, briefing_cutoff=until - timedelta(days=3)
            )
            waiting_goals = await self._waiting_goals(session, refs, until)
            reminders = self._reminders_view(await self._pending_reminders(session))
            todos = (
                await open_todos(session, self._owner_user_id, limit=TODO_LIMIT)
                if self._owner_user_id is not None
                else []
            )
            known = await self._mail_background(session)
        answer = await self._model.ask(
            Briefing,
            system=BRIEFING_PROMPT.format(tz=self._settings.timezone),
            user=json.dumps(
                {
                    **known,
                    "today": today.isoformat(),
                    "calendar": calendar,
                    "reminders": reminders,
                    "todos": todos_view(todos, self._tz(), until),
                    "projects": projects,
                    "waiting_goals": waiting_goals,
                    "waiting_offers": [offer.text for offer in waiting],
                    "promo_events": list(promos),
                    "mail": mail_view(messages),
                    "now": until.astimezone(self._tz()).isoformat(timespec="minutes"),
                },
                ensure_ascii=False,
            ),
        )
        text = answer.text
        if answer.promo and answer.promo.strip():
            text += "\n\n🎟 " + " ".join(answer.promo.split())
        text = hide_codes(text)
        if waiting_goals:
            # Listed by the server: the model may leave a goal out, the owner must not miss one.
            tail = "\n\n" + "\n".join(["**Ждут тебя**", *waiting_goals])
            text = _clipped(text, max(0, _POST_CHARS - len(tail))) + tail
        return text, self._usable(answer.offers, until)

    async def _mail_background(self, session: AsyncSession) -> dict[str, Any]:
        """What the owner said about themselves and how they took the latest mail offers."""
        notes = (await MemoryUnitRepository(session).notebook(scope=MemoryScope.GLOBAL)).notes
        past: list[dict[str, Any]] = []
        for offers in await session.scalars(
            select(AssistantEntry.offers)
            .where(_IS_MAIL_POST, func.jsonb_typeof(AssistantEntry.offers) == "array")
            .order_by(AssistantEntry.created_at.desc())
            .limit(PAST_OFFERS * 5)
        ):
            past += [
                {
                    "kind": offer["kind"],
                    "label": hide_codes(offer.get("label", "")),
                    "text": hide_codes(offer.get("text", ""))[:_PAST_OFFER_CHARS],
                    "outcome": offer["state"],
                }
                for offer in offers or []
                if offer.get("state") in ("done", "dismissed") and offer.get("kind") in _OFFER_ICONS
            ]
        return {
            "owner_memory": [note.text for note in notes],
            "past_offers": past[:PAST_OFFERS],
        }

    def _usable(self, offers: Sequence[Offer], until: datetime) -> list[Offer]:
        usable: list[Offer] = []
        for offer in offers:
            if not (
                (offer.expires_at is None or offer.expires_at > until)
                and self._complete(offer, until)
            ):
                continue
            cleaned = without_codes_in_offer(offer)
            if (
                cleaned.kind == "email"
                and cleaned.email is not None
                and email_draft_block_reason(cleaned.email) is not None
            ):
                body = cleaned.email.body.strip().replace("```", "")
                text = cleaned.text
                if body and "```" not in text and len(text) + len(body) + 10 <= 900:
                    text = f"{text}\n\n```\n{body}\n```"
                cleaned = cleaned.model_copy(update={"kind": "notice", "email": None, "text": text})
            usable.append(cleaned)
        return usable

    @staticmethod
    def _complete(offer: Offer, until: datetime) -> bool:
        return (
            offer.kind == "notice"
            or (offer.kind == "event" and offer.event is not None)
            or (offer.kind == "email" and offer.email is not None)
            or (offer.kind == "remind" and offer.remind is not None and offer.remind.at > until)
        )

    async def _mail_offers(self, since: datetime, until: datetime) -> tuple[list[Offer], list[str]]:
        """Offers from the mail of the period, and its promotional events in a line each."""
        assert self._google is not None and self._mail_model is not None
        if until <= since:
            return [], []
        messages = await self._google.mail(mail_query(since, until), limit=MAIL_LIMIT)
        if not messages:
            return [], []
        async with self._factory() as session:
            known = await self._mail_background(session)
        today = until.astimezone(self._tz()).date()
        calendar = await self._google.events(today, today + timedelta(days=62))
        system = MAIL_PROMPT.format(tz=self._settings.timezone)
        now = until.astimezone(self._tz()).isoformat(timespec="minutes")
        payload: dict[str, Any] = {
            **known,
            "mail": mail_view(messages),
            "calendar": [{"title": e["title"], "start": e["start"]} for e in calendar],
        }
        answer = await self._mail_model.ask(
            MailOffers,
            system=system,
            user=json.dumps({**payload, "now": now}, ensure_ascii=False),
        )
        if (answer.enrich_queries or answer.enrich_urls) and (
            self._web is not None or answer.enrich_urls
        ):
            enrichment: dict[str, Any] = {}
            if answer.enrich_queries and self._web is not None:
                enrichment["web"] = await self._look_up(answer.enrich_queries[:3])
            if answer.enrich_urls:
                pages: dict[str, str] = {}
                for url in answer.enrich_urls[:2]:
                    try:
                        pages[url] = (await self._read_link(url))[:3_000]
                    except Exception:
                        _LOG.debug("mail enrichment page fetch failed", extra={"url": url})
                if pages:
                    enrichment["pages"] = pages
            if enrichment:
                answer = await self._mail_model.ask(
                    MailOffers,
                    system=system,
                    user=json.dumps(
                        {**payload, "enrichment": enrichment, "now": now}, ensure_ascii=False
                    ),
                )
        promos = [hide_codes(" ".join(line.split()))[:200] for line in answer.promo_events]
        return self._usable(answer.offers, until), [line for line in promos if line]

    async def _offer(
        self,
        session: AsyncSession,
        offers: list[Offer],
        key: str,
        *,
        header: str = MAIL_HEADER,
        intro: str | None = None,
    ) -> None:
        if await session.scalar(
            select(TransactionalOutbox.id).where(TransactionalOutbox.idempotency_key == key)
        ):
            return  # A retried check that already offered.
        chat_id, thread_id = self._settings.chat_id, self._settings.message_thread_id
        assert chat_id is not None and thread_id is not None
        offers = _fitting(offers, _POST_CHARS - len(intro or ""))
        lines = [f"• {offer.text}" for offer in offers]
        body = "\n".join([f"{header}:", *([intro] if intro else []), *lines])
        entry = AssistantEntry(
            id=uuid.uuid4(),
            chat_id=chat_id,
            message_thread_id=thread_id,
            role="assistant",
            body=body,
            dispatches=[],
            offers=[{**offer.model_dump(mode="json"), "state": "open"} for offer in offers] or None,
        )
        session.add(entry)
        await session.flush()
        buttons: Buttons = [
            [[f"{_OFFER_ICONS[offer.kind]} {offer.label}", f"as:m{index}:{entry.id.hex}"]]
            for index, offer in enumerate(offers)
            if offer.kind in _OFFER_ICONS
        ]
        if buttons:
            buttons.append([["🙅 Не надо", f"as:x:{entry.id.hex}"]])
        await schedule(
            session,
            operation="reply",
            key=key,
            payload={
                "chat_id": chat_id,
                "thread_id": thread_id,
                "html": "\n".join(
                    [
                        f"<b>{escape(header)}</b>",
                        *([telegram_markdown_html(intro)] if intro else []),
                        *(_render_offer_html(offer) for offer in offers),
                    ]
                ),
                "reply_to": None,
                "buttons": buttons,
                "entry_id": str(entry.id),
            },
        )

    async def _take_offer(self, entry_id: uuid.UUID, action: str) -> None:
        async with self._factory.begin() as session:
            entry = await session.get(AssistantEntry, entry_id, with_for_update=True)
            if entry is None or not entry.offers:
                return
            offers = [dict(offer) for offer in entry.offers]
            if action == "x":
                for offer in offers:
                    if offer["state"] == "open":
                        offer["state"] = "dismissed"
            else:
                index = int(action[1:])
                if index >= len(offers) or offers[index]["state"] != "open":
                    await self._say(session, entry, "Это уже сделано.", key="offer")
                    return
                taken = Offer.model_validate(offers[index])
                if taken.event is not None:
                    if self._google is None:
                        line = "⚠️ Календарь не подключён, событие не добавлено."
                    else:
                        line = await self._add_event(f"{entry.id.hex}m{index}", taken.event)
                elif taken.email is not None:
                    if self._google is None:
                        line = "⚠️ Почта не подключена, письмо не отправлено."
                    else:
                        line = await self._send_email(taken.email)
                elif taken.project_action is not None:
                    line = await self._apply_project_action(session, entry, taken.project_action)
                elif taken.remind is not None:
                    line = await self._remind(
                        session, entry, taken.remind, f"{entry.id}:m{index}", datetime.now(UTC)
                    )
                else:
                    return
                if line.startswith("⚠️"):
                    await self._say(session, entry, line, key="offer")
                    return
                offers[index]["state"] = "done"
                await self._say(session, entry, line, key="offer")
            entry.offers = offers
            await self._clear_taken(session, entry, offers)

    async def _take_browser(self, entry_id: uuid.UUID, index: int) -> None:
        """Run a browser step the owner confirmed. At most once: it is claimed before it runs."""
        async with self._factory.begin() as session:
            entry = await session.get(AssistantEntry, entry_id, with_for_update=True)
            if entry is None or not entry.offers:
                return
            offers = [dict(offer) for offer in entry.offers]
            if index >= len(offers):
                return
            offer = offers[index]
            taken = Offer.model_validate(offer)
            if offer["state"] != "open":
                line = "Это уже сделано."
                if offer["state"] in ("running", "unknown"):
                    # Running: the worker that claimed it died before it wrote the outcome.
                    offer["state"] = "unknown"
                    entry.offers = offers
                    line = _BROWSER_UNKNOWN.format(label=taken.label)
                elif offer["state"] == "refused":
                    line = "Это уже не актуально: попроси меня посмотреть страницу ещё раз."
                await self._say(session, entry, line, key="offer")
                return
            step = taken.browser
            if step is None:
                return
            browser = self._browser
            if browser is None:
                await self._say(session, entry, "⚠️ Браузер не подключён.", key="offer")
                return
            raw_target = offer.get("target")
            target = BrowserTarget.model_validate(raw_target) if raw_target else None
            if target is None and step.action not in BROWSER_READ_ACTIONS:
                # Offered before fingerprints were kept: nobody knows what the number is now.
                offer["state"] = "refused"
                entry.offers = offers
                line = f"⚠️ Не нажимаю «{taken.label}»: кнопка устарела. Попроси меня ещё раз."
                await self._say(session, entry, line, key="offer")
                await self._clear_taken(session, entry, offers)
                return
            offer["state"] = "running"
            entry.offers = offers
            chat_id, thread_id = entry.chat_id, entry.message_thread_id
        photos: list[bytes] = []
        page: BrowserPage | None = None
        try:
            result = await browser.confirm(_browser_payload(step), target)
        except BrowserOutcomeUnknown:
            state, line = "unknown", _BROWSER_UNKNOWN.format(label=taken.label)
        except BrowserRefused as error:
            why = next(
                (text for code, text in _BROWSER_REFUSALS.items() if code in str(error)),
                str(error),
            )
            state = "refused"
            line = f"⚠️ «{taken.label}» не выполнено: {why}. Попроси меня посмотреть ещё раз."
        except BrowserError as error:
            # It never reached the browser, so another tap cannot do it twice.
            state, line = "open", f"⚠️ Браузер недоступен ({error}). Можно нажать ещё раз."
        else:
            state = "done"
            page = take_page(result)
            shot = result.get("screenshot_b64")
            if isinstance(shot, str) and shot:
                with contextlib.suppress(binascii.Error, ValueError):
                    photos.append(base64.b64decode(shot, validate=True))
            where = " — ".join(str(result[k]) for k in ("title", "url") if result.get(k))
            line = f"🌐 Сделал: {taken.label}" + (f"\n{where}" if where else "")
        async with self._factory.begin() as session:
            entry = await session.get(AssistantEntry, entry_id, with_for_update=True)
            if entry is None or not entry.offers:
                return
            offers = [dict(offer) for offer in entry.offers]
            offers[index]["state"] = state
            if page is not None:
                # A field filled on the owner's word must not make the form's button look changed.
                for other in offers:
                    if other["state"] == "open" and other.get("target"):
                        known = BrowserTarget.model_validate(other["target"])
                        other["target"] = page.refreshed(known).model_dump(mode="json")
            entry.offers = offers
            await self._say(session, entry, line, key="offer")
            await self._clear_taken(session, entry, offers)
        if photos and self._send_photo is not None:
            with contextlib.suppress(Exception):
                await self._send_photo(
                    chat_id=chat_id,
                    thread_id=thread_id,
                    photo=photos[0],
                    caption=None,
                    reply_to=None,
                )

    async def _clear_taken(
        self, session: AsyncSession, entry: AssistantEntry, offers: Sequence[dict[str, Any]]
    ) -> None:
        """Take the buttons away once none of the offers can be acted on."""
        actionable = [o for o in offers if o["kind"] in _OFFER_ICONS and o["state"] == "open"]
        if not actionable and entry.telegram_message_id is not None:
            await schedule(
                session,
                operation="reply",
                key=f"assistant:clear:{entry.id}",
                payload={"clear": entry.telegram_message_id, "chat_id": entry.chat_id},
            )

    async def _button(self, payload: dict[str, Any]) -> None:
        entry_id = uuid.UUID(payload["entry_id"])
        action = payload["action"]
        if action.startswith("b"):
            await self._take_browser(entry_id, int(action[1:]))
        elif action == "u":
            await self._undo_memory(entry_id)
        elif action == "x" or action.startswith("m"):
            await self._take_offer(entry_id, action)
        elif action == "e":
            await self._edit(entry_id)
        else:
            await self._send_plan(entry_id, int(payload["user_id"]))

    async def start_memory_review(self) -> None:
        """Start the nightly owner memory review unless one is already scheduled."""
        if not self._settings.memory_review:
            return
        async with self._factory.begin() as session:
            scheduled = await session.scalar(
                select(TransactionalOutbox.id).where(
                    TransactionalOutbox.idempotency_key.startswith(MEMORY_REVIEW_KEY),
                    TransactionalOutbox.status.in_((DeliveryStatus.PENDING, DeliveryStatus.LEASED)),
                )
            )
            if scheduled is None:
                await self._next_memory_review(session)

    async def _next_memory_review(
        self,
        session: AsyncSession,
        *,
        since: datetime | None = None,
        after: datetime | None = None,
    ) -> None:
        """The next review; ``after`` is the end of the last one, which may run a bit early."""
        now = datetime.now(UTC)
        clock = f"{self._settings.memory_review_hour:02d}:00"
        due = watch_due(max(now, after or now), 24, clock, self._tz(), first=True)
        await schedule(
            session,
            operation="memory_review",
            key=f"{MEMORY_REVIEW_KEY}{due.isoformat()}",
            payload={
                "since": (since or due - timedelta(days=1)).isoformat(),
                "until": due.isoformat(),
            },
            delay=(due - now).total_seconds(),
        )

    async def _memory_review(self, payload: dict[str, Any], *, final: bool) -> None:
        """Review the day's owner messages, then schedule the next night.

        A night that failed for good leaves its messages to the next ones.
        """
        if not self._settings.memory_review:
            return  # Switched off; the chain ends here.
        since = datetime.fromisoformat(payload["since"])
        until = datetime.fromisoformat(payload["until"])
        done = until
        try:
            await self._review_memory(since, until)
        except Exception as failure:
            if not final:
                raise
            # Not without end: words that fail every night must not stop later ones.
            done = max(since, until - _REVIEW_CATCH_UP)
            _LOG.warning(
                "owner memory review failed",
                extra={"event": "assistant.memory_review_failed", "error": type(failure).__name__},
                exc_info=True,
            )
        async with self._factory.begin() as session:
            await self._next_memory_review(session, since=done, after=until)

    async def _review_memory(self, since: datetime, until: datetime) -> None:
        chat_id, thread_id = self._settings.chat_id, self._settings.message_thread_id
        assert chat_id is not None and thread_id is not None
        # The night's post also says that its changes are written.
        entry_id = uuid.uuid5(uuid.NAMESPACE_URL, f"{MEMORY_REVIEW_KEY}{chat_id}:{until}")
        async with self._factory() as session:
            if await session.get(AssistantEntry, entry_id) is not None:
                return
            messages = await owner_messages(
                session, chat_id=chat_id, thread_id=thread_id, since=since, until=until
            )
            notebook, fingerprint = await owner_notebook(session)
        if not messages:
            return
        review = await self._model.ask(
            MemoryReview,
            system=REVIEW_PROMPT,
            user=json.dumps({**notebook, "messages": messages}, ensure_ascii=False),
        )
        async with self._factory.begin() as session:
            change = await apply_review(
                session, review, fingerprint=fingerprint, review_id=entry_id
            )
            if change is None:
                return
            session.add(
                AssistantEntry(
                    id=entry_id,
                    chat_id=chat_id,
                    message_thread_id=thread_id,
                    role="assistant",
                    body=change["text"],
                    dispatches=[],
                    offers=[change],
                )
            )
            await session.flush()
            await schedule(
                session,
                operation="reply",
                key=f"assistant:memorypost:{entry_id}",
                payload={
                    "chat_id": chat_id,
                    "thread_id": thread_id,
                    "html": escape(change["text"]),
                    "reply_to": None,
                    "buttons": [[["↩️ Отменить", f"as:u:{entry_id.hex}"]]],
                    "entry_id": str(entry_id),
                },
                delay=self._until_awake(datetime.now(self._tz())),
            )

    def _until_awake(self, local: datetime) -> float:
        """Seconds until the quiet hours end; zero outside them."""
        if not quiet(local.hour, self._settings.mail_quiet_hours):
            return 0
        clock = time(self._settings.mail_quiet_hours[1] % 24).isoformat("minutes")
        now = local.astimezone(UTC)
        return (watch_due(now, 24, clock, self._tz(), first=True) - now).total_seconds()

    async def _undo_memory(self, entry_id: uuid.UUID) -> None:
        async with self._factory.begin() as session:
            entry = await session.get(AssistantEntry, entry_id, with_for_update=True)
            if entry is None or not entry.offers or entry.offers[0]["kind"] != MEMORY_CHANGE:
                return
            change = dict(entry.offers[0])
            if change["state"] != "open":
                await self._say(session, entry, "Это уже отменено.", key="memory")
                return
            try:
                async with session.begin_nested():
                    await undo_review(session, change)
            except DomainError:
                await self._say(
                    session,
                    entry,
                    "⚠️ Не могу отменить: прежние заметки уже не помещаются в память. "
                    "Убери лишнее через /memory и нажми ещё раз.",
                    key="memory",
                )
                return
            entry.offers = [{**change, "state": "undone"}]
            await self._say(session, entry, "↩️ Вернула память как было.", key="memory")
            if entry.telegram_message_id is not None:
                await schedule(
                    session,
                    operation="reply",
                    key=f"assistant:clear:{entry.id}",
                    payload={"clear": entry.telegram_message_id, "chat_id": entry.chat_id},
                )

    async def _edit(self, entry_id: uuid.UUID) -> None:
        async with self._factory.begin() as session:
            entry = await session.get(AssistantEntry, entry_id, with_for_update=True)
            if entry is None or entry.plan_status != "pending":
                return
            entry.plan_status = "editing"
            await self._say(session, entry, "✏️ Напиши, что поменять в плане.", key="edit")

    async def _send_plan(self, entry_id: uuid.UUID, user_id: int) -> None:
        async with self._factory() as session:
            entry = await session.get(AssistantEntry, entry_id)
            if entry is None:
                return
            if entry.plan_status not in ("pending", "editing", "sending"):
                async with self._factory.begin() as write:
                    await self._say(write, entry, "Этот план уже не актуален.", key="stale")
                return
            project = dict(entry.new_project) if entry.new_project else None
            names = {ref.project_id: ref.name for ref in self._projects()}
            if (
                project is not None
                and entry.plan_status in ("pending", "editing")
                and project["project_id"] in names
            ):
                async with self._factory.begin() as write:
                    stored = await write.get(AssistantEntry, entry_id, with_for_update=True)
                    assert stored is not None
                    await self._supersede(write, stored)
                    line = f"Проект «{names[project['project_id']]}» уже есть, план закрыл."
                    await self._say(write, stored, line, key="stale")
                return
            sessions = {
                row.project_id: row.id
                for row in await session.scalars(
                    select(ProjectDiscussionSession).where(
                        ProjectDiscussionSession.project_id.in_(
                            [d["project_id"] for d in entry.dispatches]
                        ),
                        ProjectDiscussionSession.status == DiscussionSessionStatus.ACTIVE,
                    )
                )
            }
        async with self._factory.begin() as session:
            stored = await session.get(AssistantEntry, entry_id, with_for_update=True)
            assert stored is not None
            stored.plan_status = "sending"
        sent: list[str] = []
        failed: list[str] = []
        creating = False
        if project is not None and project.get("state") is None:
            try:
                await self._create_project(entry, project, user_id)
                creating = True
            except Exception as error:  # the plan's other lines still go out
                _LOG.warning(
                    "project creation failed",
                    extra={"event": "assistant.project_failed", "error": type(error).__name__},
                    exc_info=True,
                )
                failed.append(f"проект «{project['name']}» ({type(error).__name__})")
        for index, dispatch in enumerate(entry.dispatches):
            project_id = dispatch["project_id"]
            name = names.get(project_id, project_id)
            session_id = sessions.get(project_id)
            if session_id is None:
                failed.append(f"{name} (нет активного топика)")
                continue
            try:
                override_kwargs = {
                    key: dispatch[key]
                    for key in ("target_node", "worker_profile", "batch_profile")
                    if dispatch.get(key) is not None
                }
                result = await self._submit(
                    user_id=user_id,
                    project_id=project_id,
                    session_id=session_id,
                    # Stable per plan line: a retried button never sends twice.
                    request_id=uuid.uuid5(entry_id, str(index)),
                    text=dispatch["request"],
                    **override_kwargs,
                )
            except (PermissionError, ValueError) as error:
                failed.append(f"{name} ({error})")
                continue
            if result.get("status") in ("accepted", "duplicate"):
                sent.append(name)
            else:
                failed.append(f"{name} ({result.get('reason') or result.get('status')})")
        lines = []
        if creating:
            assert project is not None
            lines.append(f"🛠 Создаю проект «{project['name']}»: топик есть, остальное пара минут.")
        if sent:
            lines.append("🚀 Отправил: " + ", ".join(sent))
        if failed:
            lines.append("⚠️ Не отправил: " + ", ".join(failed))
        done = bool(sent) or creating
        async with self._factory.begin() as session:
            stored = await session.get(AssistantEntry, entry_id, with_for_update=True)
            assert stored is not None
            stored.plan_status = "sent" if done else "pending"
            if stored.telegram_message_id is not None and done:
                await schedule(
                    session,
                    operation="reply",
                    key=f"assistant:clear:{stored.id}",
                    payload={"clear": stored.telegram_message_id, "chat_id": stored.chat_id},
                )
            await self._say(session, stored, "\n".join(lines) or "Нечего отправлять.", key="sent")

    async def _create_project(
        self, entry: AssistantEntry, project: dict[str, Any], user_id: int
    ) -> None:
        from vuzol.projects.setup import SetupRequest, queue_setup

        assert self._create_topic is not None
        name = " ".join(str(project["name"]).split())
        if project.get("thread_id") is None:
            project["thread_id"] = await self._create_topic(chat_id=entry.chat_id, name=name)
        project.update(state="creating", user_id=user_id)
        async with self._factory.begin() as session:
            stored = await session.get(AssistantEntry, entry.id, with_for_update=True)
            assert stored is not None
            stored.new_project = project
            await queue_setup(
                session,
                SetupRequest(
                    entry_id=entry.id,
                    project_id=project["project_id"],
                    name=name,
                    description=project["description"],
                    chat_id=entry.chat_id,
                    thread_id=project["thread_id"],
                ),
            )

    async def _project_ready(self, payload: dict[str, Any]) -> None:
        entry_id = uuid.UUID(payload["entry_id"])
        async with self._factory() as session:
            entry = await session.get(AssistantEntry, entry_id)
            if entry is None or not entry.new_project:
                return
            project = dict(entry.new_project)
            discussion = await session.scalar(
                select(ProjectDiscussionSession.id).where(
                    ProjectDiscussionSession.project_id == project["project_id"],
                    ProjectDiscussionSession.status == DiscussionSessionStatus.ACTIVE,
                )
            )
        if project.get("state") == "ready":
            return
        name, thread_id = project["name"], int(project["thread_id"])
        await self._send(
            chat_id=entry.chat_id,
            thread_id=thread_id,
            html=f"👋 Топик проекта «{escape(name)}». Пиши сюда задачи: их берёт лид проекта.",
            reply_to=None,
            buttons=[],
        )
        lines = [f"✅ Создал проект «{name}»: {topic_link(entry.chat_id, thread_id)}"]
        if project.get("first_request") and discussion is not None:
            try:
                result = await self._submit(
                    user_id=int(project["user_id"]),
                    project_id=project["project_id"],
                    session_id=discussion,
                    request_id=uuid.uuid5(entry_id, "first-request"),
                    text=project["first_request"],
                )
                ok = result.get("status") in ("accepted", "duplicate")
            except (PermissionError, ValueError):
                ok = False
            lines.append(
                "🚀 Отправил первую задачу лиду." if ok else "⚠️ Первую задачу не отправил."
            )
        async with self._factory.begin() as session:
            stored = await session.get(AssistantEntry, entry_id, with_for_update=True)
            assert stored is not None
            stored.new_project = {**project, "state": "ready"}
            await self._say(session, stored, "\n".join(lines), key="project-ready")

    async def _project_failed(self, payload: dict[str, Any]) -> None:
        async with self._factory.begin() as session:
            entry = await session.get(
                AssistantEntry, uuid.UUID(payload["entry_id"]), with_for_update=True
            )
            if entry is None or not entry.new_project:
                return
            entry.new_project = {**entry.new_project, "state": "failed"}
            reason = payload.get("reason", "ошибка")
            text = f"⚠️ Не получилось создать проект «{entry.new_project['name']}» ({reason})."
            await self._say(session, entry, text, key="project-failed")

    async def _mcp_create_project(self, payload: dict[str, Any]) -> None:
        if self._create_topic is None:
            _LOG.warning(
                "skipping mcp_create_project: project setup is disabled",
                extra={"event": "assistant.mcp_project_disabled"},
            )
            return
        entry_id = uuid.UUID(str(payload["entry_id"]))
        project_id = str(payload["project_id"])
        name = " ".join(str(payload["name"]).split())
        description = str(payload["description"])
        first_request = payload.get("first_request")
        user_id = int(payload["user_id"])
        source_name = str(payload.get("source_name") or "MCP")
        notice = f"🆕 Создаю проект «{name}» ({project_id}) по запросу из {source_name}…"

        async with self._factory.begin() as session:
            entry = await session.get(AssistantEntry, entry_id)
            if (
                entry is not None
                and isinstance(entry.new_project, dict)
                and entry.new_project.get("state") in {"creating", "ready"}
            ):
                return
            if entry is None:
                latest = await session.scalar(
                    select(AssistantEntry).order_by(AssistantEntry.created_at.desc()).limit(1)
                )
                if latest is not None:
                    chat_id, thread_id = latest.chat_id, latest.message_thread_id
                else:
                    mapping = await session.scalar(
                        select(TopicMapping)
                        .where(
                            TopicMapping.topic_kind == "assistant", TopicMapping.enabled.is_(True)
                        )
                        .limit(1)
                    )
                    if mapping is None:
                        raise RuntimeError("assistant_topic_not_found")
                    chat_id, thread_id = mapping.chat_id, mapping.message_thread_id
                entry = AssistantEntry(
                    id=entry_id,
                    chat_id=chat_id,
                    message_thread_id=thread_id,
                    role="assistant",
                    body=notice,
                    new_project={
                        "project_id": project_id,
                        "name": name,
                        "description": description,
                        "first_request": first_request,
                    },
                    plan_status="sent",
                )
                session.add(entry)
                await session.flush()
            project_spec = dict(entry.new_project or {})

        await self._create_project(entry, project_spec, user_id)
        async with self._factory.begin() as session:
            stored = await session.get(AssistantEntry, entry_id)
            if stored is not None:
                await self._say(session, stored, notice, key="mcp-create-project")

    async def _say(self, session: AsyncSession, entry: AssistantEntry, text: str, key: str) -> None:
        await schedule(
            session,
            operation="reply",
            key=f"assistant:{key}:{entry.id}:{uuid.uuid4()}",
            payload={
                "chat_id": entry.chat_id,
                "thread_id": entry.message_thread_id,
                "html": telegram_markdown_html(text),
                "reply_to": entry.telegram_message_id,
                "buttons": [],
            },
        )

    async def _reply(self, payload: dict[str, Any]) -> None:
        if payload.get("clear"):
            await self._clear_buttons(
                chat_id=int(payload["chat_id"]), message_id=int(payload["clear"])
            )
            return
        rich_html = payload.get("rich_html")
        if self._send_rich is not None and rich_html and not payload.get("buttons"):
            try:
                message_id = await self._send_rich(
                    chat_id=int(payload["chat_id"]),
                    thread_id=int(payload["thread_id"]),
                    html=rich_html,
                    reply_to=payload.get("reply_to"),
                )
            except RichMessageRejected:
                message_id = await self._send_reply(payload)
            except BadRequest:
                raise
            except (TimedOut, NetworkError) as failure:
                raise LostTelegramResponse("assistant rich send outcome unknown") from failure
            if type(message_id) is not int or message_id <= 0:
                raise LostTelegramResponse("assistant rich send returned no confirmed message ID")
        else:
            message_id = await self._send_reply(payload)
        if payload.get("entry_id"):
            async with self._factory.begin() as session:
                stored = await session.get(AssistantEntry, uuid.UUID(payload["entry_id"]))
                if stored is not None:
                    stored.telegram_message_id = message_id

    async def _send_reply(self, payload: dict[str, Any]) -> int:
        return await self._send(
            chat_id=int(payload["chat_id"]),
            thread_id=int(payload["thread_id"]),
            html=str(payload["html"]),
            reply_to=payload.get("reply_to"),
            buttons=payload.get("buttons") or [],
        )

    def _turn_input(self, context: dict[str, Any]) -> str:
        """The turn's JSON. Prompt caches match a prefix, so what changes every call is last."""
        left = {key: value for key, value in context.items() if key.endswith("_left")}
        stable = {key: value for key, value in context.items() if key not in left}
        return json.dumps({**stable, **left, "now": self._now()}, ensure_ascii=False)

    def _prompt(self) -> str:
        lookup = (
            RESEARCH_LOOKUP
            if self._researcher is not None
            else SEARCH_LOOKUP.format(per_round=self._settings.searches_per_round)
        )
        return TURN_PROMPT.format(
            tz=self._settings.timezone,
            lookup=lookup,
            google=GOOGLE_TOOLS if self._google is not None else "",
            browser=(
                BROWSER_TOOLS.format(rounds=self._settings.browser_max_steps)
                if self._browser is not None
                else ""
            ),
        )


def _fitting(offers: Sequence[Offer], room: int) -> list[Offer]:
    """Offers whose lines fit the room, the long ones cut evenly."""
    if sum(len(offer.text) + 3 for offer in offers) <= room:
        return list(offers)
    share = max(80, room // len(offers) - 3)
    return [
        offer
        if len(offer.text) <= share
        else offer.model_copy(update={"text": offer.text[: share - 1].rstrip() + "…"})
        for offer in offers
    ]


def _watch_days(interval_hours: int) -> int:
    return max(1, round(interval_hours / 24))


def watch_due(
    now: datetime,
    interval_hours: int,
    local_time: str | None,
    tz: ZoneInfo,
    *,
    first: bool = False,
) -> datetime:
    """When a watch is checked next; with a local time it stays there across DST and delays."""
    if local_time is None:
        return now + timedelta(hours=interval_hours)
    clock = time.fromisoformat(local_time)
    day = now.astimezone(tz).date()
    # In UTC: datetimes that share a zone are compared by wall clock, which DST breaks.
    today = datetime.combine(day, clock, tz).astimezone(UTC)
    if today <= now + (timedelta(0) if first else _WATCH_EARLY):
        day += timedelta(days=1)
    if not first:
        day += timedelta(days=_watch_days(interval_hours) - 1)
    return datetime.combine(day, clock, tz).astimezone(UTC)


def topic_link(chat_id: int, thread_id: int) -> str:
    """A t.me link to a forum topic of a supergroup."""
    internal = str(chat_id).removeprefix("-100")
    return f"https://t.me/c/{internal}/{thread_id}"


def _with_held_steps(turn: Turn) -> Turn:
    """Steps the model still wants to take itself wait for the owner like the confirmed ones."""
    held = [step for step in turn.browser if step.action not in BROWSER_READ_ACTIONS]
    known = [_browser_payload(step) for step in turn.browser_confirm]
    held = [step for step in held if _browser_payload(step) not in known]
    if not held:
        return turn
    steps = [*turn.browser_confirm, *held][:_BROWSER_OFFERS]
    return turn.model_copy(update={"browser_confirm": steps})


def _browser_payload(step: BrowserAction) -> dict[str, Any]:
    return step.model_dump(exclude={"label"}, exclude_none=True)


def _browser_summary(step: BrowserAction) -> str:
    target = step.url or (f"#{step.ref}" if step.ref is not None else step.selector) or ""
    value = f" «{step.value}»" if step.value and step.action in ("fill", "select", "press") else ""
    return f"{step.action} {target}{value}".strip()[:300]


def _browser_notice(step: BrowserAction, target: BrowserTarget | None) -> str:
    """What the owner agrees to, from the page itself. Its words get no formatting."""
    if target is None:
        return _plain(_browser_summary(step), 300)
    element = target.element
    name = element.text or element.placeholder or element.name or element.href or element.tag
    parts = [f"{_BROWSER_VERBS[step.action]} «{_plain(name, 80)}»"]
    if step.action != "click":
        parts[0] += f": {_plain(step.value or '', 200)}"
    parts.append(_plain(target.page, 200))
    form = element.form.partition(" ")[2]
    if form and form.split("?", 1)[0] != target.page.split("?", 1)[0]:
        parts.append(f"форма уходит на {_plain(form, 200)}")
    return " · ".join(parts)


def _plain(text: str, limit: int) -> str:
    return _clipped(" ".join(text.translate(_NO_MARKUP).split()), limit)


def _age(waited: timedelta) -> str:
    if waited.days > 0:
        return f"{waited.days} д"
    return f"{hours} ч" if (hours := waited // timedelta(hours=1)) > 0 else "меньше часа"


def _clipped(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[: max(0, limit - 1)].rstrip() + "…"


def _goal_view(goal: ManagedGoal | None) -> dict[str, Any] | None:
    if goal is None:
        return None
    request = goal.original_request
    return {
        "request": request[:_GOAL_CHARS] + ("…" if len(request) > _GOAL_CHARS else ""),
        "lifecycle": goal.lifecycle,
        "waiting_reason": goal.waiting_reason,
        "since": goal.created_at.date().isoformat(),
        "updated": goal.updated_at.date().isoformat(),
    }


def _inbox_item(note: Note, owner: int, kinds: set[str]) -> InboxItem:
    fields = {"url": note.url, "source": "assistant"} if note.url else {"source": "assistant"}
    return InboxItem(
        owner_user_id=owner,
        # The knowledge base lives in the owner's private chat, whose id is their user id.
        chat_id=owner,
        kind=note.kind if note.kind in kinds else "note",
        title=note.title,
        summary=note.summary,
        tags=note.tags,
        fields=fields,
        event_start=note.event_start if note.event_start and note.event_start.tzinfo else None,
        todo_state="open" if is_todo(note.title, note.tags) else None,
    )


def _ended_view(goal: ManagedGoal) -> dict[str, Any]:
    request = goal.original_request
    return {
        "request": request[:_GOAL_CHARS] + ("…" if len(request) > _GOAL_CHARS else ""),
        "lifecycle": goal.lifecycle,
        "reason": goal.waiting_reason,
        "ended": goal.updated_at.date().isoformat(),
    }


def _entry_view(entry: AssistantEntry) -> dict[str, Any]:
    view: dict[str, Any] = {"role": entry.role, "text": entry.body}
    if entry.dispatches:
        view["plan"] = entry.dispatches
    if entry.new_project:
        view["new_project"] = {
            key: entry.new_project[key]
            for key in ("project_id", "name", "description", "first_request", "state")
            if entry.new_project.get(key) is not None
        }
    if entry.dispatches or entry.new_project:
        view["plan_status"] = entry.plan_status
    if entry.offers:
        view["offers"] = [{"text": o["text"], "state": o["state"]} for o in entry.offers]
    return view
