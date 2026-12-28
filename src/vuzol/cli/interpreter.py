"""Dedicated Step 05 attachment and semantic interpretation runtime."""

import asyncio
import os
import signal
import socket
import uuid
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from telegram import (
    Bot,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    LinkPreviewOptions,
    ReplyParameters,
)
from telegram.constants import ParseMode
from telegram.error import TelegramError

from vuzol.assistant.browser import BrowserClient
from vuzol.assistant.browser_read import BrowserReader
from vuzol.assistant.google import GoogleAccount
from vuzol.assistant.research import Researcher
from vuzol.assistant.service import AssistantWorker, ProjectRef
from vuzol.config import (
    ConfigurationBundle,
    RuntimeConfiguration,
    ScopedSecretResolver,
    get_runtime_configuration,
)
from vuzol.config.models import LaunchMode, TopicKind
from vuzol.config.settings import AssistantSettings
from vuzol.experiments.canary import canary_policy_from_settings
from vuzol.inbox.fetch import describe_link
from vuzol.inbox.model import ChatModel, InboxModel, ModelChain, UsageHook, stable_session_id
from vuzol.inbox.search import WebSearch
from vuzol.inbox.service import InboxWorker
from vuzol.inbox.usage import UsageRecorder
from vuzol.interpretation.adapters import (
    OpenAICompatibleInterpreter,
    OpenAICompatibleTranscriber,
)
from vuzol.interpretation.domain import TranscriptionInput
from vuzol.interpretation.evaluation import require_eligible_report
from vuzol.interpretation.jev import JevDecisionsInterpreter
from vuzol.interpretation.service import InterpretationPipeline, transcription_keywords
from vuzol.leadership.access import ProjectAccess, ProjectApplication, WorkRequest
from vuzol.leadership.job_runner import ResearchJobRunner
from vuzol.leadership.provenance import RequestOrigin
from vuzol.model_calls.client import RelayedModel
from vuzol.model_calls.system_role import SystemRoleModel
from vuzol.monitor.service import MonitorWorker
from vuzol.observability import configure_logging, get_logger
from vuzol.providers.catalog import credential_access_policy
from vuzol.storage import create_engine, create_session_factory, resolve_database_dsn
from vuzol.storage.migration_preflight import require_migration_head
from vuzol.telegram.adapter import PythonTelegramClient, resolve_bot_token


def build_profile_interpreter(
    registries: ConfigurationBundle,
    resolver: ScopedSecretResolver,
    *,
    profile_id: str,
    timeout_seconds: float,
) -> OpenAICompatibleInterpreter:
    profile = registries.profiles.get(profile_id)
    if profile.provider != "openai-compatible" or profile.api_base_url is None:
        raise ValueError(f"unsupported interpreter profile: {profile.id}")
    if profile.credential_reference is None:
        raise ValueError(f"interpreter profile has no credential: {profile.id}")
    return OpenAICompatibleInterpreter(
        base_url=str(profile.api_base_url),
        credential=resolver.get(profile.credential_reference, f"profile:{profile.id}"),
        profile_id=profile.id,
        model=profile.model,
        provider_routing=profile.provider_routing,
        timeout_seconds=timeout_seconds,
        output_token_limit=profile.output_limit,
        reasoning_enabled=profile.reasoning_enabled,
    )


def build_profile_transcriber(
    registries: ConfigurationBundle,
    resolver: ScopedSecretResolver,
    *,
    profile_id: str,
    timeout_seconds: float,
) -> OpenAICompatibleTranscriber:
    profile = registries.profiles.get(profile_id)
    if profile.provider != "openai-compatible" or profile.api_base_url is None:
        raise ValueError(f"unsupported transcription profile: {profile.id}")
    if profile.credential_reference is None:
        raise ValueError(f"transcription profile has no credential: {profile.id}")
    return OpenAICompatibleTranscriber(
        base_url=str(profile.api_base_url),
        credential=resolver.get(profile.credential_reference, f"profile:{profile.id}"),
        profile_id=profile.id,
        model=profile.model,
        timeout_seconds=timeout_seconds,
    )


def build_inbox_model(
    registries: ConfigurationBundle,
    resolver: ScopedSecretResolver,
    *,
    profile_id: str,
    timeout_seconds: float,
    org_id: str | None = None,
    on_usage: UsageHook | None = None,
    session_id: str | None = None,
) -> InboxModel:
    profile = registries.profiles.get(profile_id)
    if profile.provider != "openai-compatible" or profile.api_base_url is None:
        raise ValueError(f"unsupported inbox profile: {profile.id}")
    if profile.credential_reference is None:
        raise ValueError(f"inbox profile has no credential: {profile.id}")
    return InboxModel(
        base_url=str(profile.api_base_url),
        credential=resolver.get(profile.credential_reference, f"profile:{profile.id}"),
        model=profile.model,
        timeout_seconds=timeout_seconds,
        output_tokens=profile.output_limit or 8_000,
        headers={"x-opencode-org-id": org_id} if org_id else None,
        on_usage=on_usage,
        session_id=session_id,
    )


def build_model_chain(
    runtime: RuntimeConfiguration,
    resolver: ScopedSecretResolver,
    *,
    profile_id: str,
    fallback_profile_ids: tuple[str, ...],
    org_ids: dict[str, str],
    timeout_seconds: float,
    factory: async_sessionmaker[AsyncSession] | None = None,
    purpose: str = "inbox",
    web_search: bool = False,
    mcp_servers: dict[str, str] | None = None,
    system_role: str | None = None,
    stable_session: bool = True,
) -> ModelChain:
    """The first profile's model with its spares.

    With ``system_role``, the owner's ``/model`` choice for that role replaces the first
    profile; it is read again on every call. ``stable_session`` gives all API calls of the
    purpose on a profile one routing id; without it every request gets its own.
    """

    def build(profile_id: str) -> ChatModel:
        profile = runtime.registries.profiles.get(profile_id)
        if profile.launch_mode is LaunchMode.CLI and factory is not None:
            # Subscription CLIs (Codex, Pi) run only in the executor's sandbox.
            return RelayedModel(
                factory,
                profile_id=profile.id,
                model=profile.model,
                purpose=purpose,
                timeout_seconds=timeout_seconds,
                web_search=web_search and profile.provider == "codex",
                mcp_servers=mcp_servers if profile.provider == "codex" else None,
            )
        return build_inbox_model(
            runtime.registries,
            resolver,
            profile_id=profile_id,
            timeout_seconds=timeout_seconds,
            org_id=org_ids.get(profile_id),
            on_usage=(
                UsageRecorder(
                    factory, provider=profile.provider, profile_id=profile.id, purpose=purpose
                )
                if factory is not None
                else None
            ),
            session_id=stable_session_id(purpose, profile.id) if stable_session else None,
        )

    def chain(first: str) -> ModelChain:
        models = [build(first)]
        for fallback in fallback_profile_ids:
            if fallback == first:
                continue
            try:
                models.append(build(fallback))
            except (LookupError, ValueError) as error:  # incl. a missing key file
                # A spare account without its key yet must not stop the worker.
                get_logger(__name__).warning(
                    "fallback profile unavailable",
                    extra={
                        "event": "inbox.fallback_unavailable",
                        "profile_id": fallback,
                        "error": type(error).__name__,
                    },
                )
        return ModelChain(models)

    if system_role is None or factory is None:
        return chain(profile_id)
    return SystemRoleModel(
        factory,
        runtime.registries,
        role_key=system_role,
        default_profile_id=profile_id,
        build=chain,
    )


def _markup(buttons: list[list[list[str]]]) -> InlineKeyboardMarkup | None:
    if not buttons:
        return None
    return InlineKeyboardMarkup(
        [
            [InlineKeyboardButton(label, callback_data=data) for label, data in row]
            for row in buttons
        ]
    )


def build_assistant_worker(
    runtime: RuntimeConfiguration,
    resolver: ScopedSecretResolver,
    factory: async_sessionmaker[AsyncSession],
    bot: Bot,
    transcriber: OpenAICompatibleTranscriber | None,
    owner: str,
) -> AssistantWorker:
    config = runtime.settings.assistant
    assert config.profile_id is not None
    application = ProjectApplication(runtime, factory)
    client = PythonTelegramClient(bot)
    interpretation = runtime.settings.interpretation

    def projects() -> list[ProjectRef]:
        found: dict[str, ProjectRef] = {}
        for topic in runtime.registries.topics.items():
            if (
                topic.kind is not TopicKind.PROJECT
                or topic.project_id is None
                or not topic.enabled
                or not topic.accepts_new_tasks
            ):
                continue
            project = runtime.registries.projects.get(topic.project_id)
            if project.enabled:
                name = topic.display_name or project.display_name
                found.setdefault(project.id, ProjectRef(project.id, name))
        return list(found.values())

    async def submit(
        *,
        user_id: int,
        project_id: str,
        session_id: uuid.UUID,
        request_id: uuid.UUID,
        text: str,
        target_node: str | None = None,
        worker_profile: str | None = None,
        batch_profile: str | None = None,
    ) -> dict[str, Any]:
        return await application.submit(
            ProjectAccess(user_id=user_id, projects={project_id: session_id}, allow_submit=True),
            WorkRequest(
                project_id=project_id,
                request_id=request_id,
                request=text,
                target_node=target_node,
                worker_profile=worker_profile,
                batch_profile=batch_profile,
            ),
            origin=RequestOrigin(
                channel="telegram_assistant",
                display_name="Ассистент",
                request_id=str(request_id),
            ),
            # Only the owner's own button press reaches here (assistant/ingress.py).
            preapproved=True,
        )

    async def send(
        *,
        chat_id: int,
        thread_id: int,
        html: str,
        reply_to: int | None,
        buttons: list[list[list[str]]],
    ) -> int:
        message = await bot.send_message(
            chat_id=chat_id,
            message_thread_id=thread_id,
            text=html,
            parse_mode=ParseMode.HTML,
            reply_markup=_markup(buttons),
            link_preview_options=LinkPreviewOptions(is_disabled=True),
            reply_parameters=(
                ReplyParameters(message_id=reply_to, allow_sending_without_reply=True)
                if reply_to
                else None
            ),
        )
        return message.message_id

    async def send_rich(*, chat_id: int, thread_id: int, html: str, reply_to: int | None) -> int:
        return await client.send_rich_message(
            chat_id=chat_id, thread_id=thread_id, html=html, reply_to=reply_to
        )

    async def create_topic(*, chat_id: int, name: str) -> int:
        topic = await bot.create_forum_topic(chat_id=chat_id, name=name)
        return topic.message_thread_id

    async def close_topic(*, chat_id: int, thread_id: int) -> None:
        with suppress(TelegramError):
            await bot.close_forum_topic(chat_id=chat_id, message_thread_id=thread_id)

    async def reopen_topic(*, chat_id: int, thread_id: int) -> None:
        with suppress(TelegramError):
            await bot.reopen_forum_topic(chat_id=chat_id, message_thread_id=thread_id)

    async def delete_topic(*, chat_id: int, thread_id: int) -> None:
        with suppress(TelegramError):
            await bot.delete_forum_topic(chat_id=chat_id, message_thread_id=thread_id)

    async def send_photo(
        *,
        chat_id: int,
        thread_id: int,
        photo: bytes,
        caption: str | None = None,
        reply_to: int | None = None,
    ) -> int | None:
        message = await bot.send_photo(
            chat_id=chat_id,
            message_thread_id=thread_id,
            photo=photo,
            caption=caption,
            reply_parameters=(
                ReplyParameters(message_id=reply_to, allow_sending_without_reply=True)
                if reply_to
                else None
            ),
        )
        return message.message_id

    async def clear_buttons(*, chat_id: int, message_id: int) -> None:
        with suppress(TelegramError):  # already cleared or too old to edit
            await bot.edit_message_reply_markup(
                chat_id=chat_id, message_id=message_id, reply_markup=None
            )

    async def transcribe(content: bytes, media_type: str) -> str:
        assert transcriber is not None
        result = await transcriber.transcribe(
            TranscriptionInput(
                content=content,
                media_type=media_type,
                language_hint=interpretation.language_hint,
                keywords=transcription_keywords(interpretation.transcription_keywords_file),
            )
        )
        return result.transcript

    inbox = runtime.settings.inbox
    web = (
        WebSearch(brave_key_file=inbox.brave_key_file, searxng_url=inbox.searxng_url)
        if inbox.brave_key_file or inbox.searxng_url
        else None
    )
    researcher = None
    if web is not None and config.research_profile_ids:
        first, *rest = config.research_profile_ids
        researcher = Researcher(
            build_model_chain(
                runtime,
                resolver,
                profile_id=first,
                fallback_profile_ids=tuple(rest),
                org_ids=config.opencode_org_ids,
                timeout_seconds=config.timeout_seconds,
                factory=factory,
                purpose="assistant_research",
            ),
            web,
            describe_link,
            rounds=config.search_rounds,
            per_round=config.searches_per_round,
            timezone=config.timezone,
        )
    return AssistantWorker(
        factory,
        config,
        model=build_model_chain(
            runtime,
            resolver,
            profile_id=config.profile_id,
            fallback_profile_ids=config.fallback_profile_ids,
            org_ids=config.opencode_org_ids,
            timeout_seconds=config.timeout_seconds,
            factory=factory,
            purpose="assistant_turn",
            web_search=config.native_search,
            mcp_servers=config.mcp_servers,
            system_role="assistant",
        ),
        projects=projects,
        submit=submit,
        send=send,
        send_rich=send_rich if runtime.settings.chat.rich_messages else None,
        clear_buttons=clear_buttons,
        download=client.download,
        transcribe=transcribe if transcriber is not None else None,
        search=web,
        researcher=researcher,
        # The root host unit does the rest; without it the button would hang.
        create_topic=create_topic if runtime.settings.project_setup.enabled else None,
        close_topic=close_topic,
        reopen_topic=reopen_topic,
        delete_topic=delete_topic,
        google=(
            GoogleAccount(config.google_token_path, timezone=config.timezone)
            if config.google_token_path is not None and config.google_token_path.exists()
            else None
        ),
        mail_model=(
            build_model_chain(
                runtime,
                resolver,
                profile_id=config.mail_profile_ids[0],
                fallback_profile_ids=config.mail_profile_ids[1:],
                org_ids=config.opencode_org_ids,
                timeout_seconds=config.timeout_seconds,
                factory=factory,
                purpose="assistant_mail",
            )
            if config.mail_profile_ids
            else None
        ),
        browser=build_browser_client(config),
        send_photo=send_photo,
        owner_user_id=next(iter(runtime.settings.allowed_user_ids), None),
        owner=owner,
    )


def build_browser_client(
    config: AssistantSettings, *, timeout_seconds: float = 35.0
) -> BrowserClient | None:
    if config.browser_socket_path is None and not config.browser_url:
        return None
    return BrowserClient(
        socket_path=config.browser_socket_path,
        base_url=config.browser_url,
        token_file=config.browser_token_file,
        timeout_seconds=timeout_seconds,
    )


def build_browser_read_runner(
    runtime: RuntimeConfiguration,
    resolver: ScopedSecretResolver,
    factory: async_sessionmaker[AsyncSession],
    owner: str,
) -> ResearchJobRunner | None:
    """Reads web pages for project leads, where the browser and a cheap model are configured."""
    config = runtime.settings.assistant
    lead = runtime.settings.project_lead
    # A step may first wait for the assistant's own, and follow several redirects.
    browser = build_browser_client(config, timeout_seconds=120.0)
    if browser is None or not config.research_profile_ids or not lead.enabled:
        return None
    first, *rest = config.research_profile_ids
    model = build_model_chain(
        runtime,
        resolver,
        profile_id=first,
        fallback_profile_ids=tuple(rest),
        org_ids=config.opencode_org_ids,
        timeout_seconds=config.timeout_seconds,
        factory=factory,
        purpose="lead_browser_read",
    )
    return ResearchJobRunner(
        factory,
        owner=f"{owner}:browser-read",
        model=BrowserReader(browser, model),
        enabled=lambda: lead.enabled,
        concurrency=1,
        lease_seconds=lead.lease_seconds,
        kind="browser_read",
    )


def build_inbox_worker(
    runtime: RuntimeConfiguration,
    resolver: ScopedSecretResolver,
    factory: async_sessionmaker[AsyncSession],
    bot: Bot,
    transcriber: OpenAICompatibleTranscriber | None,
    owner: str,
) -> InboxWorker:
    config = runtime.settings.inbox
    assert config.profile_id is not None
    models = build_model_chain(
        runtime,
        resolver,
        profile_id=config.profile_id,
        fallback_profile_ids=config.fallback_profile_ids,
        org_ids=config.opencode_org_ids,
        timeout_seconds=config.timeout_seconds,
        factory=factory,
        system_role="inbox",
    )
    client = PythonTelegramClient(bot)
    interpretation = runtime.settings.interpretation

    async def send(
        *, chat_id: int, html: str, reply_to: int | None, buttons: list[list[list[str]]]
    ) -> int:
        message = await bot.send_message(
            chat_id=chat_id,
            text=html,
            parse_mode=ParseMode.HTML,
            reply_markup=_markup(buttons),
            link_preview_options=LinkPreviewOptions(is_disabled=True),
            reply_parameters=(
                ReplyParameters(message_id=reply_to, allow_sending_without_reply=True)
                if reply_to
                else None
            ),
        )
        return message.message_id

    async def send_rich(*, chat_id: int, html: str, reply_to: int | None) -> int:
        return await client.send_rich_message(
            chat_id=chat_id, thread_id=None, html=html, reply_to=reply_to
        )

    async def transcribe(content: bytes, media_type: str) -> str:
        assert transcriber is not None
        result = await transcriber.transcribe(
            TranscriptionInput(
                content=content,
                media_type=media_type,
                language_hint=interpretation.language_hint,
                keywords=transcription_keywords(interpretation.transcription_keywords_file),
            )
        )
        return result.transcript

    return InboxWorker(
        factory,
        config,
        model=models,
        search=WebSearch(brave_key_file=config.brave_key_file, searxng_url=config.searxng_url),
        send=send,
        send_rich=send_rich if runtime.settings.chat.rich_messages else None,
        download=client.download,
        transcribe=transcribe if transcriber is not None else None,
        owner=owner,
    )


def build_monitor_worker(
    runtime: RuntimeConfiguration,
    resolver: ScopedSecretResolver,
    factory: async_sessionmaker[AsyncSession],
    bot: Bot,
) -> MonitorWorker:
    config = runtime.settings.monitor
    first, *rest = config.profile_ids
    assistant = runtime.settings.assistant

    async def send(
        *, chat_id: int, thread_id: int, html: str, buttons: list[list[list[str]]]
    ) -> int:
        message = await bot.send_message(
            chat_id=chat_id,
            message_thread_id=thread_id,
            text=html,
            parse_mode=ParseMode.HTML,
            reply_markup=_markup(buttons),
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )
        return message.message_id

    return MonitorWorker(
        factory,
        config,
        model=build_model_chain(
            runtime,
            resolver,
            profile_id=first,
            fallback_profile_ids=tuple(rest),
            org_ids=assistant.opencode_org_ids,
            timeout_seconds=assistant.timeout_seconds,
            factory=factory,
            purpose="monitor_classification",
            system_role="monitor",
            # One shared id could throttle parallel classification calls.
            stable_session=False,
        ),
        timezone=assistant.timezone,
        send=send,
    )


async def _poll(
    process_one: Callable[[], Awaitable[bool]],
    stop_event: asyncio.Event,
    interval: float,
    *,
    name: str = "inbox",
) -> None:
    while not stop_event.is_set():
        try:
            processed = await process_one()
        except Exception:  # a loop must survive one bad item
            get_logger(__name__).exception(
                "%s loop error", name, extra={"event": f"{name}.loop_error"}
            )
            processed = False
        if not processed:
            with suppress(TimeoutError):
                await asyncio.wait_for(stop_event.wait(), timeout=interval)


async def _drain_loops(
    loops: list[asyncio.Task[None]],
    stop_event: asyncio.Event,
    *,
    cancel: bool,
) -> None:
    stop_event.set()
    if cancel:
        for task in loops:
            if not task.done():
                task.cancel()
    if loops:
        await asyncio.gather(*loops, return_exceptions=True)


async def _run_with_background_loops(
    primary: Callable[[], Awaitable[bool]],
    *,
    background: list[asyncio.Task[None]],
    stop_event: asyncio.Event,
    poll_interval_seconds: float,
) -> None:
    """Run the primary interpreter loop and drain background loops on every exit path."""

    abnormal = False
    try:
        await _poll(primary, stop_event, poll_interval_seconds, name="interpreter")
    except BaseException:
        abnormal = True
        raise
    finally:
        await _drain_loops(background, stop_event, cancel=abnormal)


async def run() -> None:
    runtime = get_runtime_configuration(validate_profile_credentials=False)
    settings = runtime.settings
    configure_logging(service=f"{settings.service_name}-interpreter", level=settings.log_level)
    config = settings.interpretation
    if config.automatic_execution_enabled:
        assert config.evaluation_report_file is not None
        require_eligible_report(config.evaluation_report_file)
    if config.profile_id is None:
        raise ValueError("interpretation.profile_id is required for the interpreter runtime")
    primary_profile = runtime.registries.profiles.get(config.profile_id)
    fallback_ids = config.fallback_profile_ids or primary_profile.fallback_profile_ids
    resolver = ScopedSecretResolver(
        access_policy=credential_access_policy(runtime.registries.profiles.items()),
        secret_file_root=settings.secret_file_root,
    )

    interpreter: JevDecisionsInterpreter | OpenAICompatibleInterpreter
    if primary_profile.provider == "jev":
        if primary_profile.credential_reference is None:
            raise ValueError("Jev profile requires a credential reference")
        if fallback_ids:
            raise ValueError("Jev intake must not fall back to another classifier")
        canary = canary_policy_from_settings(settings)
        if canary is None:
            raise ValueError("Jev intake is not enabled")
        structurer = None
        if config.structure_profile_id is not None:
            structurer = build_profile_interpreter(
                runtime.registries,
                resolver,
                profile_id=config.structure_profile_id,
                timeout_seconds=config.provider_timeout_seconds,
            )
        interpreter = JevDecisionsInterpreter(
            credential=resolver.get(
                primary_profile.credential_reference, f"profile:{primary_profile.id}"
            ),
            profile_id=primary_profile.id,
            model=primary_profile.model,
            timeout_seconds=config.provider_timeout_seconds,
            admitted=lambda opportunity: (
                canary.admit(
                    decision_kind="intake",
                    opportunity_id=opportunity,
                ).allowed
            ),
            structurer=structurer,
            manual_project_creation=config.manual_project_creation,
        )
    else:
        interpreter = build_profile_interpreter(
            runtime.registries,
            resolver,
            profile_id=primary_profile.id,
            timeout_seconds=config.provider_timeout_seconds,
        )
    fallbacks = tuple(
        build_profile_interpreter(
            runtime.registries,
            resolver,
            profile_id=profile_id,
            timeout_seconds=config.provider_timeout_seconds,
        )
        for profile_id in fallback_ids
    )
    transcriber = None
    if config.transcription_profile_id is not None:
        transcriber = build_profile_transcriber(
            runtime.registries,
            resolver,
            profile_id=config.transcription_profile_id,
            timeout_seconds=config.transcription_timeout_seconds,
        )
    engine = create_engine(settings, resolve_database_dsn(settings))
    stop_event = asyncio.Event()

    def request_stop(signum: int, _frame: object) -> None:
        get_logger(__name__).info(
            "Interpreter stop requested",
            extra={"event": "interpreter.stop_requested", "signal": signum},
        )
        stop_event.set()

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    owner = f"{socket.gethostname()}:{os.getpid()}"
    try:
        # S-2.2b: fail closed before session factory, Bot, pipeline, or poll loop.
        await require_migration_head(engine)
        async with Bot(resolve_bot_token(settings).get_secret_value()) as bot:
            pipeline = InterpretationPipeline(
                runtime,
                create_session_factory(engine),
                interpreter=interpreter,
                fallback_interpreters=fallbacks,
                downloader=PythonTelegramClient(bot),
                transcriber=transcriber,
                owner=owner,
            )
            loops: list[asyncio.Task[None]] = []
            try:
                if settings.inbox.enabled:
                    inbox = build_inbox_worker(
                        runtime,
                        resolver,
                        create_session_factory(engine),
                        bot,
                        transcriber,
                        owner,
                    )
                    loops.append(
                        asyncio.create_task(
                            _poll(
                                inbox.process_one,
                                stop_event,
                                config.poll_interval_seconds,
                                name="inbox",
                            ),
                            name="vuzol-inbox-loop",
                        )
                    )
                if settings.assistant.enabled:
                    assistant = build_assistant_worker(
                        runtime,
                        resolver,
                        create_session_factory(engine),
                        bot,
                        transcriber,
                        owner,
                    )
                    await assistant.start_mail_watch()
                    await assistant.start_memory_review()
                    loops.append(
                        asyncio.create_task(
                            _poll(
                                assistant.process_one,
                                stop_event,
                                config.poll_interval_seconds,
                                name="assistant",
                            ),
                            name="vuzol-assistant-loop",
                        )
                    )
                if settings.monitor.enabled:
                    monitor = build_monitor_worker(
                        runtime, resolver, create_session_factory(engine), bot
                    )
                    loops.append(
                        asyncio.create_task(
                            _poll(monitor.process_one, stop_event, 60, name="monitor"),
                            name="vuzol-monitor-loop",
                        )
                    )
                await _run_with_background_loops(
                    pipeline.process_one,
                    background=loops,
                    stop_event=stop_event,
                    poll_interval_seconds=config.poll_interval_seconds,
                )
            except BaseException:
                await _drain_loops(loops, stop_event, cancel=True)
                raise
    finally:
        await engine.dispose()


def main() -> None:
    asyncio.run(run())


if __name__ == "__main__":
    main()
