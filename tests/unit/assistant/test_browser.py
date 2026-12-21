"""The assistant's isolated browser: schemas, client, SSRF guard and worker integration."""

import base64
import importlib.util
import json
import sys
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from pydantic import ValidationError

from vuzol.assistant.browser import BrowserClient, BrowserError
from vuzol.assistant.ingress import _BUTTON
from vuzol.assistant.mail import Offer
from vuzol.assistant.schemas import BROWSER_TOOLS, TURN_PROMPT, BrowserAction, Turn
from vuzol.assistant.service import AssistantWorker
from vuzol.config.settings import AssistantSettings
from vuzol.storage.models import AssistantEntry, TransactionalOutbox

pytestmark = pytest.mark.anyio

SERVER_PATH = Path(__file__).resolve().parents[3] / "deploy" / "browser" / "server.py"
JPEG = b"\xff\xd8\xff\xe0fake-jpeg"


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture(scope="module")
def server() -> ModuleType:
    spec = importlib.util.spec_from_file_location("vuzol_browser_server", SERVER_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


# --- schemas and prompt -------------------------------------------------------------------


def test_browser_action_validates_bounds() -> None:
    step = BrowserAction(action="click", ref=3, label="Оформить")
    assert step.ref == 3 and step.include_screenshot is False
    for bad in (
        {"action": "teleport"},
        {"action": "click", "ref": 0},
        {"action": "click", "ref": 101},
        {"action": "open", "url": "x" * 2001},
        {"action": "click", "label": "x" * 81},
    ):
        with pytest.raises(ValidationError):
            BrowserAction.model_validate(bad)


def test_turn_carries_browser_steps_and_caps_them() -> None:
    turn = Turn.model_validate(
        {
            "reply": "ok",
            "browser": [{"action": "open", "url": "https://example.com"}],
            "browser_confirm": [{"action": "click", "ref": 2, "label": "Купить"}],
        }
    )
    assert turn.browser[0].url == "https://example.com"
    assert turn.browser_confirm[0].label == "Купить"
    assert Turn(reply="ok").browser == [] and Turn(reply="ok").browser_confirm == []
    with pytest.raises(ValidationError):
        Turn.model_validate({"reply": "ok", "browser": [{"action": "state"}] * 4})


def make_worker(
    model: Any = None,
    browser: Any = None,
    *,
    send_photo: Any = None,
    steps: int = 4,
    factory: Any = None,
) -> AssistantWorker:
    return AssistantWorker(
        factory or MagicMock(),
        AssistantSettings(browser_max_steps=steps),
        model=model or MagicMock(),
        projects=list,
        submit=AsyncMock(),
        send=AsyncMock(),
        clear_buttons=AsyncMock(),
        browser=browser,
        send_photo=send_photo,
    )


def test_prompt_mentions_the_browser_only_when_configured() -> None:
    assert "{browser}" in TURN_PROMPT
    plain = make_worker()._prompt()
    prompt = make_worker(browser=BrowserClient(base_url="http://browser"), steps=6)._prompt()
    assert "browser_confirm" not in plain and "{browser}" not in plain
    assert "browser_confirm" in prompt and "include_screenshot" in prompt
    assert "Up to 6 browser_rounds" in prompt and "browser_left" in prompt
    assert "{" not in BROWSER_TOOLS.format(rounds=1)


def test_settings_browser_fields() -> None:
    blank = AssistantSettings.model_validate(
        {"browser_socket_path": "", "browser_url": "", "browser_token_file": ""}
    )
    assert blank.browser_socket_path is None
    assert blank.browser_url is None
    assert blank.browser_token_file is None
    assert AssistantSettings().browser_max_steps == 4
    for bad in (0, 11):
        with pytest.raises(ValidationError):
            AssistantSettings(browser_max_steps=bad)


def test_button_pattern_accepts_browser_and_mail_buttons() -> None:
    hex_id = uuid.uuid4().hex
    for action in ("s", "e", "x", "m0", "m3", "b0", "b2"):
        match = _BUTTON.match(f"as:{action}:{hex_id}")
        assert match is not None and match.group(1) == action
    assert _BUTTON.match(f"as:b:{hex_id}") is None
    assert _BUTTON.match(f"as:q1:{hex_id}") is None


# --- client -------------------------------------------------------------------------------


def client_for(handler: Any, **kwargs: Any) -> BrowserClient:
    return BrowserClient(
        base_url="http://browser", transport=httpx.MockTransport(handler), **kwargs
    )


def connect_error(request: httpx.Request) -> httpx.Response:
    raise httpx.ConnectError("refused", request=request)


async def test_client_posts_the_action_with_a_bearer_token() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"url": "https://example.com/", "title": "T", "text": ""})

    client = client_for(handler, token="secret")  # noqa: S106
    result = await client.act({"action": "open", "url": "u"})
    assert result["title"] == "T"
    assert seen[0].url.path == "/action"
    assert seen[0].headers["authorization"] == "Bearer secret"
    assert json.loads(seen[0].content) == {"action": "open", "url": "u"}


def write_token(path: Path, text: str | None) -> None:
    if text is None:
        path.unlink()
    else:
        path.write_text(text)


async def test_client_reads_the_token_file_lazily(tmp_path: Path) -> None:
    token_file = tmp_path / "browser.token"
    headers: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        headers.append(request.headers.get("authorization"))
        return httpx.Response(200, json={})

    client = client_for(handler, token_file=token_file)  # the file does not exist yet
    write_token(token_file, "from-file\n")
    await client.act({"action": "state"})
    assert headers == ["Bearer from-file"]
    write_token(token_file, None)
    with pytest.raises(BrowserError, match="browser_token_unreadable"):
        await client.act({"action": "state"})


async def test_client_sends_no_auth_header_without_a_token() -> None:
    headers: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        headers.append(request.headers.get("authorization"))
        return httpx.Response(200, json={})

    await client_for(handler).act({"action": "state"})
    assert headers == [None]


async def test_client_wraps_http_and_network_errors() -> None:
    def refused(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, json={"detail": "url_rejected: private address"})

    with pytest.raises(BrowserError, match=r"browser_403: url_rejected"):
        await client_for(refused).act({"action": "open", "url": "http://10.0.0.1"})

    def opaque(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(502, text="<html>bad gateway</html>")

    with pytest.raises(BrowserError, match=r"^browser_502"):
        await client_for(opaque).act({"action": "state"})

    with pytest.raises(BrowserError, match="browser_unreachable"):
        await client_for(connect_error).act({"action": "state"})

    def slow(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=request)

    with pytest.raises(BrowserError, match="browser_timeout"):
        await client_for(slow).act({"action": "state"})

    def garbage(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="not json")

    with pytest.raises(BrowserError, match="browser_bad_response"):
        await client_for(garbage).act({"action": "state"})


async def test_client_healthz() -> None:
    assert await client_for(lambda _r: httpx.Response(200, json={"ok": True})).healthz() is True
    assert await client_for(lambda _r: httpx.Response(500)).healthz() is False
    assert await client_for(lambda _r: httpx.Response(200, json={"ok": False})).healthz() is False
    assert await client_for(connect_error).healthz() is False


def test_client_needs_somewhere_to_connect() -> None:
    with pytest.raises(ValueError, match="socket_path"):
        BrowserClient()
    assert BrowserClient(socket_path=Path("/run/browser.sock")) is not None


# --- deploy/browser/server.py SSRF guard and API ------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "http://localhost/",
        "http://localhost:8080/admin",
        "http://foo.localhost/",
        "http://printer.local/",
        "http://metadata.google.internal/computeMetadata/v1/",
        "http://127.0.0.1/",
        "http://[::1]/",
        "http://169.254.169.254/latest/meta-data/",
        "http://10.0.0.1/",
        "http://192.168.1.1/",
        "http://172.16.0.5/",
        "http://100.64.0.1/",
        "http://0.0.0.0/",
        "http://224.0.0.1/",
        "http://[::ffff:127.0.0.1]/",
        "file:///etc/passwd",
        "javascript:alert(1)",
        "data:text/html,<h1>x</h1>",
        "ftp://example.com/",
        "http:///nohost",
        "not a url",
    ],
)
def test_ssrf_guard_rejects(server: ModuleType, url: str) -> None:
    with pytest.raises(server.UrlRejected):
        server.check_url(url)


def test_ssrf_guard_accepts_public_urls(
    server: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        server.socket, "getaddrinfo", lambda *_a, **_k: [(2, 1, 6, "", ("93.184.216.34", 0))]
    )
    server.check_url("https://example.com/page?q=1")
    server.check_url("http://accounts.google.com/")
    server.check_url("https://93.184.216.34/")


def test_ssrf_guard_rejects_hosts_resolving_to_private_addresses(
    server: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    answers = [("93.184.216.34", 0), ("10.1.2.3", 0)]  # a mixed, rebinding-style answer
    monkeypatch.setattr(
        server.socket, "getaddrinfo", lambda *_a, **_k: [(2, 1, 6, "", a) for a in answers]
    )
    with pytest.raises(server.UrlRejected, match="private"):
        server.check_url("https://sneaky.example.com/")

    def unresolvable(*_a: object, **_k: object) -> list[object]:
        raise OSError("nxdomain")

    monkeypatch.setattr(server.socket, "getaddrinfo", unresolvable)
    with pytest.raises(server.UrlRejected, match="resolve"):
        server.check_url("https://does-not-exist.example/")


def test_literal_guard_needs_no_dns(server: ModuleType, monkeypatch: pytest.MonkeyPatch) -> None:
    def no_dns(*_a: object, **_k: object) -> None:
        raise AssertionError("literal checks must not resolve names")

    monkeypatch.setattr(server.socket, "getaddrinfo", no_dns)
    server.check_url_literal("https://cdn.example.com/a.js")
    with pytest.raises(server.UrlRejected):
        server.check_url_literal("http://169.254.169.254/")


async def test_server_endpoints_require_the_token(
    server: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("VUZOL_BROWSER_TOKEN", "s3cret")
    ran: list[object] = []

    async def fake_run(request: object) -> object:
        ran.append(request)
        return server.Snapshot(url="https://example.com/", title="T", text="hi", elements=[])

    monkeypatch.setattr(server.session, "run", fake_run)
    transport = httpx.ASGITransport(app=server.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        assert (await http.get("/healthz")).json() == {"ok": True}
        body = {"action": "open", "url": "https://example.com/"}
        assert (await http.post("/action", json=body)).status_code == 401
        bad = await http.post("/action", json=body, headers={"Authorization": "Bearer nope"})
        assert bad.status_code == 401
        good = await http.post("/action", json=body, headers={"Authorization": "Bearer s3cret"})
        assert good.status_code == 200 and good.json()["title"] == "T"
        invalid = await http.post(
            "/action", json={"action": "explode"}, headers={"Authorization": "Bearer s3cret"}
        )
        assert invalid.status_code == 422
    assert len(ran) == 1


async def test_server_refuses_to_start_without_a_token(
    server: ModuleType, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("VUZOL_BROWSER_TOKEN", "  ")
    with pytest.raises(RuntimeError, match="VUZOL_BROWSER_TOKEN"):
        async with server.lifespan(server.app):
            pass


async def test_server_open_rejects_private_urls_before_any_browser_starts(
    server: ModuleType,
) -> None:
    request = server.ActionRequest(action="open", url="http://169.254.169.254/")
    with pytest.raises(server.HTTPException) as caught:
        await server.BrowserSession()._perform(MagicMock(), request)
    assert caught.value.status_code == 403


# --- the worker ---------------------------------------------------------------------------


class ScriptedModel:
    """Answers with the scripted turns in order, then repeats the last one."""

    def __init__(self, *turns: Turn) -> None:
        self.turns = list(turns)
        self.contexts: list[dict[str, Any]] = []

    async def ask(self, output: Any, *, system: str, user: str, images: Any = ()) -> Turn:
        self.contexts.append(json.loads(user))
        return self.turns.pop(0) if len(self.turns) > 1 else self.turns[0]


class FakeBrowser:
    def __init__(self, *, error: str | None = None) -> None:
        self.calls: list[dict[str, Any]] = []
        self.error = error

    async def act(self, payload: dict[str, Any]) -> dict[str, Any]:
        self.calls.append(payload)
        if self.error:
            raise BrowserError(self.error)
        shot = base64.b64encode(JPEG).decode() if payload.get("include_screenshot") else None
        return {
            "url": "https://example.com/",
            "title": "Example",
            "text": "Hello",
            "elements": [{"ref": 1, "tag": "a", "text": "More"}],
            "screenshot_b64": shot,
        }


async def test_steps_feed_the_model_without_the_screenshot_and_send_it_to_the_owner() -> None:
    open_page = BrowserAction(action="open", url="https://example.com", include_screenshot=True)
    model = ScriptedModel(Turn(reply="смотрю", browser=[open_page]), Turn(reply="Готово"))
    browser = FakeBrowser()
    photo = AsyncMock(return_value=55)
    worker = make_worker(model, browser, send_photo=photo)
    context: dict[str, Any] = {"browser_left": 4}
    photos: list[bytes] = []

    turn = await worker._investigate(context, await worker._think(context), 1, photos)

    assert turn.reply == "Готово"
    assert browser.calls == [
        {"action": "open", "url": "https://example.com", "include_screenshot": True}
    ]
    assert context["browser"][0]["title"] == "Example"
    assert context["browser"][0]["screenshot"] == "sent to the owner"
    assert "screenshot_b64" not in json.dumps(context)
    assert base64.b64encode(JPEG).decode() not in json.dumps(model.contexts)
    assert model.contexts[-1]["browser_left"] == 3
    assert photos == [JPEG]

    entry: Any = SimpleNamespace(chat_id=-100, message_thread_id=7, telegram_message_id=42)
    await worker._show_photos(entry, photos)
    photo.assert_awaited_once_with(chat_id=-100, thread_id=7, photo=JPEG, caption=None, reply_to=42)


async def test_missing_photo_sender_and_failed_sends_do_not_break_the_answer() -> None:
    entry: Any = SimpleNamespace(chat_id=1, message_thread_id=2, telegram_message_id=3)
    await make_worker()._show_photos(entry, [JPEG])
    failing = AsyncMock(side_effect=RuntimeError("telegram down"))
    await make_worker(send_photo=failing)._show_photos(entry, [JPEG])
    failing.assert_awaited_once()


async def test_browser_rounds_are_bounded_by_max_steps() -> None:
    again = Turn(reply="ещё", browser=[BrowserAction(action="scroll", value="down")])
    model = ScriptedModel(again)  # always asks for more
    browser = FakeBrowser()
    worker = make_worker(model, browser, steps=2)
    context: dict[str, Any] = {"browser_left": 2}

    turn = await worker._investigate(context, await worker._think(context), 1, [])

    assert len(browser.calls) == 2
    assert len(model.contexts) == 3  # the first think plus one after each round
    assert model.contexts[-1]["browser_left"] == 0
    assert turn.browser  # still asking: the caller answers with what it has


async def test_browser_errors_reach_the_model_and_later_steps_are_skipped() -> None:
    steps = [BrowserAction(action="open", url="http://10.0.0.1"), BrowserAction(action="state")]
    model = ScriptedModel(Turn(reply="x", browser=steps), Turn(reply="Не вышло"))  # noqa: RUF001
    browser = FakeBrowser(error="browser_403: url_rejected")
    worker = make_worker(model, browser)
    context: dict[str, Any] = {"browser_left": 4}

    await worker._investigate(context, await worker._think(context), 1, [])

    assert len(browser.calls) == 1
    assert context["browser"] == [{"action": "open", "error": "browser_403: url_rejected"}]


async def test_browser_steps_are_ignored_without_a_browser() -> None:
    model = ScriptedModel(Turn(reply="x", browser=[BrowserAction(action="state")]))
    worker = make_worker(model)
    context: dict[str, Any] = {}

    turn = await worker._investigate(context, await worker._think(context), 1, [])

    assert "browser" not in context
    assert len(model.contexts) == 1
    assert turn.reply == "x"


def mock_factory(entry: object) -> tuple[MagicMock, list[object]]:
    added: list[object] = []
    session = MagicMock()
    session.get = AsyncMock(return_value=entry)
    session.scalar = AsyncMock(return_value=None)
    session.add = added.append
    session.flush = AsyncMock()

    @asynccontextmanager
    async def begin():
        yield session

    factory = MagicMock()
    factory.begin = begin
    return factory, added


async def test_browser_confirm_becomes_buttons_stored_in_offers() -> None:
    factory, added = mock_factory(None)
    worker = make_worker(browser=FakeBrowser(), factory=factory)
    entry: Any = SimpleNamespace(
        id=uuid.uuid4(), chat_id=-100, message_thread_id=7, telegram_message_id=42
    )
    turn = Turn(
        reply="Оформить заказ?",
        browser_confirm=[
            BrowserAction(action="click", ref=5, label="Оформить заказ"),
            BrowserAction(action="click", selector="#pay"),
        ],
    )

    await worker._answer(entry, turn.reply, [], {}, None, turn=turn, owner=1)

    answer = next(o for o in added if isinstance(o, AssistantEntry))
    outbox = next(o for o in added if isinstance(o, TransactionalOutbox))
    assert answer.offers is not None
    assert [o["kind"] for o in answer.offers] == ["browser", "browser"]
    assert answer.offers[0]["state"] == "open"
    assert answer.offers[0]["browser"]["ref"] == 5
    buttons = outbox.payload["buttons"]
    assert buttons[0] == [["🌐 Оформить заказ", f"as:b0:{answer.id.hex}"]]
    assert buttons[1][0][1] == f"as:b1:{answer.id.hex}"
    assert buttons[-1] == [["🙅 Не надо", f"as:x:{answer.id.hex}"]]  # noqa: RUF001
    assert all(_BUTTON.match(button[0][1]) for button in buttons)
    assert outbox.payload["rich_html"] is None


async def test_browser_confirm_is_dropped_when_no_browser_is_configured() -> None:
    factory, added = mock_factory(None)
    worker = make_worker(factory=factory)
    entry: Any = SimpleNamespace(
        id=uuid.uuid4(), chat_id=1, message_thread_id=2, telegram_message_id=3
    )
    turn = Turn(reply="ok", browser_confirm=[BrowserAction(action="click", ref=1)])

    await worker._answer(entry, turn.reply, [], {}, None, turn=turn, owner=1)

    answer = next(o for o in added if isinstance(o, AssistantEntry))
    outbox = next(o for o in added if isinstance(o, TransactionalOutbox))
    assert answer.offers is None
    assert outbox.payload["buttons"] == []


def pending_entry(step: BrowserAction) -> Any:
    offer = Offer(kind="browser", text="click #5", label="Оформить", browser=step)
    return SimpleNamespace(
        id=uuid.uuid4(),
        chat_id=-100,
        message_thread_id=7,
        telegram_message_id=None,
        offers=[{**offer.model_dump(mode="json"), "state": "open"}],
    )


async def test_confirmed_button_runs_the_action_once_and_sends_the_screenshot() -> None:
    entry = pending_entry(
        BrowserAction(action="click", ref=5, label="Оформить", include_screenshot=True)
    )
    factory, _added = mock_factory(entry)
    browser = FakeBrowser()
    photo = AsyncMock(return_value=1)
    worker = make_worker(browser=browser, send_photo=photo, factory=factory)
    say = AsyncMock()
    worker._say = say  # type: ignore[method-assign]
    payload = {"action": "b0", "entry_id": str(entry.id), "user_id": 1}

    await worker._button(payload)

    assert browser.calls == [{"action": "click", "ref": 5, "include_screenshot": True}]
    assert entry.offers[0]["state"] == "done"
    assert "Оформить" in say.await_args_list[-1].args[2]
    photo.assert_awaited_once()
    assert photo.await_args_list[0].kwargs["photo"] == JPEG
    assert photo.await_args_list[0].kwargs["chat_id"] == -100

    # A second tap (or a retried button) finds it taken and does not click again.
    await worker._button(payload)
    assert len(browser.calls) == 1
    assert say.await_args_list[-1].args[2] == "Это уже сделано."


async def test_failed_browser_button_can_be_tapped_again() -> None:
    entry = pending_entry(BrowserAction(action="click", ref=5))
    factory, _added = mock_factory(entry)
    worker = make_worker(browser=FakeBrowser(error="browser_422: TimeoutError"), factory=factory)
    say = AsyncMock()
    worker._say = say  # type: ignore[method-assign]

    await worker._button({"action": "b0", "entry_id": str(entry.id), "user_id": 1})

    assert entry.offers[0]["state"] == "open"
    assert "browser_422" in say.await_args_list[-1].args[2]


async def test_browser_button_without_a_browser_changes_nothing() -> None:
    entry = pending_entry(BrowserAction(action="click", ref=5))
    factory, _added = mock_factory(entry)
    worker = make_worker(factory=factory)
    say = AsyncMock()
    worker._say = say  # type: ignore[method-assign]

    await worker._button({"action": "b0", "entry_id": str(entry.id), "user_id": 1})

    assert entry.offers[0]["state"] == "open"
    assert "не подключён" in say.await_args_list[-1].args[2]
