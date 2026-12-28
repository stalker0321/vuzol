"""Isolated sessions of deploy/browser/server.py: a real Chromium against a real local site.

Playwright is a dependency of the browser image, not of this project; without it these are skipped.
Requests go over the network, because a mocked route never shows a redirect hop.
"""

import asyncio
import contextlib
import importlib.util
import sys
from pathlib import Path

import httpx
import pytest

from vuzol.assistant.browser import BrowserClient, BrowserRefused, take_page

pytest.importorskip("playwright.async_api")
pytestmark = pytest.mark.anyio

SERVER_PATH = Path(__file__).resolve().parents[3] / "deploy" / "browser" / "server.py"
PUBLIC = frozenset({"docs.example", "cdn.example", "evil.example"})
POSTS = """
fetch('/fetch-post', {method: 'POST', body: 'x'}).catch(() => 0);
navigator.sendBeacon('/beacon', 'x');
const code = new Blob([
  `fetch('${location.origin}/worker-post', {method: 'POST', body: 'x'}).catch(() => 0)`]);
new Worker(URL.createObjectURL(code));
try { new SharedWorker(URL.createObjectURL(code)); } catch { document.title = 'no shared'; }
new WebSocket(`ws://${location.host}/socket`);
document.querySelector('form').submit();
"""


class Site:
    """Answers for every host name; ``hits`` is what really reached it."""

    def __init__(self):
        self.hits = []
        self.port = 0

    def url(self, path="/", host="docs.example"):
        return f"http://{host}:{self.port}{path}"

    async def serve(self, reader, writer):
        with contextlib.suppress(OSError, asyncio.IncompleteReadError):
            head = (await reader.readuntil(b"\r\n\r\n")).decode()
            method, path, _ = head.split("\r\n")[0].split(" ")
            host = head.lower().split("host: ")[1].split(":")[0]
            cookie = "cookie: " in head.lower()
            self.hits.append((method, host, path, cookie))
            writer.write(self.answer(method, path))
            await writer.drain()
        writer.close()

    def answer(self, method, path):
        moved = {
            "/hop": self.url("/hop2"),
            "/hop2": self.url("/landed"),
            "/to-evil": self.url("/stolen", "evil.example"),
            "/to-private": self.url("/admin", "private.example"),
            "/to-loopback": f"http://127.0.0.1:{self.port}/admin",
            "/image-to-private": self.url("/image-admin", "private.example"),
            "/loop": self.url("/loop"),
        }.get(path)
        if method == "POST":
            moved = self.url("/sent")
        if moved:
            status, extra, body = "302 Found", f"Location: {moved}\r\n", ""
        else:
            status, extra = "200 OK", ""
            body = {
                "/posts": f"<form method=post action=/form-post></form><script>{POSTS}</script>",
                "/leaves": f"<h1>Stays</h1><script>location.href='{self.url('/to-evil')}'</script>",
                "/images": "<h1>Images</h1><img src=/image-to-private>"
                f"<img src='{self.url('/logo', 'cdn.example')}'>",
                "/form": "<form method=post action=/form-post><button>Send</button></form>",
            }.get(path, f"<h1>Page {path}</h1><a href=/next>Next</a>")
        head = f"HTTP/1.1 {status}\r\nContent-Type: text/html\r\n{extra}"
        return f"{head}Content-Length: {len(body)}\r\nConnection: close\r\n\r\n{body}".encode()

    def reached(self, *paths):
        return [hit for hit in self.hits if hit[2] in paths]


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def browser(monkeypatch, tmp_path):
    spec = importlib.util.spec_from_file_location("vuzol_browser_server_sessions", SERVER_PATH)
    server = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, spec.name, server)
    spec.loader.exec_module(server)
    monkeypatch.setenv("VUZOL_BROWSER_TOKEN", "t")
    monkeypatch.setenv("VUZOL_BROWSER_PROFILE_DIR", str(tmp_path))
    monkeypatch.setenv("VUZOL_BROWSER_TIMEOUT_MS", "4000")
    real = server.resolve_public

    def resolve(host):
        # The test site is "public" under these names; every other rule stays the real one.
        if host in PUBLIC:
            return ["127.0.0.1"]
        if host == "private.example":
            raise server.UrlRejected("host resolves to a private or reserved address")
        return real(host)

    monkeypatch.setattr(server, "resolve_public", resolve)
    site = Site()
    listener = await asyncio.start_server(site.serve, "127.0.0.1", 0)
    site.port = listener.sockets[0].getsockname()[1]
    client = BrowserClient(
        base_url="http://browser",
        token="t",  # noqa: S106
        transport=httpx.ASGITransport(app=server.app),
    )
    try:
        await client.close_session(await client.open_session(["docs.example"], ttl_seconds=60))
    except Exception as error:
        listener.close()
        pytest.skip(f"Chromium does not start here: {error}")
    try:
        yield server, client, site
    finally:
        await server.sessions.shutdown()
        await server.session.close()
        listener.close()


async def opened(client, **kwargs):
    return await client.open_session(["docs.example"], ttl_seconds=60, **kwargs)


async def go(client, session_id, url):
    return await client.act({"action": "open", "url": url, "session_id": session_id})


async def test_a_read_session_has_none_of_the_assistants_cookies(browser):
    server, client, site = browser
    context = await server.session.context()
    await context.add_cookies([{"name": "login", "value": "s3cret", "url": site.url()}])
    await client.act({"action": "open", "url": site.url("/mine")})
    assert site.reached("/mine") == [("GET", "docs.example", "/mine", True)]

    first = await opened(client)
    result = await go(client, first, site.url("/a"))
    assert "Page /a" in result["text"]
    assert site.reached("/a") == [("GET", "docs.example", "/a", False)]
    page = await server.sessions.get(first).page()
    assert await page.evaluate("document.cookie") == ""
    await page.evaluate("document.cookie = 'mine=1'")
    second = await opened(client)
    await go(client, second, site.url("/b"))
    assert site.reached("/b") == [("GET", "docs.example", "/b", False)]
    # The assistant is still where it was.
    assert "Page /mine" in (await client.act({"action": "state"}))["text"]


async def test_the_assistants_profile_never_follows_a_redirect_to_a_private_address(browser):
    _server, client, site = browser
    for path in ("/to-private", "/to-loopback"):
        with pytest.raises(BrowserRefused, match="browser_403: url_rejected"):
            await client.act({"action": "open", "url": site.url(path)})
        assert site.reached(path)
        assert (await client.act({"action": "state"}))["url"] == "about:blank"
    await client.act({"action": "open", "url": site.url("/images")})
    assert site.reached("/logo") and site.reached("/image-to-private")
    assert not site.reached("/admin", "/image-admin")


async def test_the_assistants_profile_still_posts_follows_public_redirects_and_stays_logged_in(
    browser,
):
    server, client, site = browser
    result = await client.act({"action": "open", "url": site.url("/to-evil")})
    # Another public host is fine here: only isolated sessions have allowed_hosts.
    assert result["url"] == site.url("/stolen", "evil.example")
    page = take_page(await client.act({"action": "open", "url": site.url("/form")}))
    live = await server.session.page()
    await live.evaluate("document.cookie = 'login=1; max-age=3600'")
    result = await client.confirm({"action": "click"}, page.target(1, None))
    assert result["url"] == site.url("/sent")
    assert site.reached("/form-post", "/sent") == [
        ("POST", "docs.example", "/form-post", True),
        ("GET", "docs.example", "/sent", True),
    ]
    await server.session.close()
    await client.act({"action": "open", "url": site.url("/again")})
    assert site.reached("/again") == [("GET", "docs.example", "/again", True)]


async def test_a_read_session_sends_nothing_but_get_and_head(browser):
    _server, client, site = browser
    session_id = await opened(client)
    result = await go(client, session_id, site.url("/posts"))
    await asyncio.sleep(1)
    assert {hit[0] for hit in site.hits} == {"GET"}
    assert not site.reached("/socket")
    assert any(line.startswith("POST") and "/fetch-post" in line for line in result["blocked"])
    page = take_page(result)
    for step in ({"action": "click", "ref": 1}, {"action": "press", "value": "Enter"}):
        with pytest.raises(BrowserRefused, match="confirmation_required"):
            await client.act({**step, "session_id": session_id})
        with pytest.raises(BrowserRefused, match="read_only_session"):
            await client.confirm({**step, "session_id": session_id}, None)
    assert page is not None


async def test_every_hop_must_be_public_and_allowed(browser):
    _server, client, site = browser
    session_id = await opened(client)
    for url, reason in (
        (site.url("/x", "evil.example"), "allowed_hosts"),
        (f"http://127.0.0.1:{site.port}/x", "allowed_hosts"),
        ("file:///etc/passwd", "only http"),
        (site.url("/to-evil"), "allowed_hosts"),
        (site.url("/to-private"), "allowed_hosts"),
        (site.url("/to-loopback"), "allowed_hosts"),
        (site.url("/loop"), "too many redirects"),
    ):
        with pytest.raises(BrowserRefused, match=f"browser_403: url_rejected: .*{reason}"):
            await go(client, session_id, url)
    assert not site.reached("/x", "/stolen", "/admin")
    result = await go(client, session_id, site.url("/hop"))
    assert result["url"] == site.url("/landed") and "Page /landed" in result["text"]
    # A page that leaves by itself gets nowhere either.
    result = await go(client, session_id, site.url("/leaves"))
    assert not site.reached("/stolen")
    assert result["url"] == site.url("/leaves") and "evil.example" not in result["text"]


async def test_an_allowed_name_that_is_private_is_refused(browser):
    _server, client, site = browser
    session_id = await client.open_session(["docs.example", "private.example"], ttl_seconds=60)
    for path, host in (("/admin", "private.example"), ("/to-private", "docs.example")):
        with pytest.raises(BrowserRefused, match="private or reserved"):
            await go(client, session_id, site.url(path, host))
    # An image may come from another public host, but not from a private one it redirects to.
    await go(client, session_id, site.url("/images"))
    assert site.reached("/logo") and site.reached("/image-to-private")
    assert not site.reached("/admin", "/image-admin")
    for hosts in (["127.0.0.1"], ["localhost"], ["x.internal"], ["a.example/path"], []):
        with pytest.raises(BrowserRefused, match="browser_422"):
            await client.open_session(hosts, ttl_seconds=60)


async def test_the_cap_and_the_cleanup(browser):
    server, client, site = browser
    opening = [opened(client) for _ in range(3)]
    results = await asyncio.gather(*opening, return_exceptions=True)
    ids = [result for result in results if isinstance(result, str)]
    assert len(ids) == 2
    assert any("browser_429: session_limit" in str(result) for result in results)
    context = await server.sessions.get(ids[0]).context()
    await go(client, ids[0], site.url())
    await client.close_session(ids[0])
    assert context.pages == []
    with pytest.raises(BrowserRefused, match="session_not_found"):
        await client.act({"action": "state", "session_id": ids[0]})
    with pytest.raises(BrowserRefused, match="session_not_found"):
        await client.close_session(ids[0])
    third = await opened(client)
    for session_id in (ids[1], third):
        await client.close_session(session_id)
    # Nothing is left running after the last one.
    assert server.sessions._browser is None and server.sessions._timers == {}


async def test_an_abandoned_session_expires(browser, monkeypatch):
    server, client, _site = browser
    request = server.SessionRequest.model_construct(
        mode="read", allowed_hosts=["docs.example"], ttl_seconds=1
    )
    session_id = await server.sessions.open(request)
    await asyncio.sleep(2)
    with pytest.raises(BrowserRefused, match="session_not_found"):
        await client.act({"action": "state", "session_id": session_id})
    assert server.sessions._live == {}


async def test_the_assistant_goes_first(browser):
    server, client, site = browser
    session_id = await opened(client)
    server.session.idle.clear()
    waiting = asyncio.create_task(go(client, session_id, site.url("/later")))
    await asyncio.sleep(0.5)
    assert not site.reached("/later")
    server.session.idle.set()
    await waiting
    assert site.reached("/later")


async def test_an_act_session_sends_only_the_approved_form(browser):
    _server, client, site = browser
    session_id = await opened(client, mode="act")
    result = await go(client, session_id, site.url("/form"))
    page = take_page(result)
    step = {"action": "click", "session_id": session_id}
    with pytest.raises(BrowserRefused, match="confirmation_required"):
        await client.act(step)
    result = await client.confirm(step, page.target(1, None))
    assert site.reached("/form-post", "/sent") == [
        ("POST", "docs.example", "/form-post", False),
        ("GET", "docs.example", "/sent", False),
    ]
    assert result["url"] == site.url("/sent")
