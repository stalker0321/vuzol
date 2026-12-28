"""Isolated browser service for the Vuzol personal assistant.

One persistent Chromium profile, one active page. Every action returns a compact snapshot of the
page (visible text plus numbered interactive elements and, on request, a JPEG screenshot), so a
language model can drive it step by step.

``POST /action`` only reads: it refuses everything that can change state. Clicking, typing and
key presses go through ``POST /confirm`` with the fingerprint of the element the owner approved.
The element is found again by that fingerprint, never by its number: 409 means that the page or
the element changed, or that several elements match, and that nothing was done. A 5xx answer
means that the action had begun, so its outcome is unknown.

Page content is untrusted. Navigation is limited to public http(s) addresses: the host is
resolved and every private, loopback, link-local, multicast, reserved or unspecified address
is refused, before ``goto``, on every navigation request the page makes and on the address it
ends at. Playwright does not show the hops of a redirect, so all connections, the assistant's
too, go through a local proxy that connects only to the public address it has checked.

``POST /sessions`` opens an isolated session: a temporary context in a browser of its own, with
none of the assistant's cookies, limited to ``allowed_hosts`` and closed by ``DELETE`` or when
its time is up. There every redirect hop is also checked against ``allowed_hosts`` before it is
requested. A ``read`` session sends nothing but GET and HEAD and has no confirmed steps.

Playwright is imported lazily, so this module can be imported (for tests) without it.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import hmac
import ipaddress
import json
import os
import secrets
import socket
import time
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Annotated, Any, Literal
from urllib.parse import urljoin, urlsplit

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field, field_validator

if TYPE_CHECKING:
    from playwright.async_api import (
        Browser,
        BrowserContext,
        Locator,
        Page,
        Playwright,
        Request,
        Route,
        WebSocketRoute,
    )

PROFILE_DIR_ENV = "VUZOL_BROWSER_PROFILE_DIR"
TOKEN_ENV = "VUZOL_BROWSER_TOKEN"  # noqa: S105
TIMEOUT_ENV = "VUZOL_BROWSER_TIMEOUT_MS"
DEFAULT_PROFILE_DIR = "/data/profile"
DEFAULT_TIMEOUT_MS = 20_000
MAX_ELEMENTS = 40
MAX_TEXT_CHARS = 8_000
SCROLL_PIXELS = 700
MAX_SESSIONS = 2
MAX_HOSTS = 5
MAX_REDIRECTS = 10
MAX_BLOCKED = 10
CHROMIUM_ARGS = (
    "--no-sandbox",
    "--disable-dev-shm-usage",
    # WebRTC would otherwise send UDP past the proxy.
    "--force-webrtc-ip-handling-policy=disable_non_proxied_udp",
)
# An isolated session lets the assistant's step finish first, but does not wait for ever.
ASSISTANT_WAIT_SECONDS = 30.0
PROXY_HEAD_BYTES = 64 * 1024
PROXY_TIMEOUT_SECONDS = 20.0
_BLOCKED_NAMES = frozenset({"localhost", "metadata.google.internal", "metadata"})
_BLOCKED_SUFFIXES = (".local", ".localhost", ".internal")

Action = Literal[
    "open", "click", "fill", "select", "press", "scroll", "back", "screenshot", "state"
]
# Whatever is not listed here needs the owner's confirmation.
READ_ACTIONS = frozenset({"open", "scroll", "back", "screenshot", "state"})


class UrlRejected(ValueError):
    """The URL is not a public http(s) address."""


# --- SSRF guard -----------------------------------------------------------------------------


def _address_allowed(raw: str) -> bool:
    try:
        address = ipaddress.ip_address(raw.split("%", 1)[0])
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        address = address.ipv4_mapped
    return not (
        address.is_private
        or address.is_loopback
        or address.is_link_local
        or address.is_multicast
        or address.is_reserved
        or address.is_unspecified
        or not address.is_global
    )


def _host_of(url: str) -> str:
    parts = urlsplit(url)
    if parts.scheme not in {"http", "https"}:
        raise UrlRejected("only http and https URLs are allowed")
    host = (parts.hostname or "").rstrip(".").lower()
    if not host:
        raise UrlRejected("URL has no host")
    if host in _BLOCKED_NAMES or host.endswith(_BLOCKED_SUFFIXES):
        raise UrlRejected("internal host names are not allowed")
    return host


def _is_ip_literal(host: str) -> bool:
    try:
        ipaddress.ip_address(host)
    except ValueError:
        return False
    return True


def check_url_literal(url: str) -> None:
    """Scheme, host name and IP-literal checks that need no DNS (cheap, for subresources)."""
    host = _host_of(url)
    if _is_ip_literal(host) and not _address_allowed(host):
        raise UrlRejected("private or reserved address")


def check_url(url: str) -> None:
    """Refuse anything but a public http(s) URL. Blocking: resolves the host name."""
    resolve_public(_host_of(url))


def resolve_public(host: str) -> list[str]:
    """The addresses of a host, all of them public. Blocking."""
    if _is_ip_literal(host):
        if not _address_allowed(host):
            raise UrlRejected("private or reserved address")
        return [host]
    try:
        infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except OSError as error:
        raise UrlRejected("host does not resolve") from error
    addresses = list(dict.fromkeys(str(info[4][0]) for info in infos))
    if not addresses:
        raise UrlRejected("host does not resolve")
    for address in addresses:
        if not _address_allowed(address):
            raise UrlRejected("host resolves to a private or reserved address")
    return addresses


# --- API models -----------------------------------------------------------------------------


class ActionRequest(BaseModel):
    action: Action
    url: str | None = Field(default=None, max_length=2000)
    ref: int | None = Field(default=None, ge=1, le=100)
    selector: str | None = Field(default=None, max_length=300)
    value: str | None = Field(default=None, max_length=2000)
    include_screenshot: bool = False
    # An isolated session; without it the step is the assistant's own.
    session_id: str | None = Field(default=None, max_length=64)


class ElementPrint(BaseModel):
    """What an element is, apart from its number, which every snapshot assigns anew."""

    tag: str = Field(default="", max_length=20)
    role: str = Field(default="", max_length=60)
    type: str = Field(default="", max_length=60)
    name: str = Field(default="", max_length=200)
    text: str = Field(default="", max_length=200)
    placeholder: str = Field(default="", max_length=200)
    href: str = Field(default="", max_length=2000)
    # Method and address the element's form is sent to.
    form: str = Field(default="", max_length=2000)
    # SHA-256 of what is typed or chosen in that form (without a form: on the page).
    values: str = Field(default="", max_length=64)


class Expectation(BaseModel):
    """What the owner approved: the page, the element and the text to type."""

    origin: str = Field(min_length=1, max_length=300)
    page: str = Field(min_length=1, max_length=4000)
    element: ElementPrint
    value_sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")


class ConfirmRequest(ActionRequest):
    expect: Expectation | None = None


class SessionRequest(BaseModel):
    mode: Literal["read", "act"]
    allowed_hosts: list[str] = Field(min_length=1, max_length=MAX_HOSTS)
    ttl_seconds: int = Field(ge=10, le=1800)

    @field_validator("allowed_hosts")
    @classmethod
    def public_names(cls, hosts: list[str]) -> list[str]:
        for host in hosts:
            if _host_of(f"https://{host}/") != host:
                raise ValueError("allowed_hosts takes plain lower-case host names")
            check_url_literal(f"https://{host}/")
        return hosts


class SessionCreated(BaseModel):
    session_id: str


class Snapshot(BaseModel):
    url: str
    title: str
    text: str
    elements: list[dict[str, Any]]
    screenshot_b64: str | None = None
    # The address without its fragment, as an approval names it.
    page: str = ""
    # What an isolated session did not let the page do since the last snapshot.
    blocked: list[str] = Field(default_factory=list)


# Shared by the snapshot and the check before a confirmed action, so that both see an element
# the same way. Forms are read by attributes: a field named "action" shadows ``form.action``.
_DESCRIBE_JS = r"""
  const clip = (value, limit) =>
    String(value || '').replace(/\s+/g, ' ').trim().slice(0, limit);
  const query = 'a, button, input, textarea, select, [role="button"], [role="link"]';
  const visible = (el) => {
    if (el.tagName === 'INPUT' && el.type === 'hidden') return false;
    const rect = el.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) return false;
    const style = window.getComputedStyle(el);
    return style.visibility !== 'hidden' && style.display !== 'none';
  };
  const buttons = ['submit', 'button', 'reset', 'image', 'hidden'];
  const editable = (el) => el.tagName === 'TEXTAREA' || el.tagName === 'SELECT'
    || (el.tagName === 'INPUT' && !buttons.includes(el.type));
  const address = (value) => {
    try { return new URL(value || '', document.baseURI).href; } catch { return String(value); }
  };
  const fields = Array.from(document.querySelectorAll('input, textarea, select'))
    .filter(editable);
  const describe = (el) => {
    const form = el.form || el.closest('form');
    const target = (attribute) =>
      el.getAttribute('form' + attribute) || form.getAttribute(attribute);
    return {
      tag: el.tagName.toLowerCase(),
      role: clip(el.getAttribute('role'), 60),
      type: clip(el.getAttribute('type'), 60),
      name: clip(el.getAttribute('name') || el.id, 200),
      text: clip((editable(el) ? '' : el.innerText) || el.getAttribute('aria-label')
        || el.title || (editable(el) ? '' : el.value), 200),
      placeholder: clip(el.getAttribute('placeholder'), 200),
      href: el.hasAttribute('href') ? address(el.getAttribute('href')).slice(0, 2000) : '',
      form: form ? (clip(target('method') || 'get', 10).toLowerCase() + ' '
        + (target('action') ? address(target('action')) : location.href.split('#')[0])
      ).slice(0, 2000) : '',
      // Hashed by the service and never sent on: a field may hold a password.
      values: fields.filter((field) => !form || field.form === form).map((field) =>
        [field.name || field.id, field.type, field.value, Boolean(field.checked)]),
    };
  };
"""

# Numbers the interactive elements currently in view and reads the visible text. Deterministic:
# document order, at most MAX_ELEMENTS, compact strings.
SNAPSHOT_JS = (
    r"""
([maxElements, maxText]) => {
"""
    + _DESCRIBE_JS
    + r"""
  document.querySelectorAll('[data-vuzol-ref]').forEach(
    (el) => el.removeAttribute('data-vuzol-ref'));
  const elements = [];
  for (const el of document.querySelectorAll(query)) {
    if (elements.length >= maxElements) break;
    if (!visible(el)) continue;
    const rect = el.getBoundingClientRect();
    if (rect.bottom <= 0 || rect.top >= window.innerHeight) continue;
    if (rect.right <= 0 || rect.left >= window.innerWidth) continue;
    const ref = elements.length + 1;
    el.setAttribute('data-vuzol-ref', String(ref));
    const item = { ref, tag: el.tagName.toLowerCase() };
    const shown = {
      role: el.getAttribute('role'),
      type: el.getAttribute('type'),
      text: clip(el.innerText || el.getAttribute('aria-label') || el.title
        || (el.type === 'password' ? '' : el.value), 80),
      placeholder: clip(el.getAttribute('placeholder'), 80),
      href: clip(el.getAttribute('href'), 200),
      name: clip(el.getAttribute('name') || el.id, 60),
    };
    for (const [key, value] of Object.entries(shown)) {
      if (value) item[key] = value;
    }
    item.fingerprint = describe(el);
    elements.push(item);
  }
  const body = document.body ? document.body.innerText : '';
  const text = String(body || '').replace(/[ \t]+/g, ' ').replace(/\n{3,}/g, '\n\n')
    .trim().slice(0, maxText);
  return { elements, text };
}
"""
)

# Every visible element of the page, in view or not, each marked for the locator below.
CANDIDATES_JS = (
    r"""
(mark) => {
"""
    + _DESCRIBE_JS
    + r"""
  return Array.from(document.querySelectorAll(query)).filter(visible).map((el, index) => {
    el.setAttribute('data-vuzol-confirm', `${mark}-${index}`);
    return describe(el);
  });
}
"""
)


def element_print(raw: dict[str, Any]) -> ElementPrint:
    """The page's description of an element, with what is typed there reduced to a hash."""
    typed = json.dumps(raw.get("values") or [], ensure_ascii=False, separators=(",", ":"))
    return ElementPrint.model_validate({**raw, "values": sha256(typed)})


def sha256(text: str) -> str:
    # A page may hold lone surrogates, which UTF-8 cannot.
    return hashlib.sha256(text.encode("utf-8", "surrogatepass")).hexdigest()


def page_address(url: str) -> str:
    return url.split("#", 1)[0]


def page_origin(url: str) -> str:
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}".lower()


# --- Browser lifecycle ----------------------------------------------------------------------


class BrowserSession:
    """The persistent Chromium context, started on first use, and its single active page."""

    def __init__(self) -> None:
        self._launch_lock = asyncio.Lock()
        self._action_lock = asyncio.Lock()
        self._playwright: Playwright | None = None
        self._context: BrowserContext | None = None
        self._proxy: PinnedProxy | None = None
        # Cleared while a step runs, so that isolated sessions can stand back.
        self.idle = asyncio.Event()
        self.idle.set()

    @asynccontextmanager
    async def _turn(self) -> AsyncIterator[None]:
        async with self._action_lock:
            self.idle.clear()
            try:
                yield
            finally:
                self.idle.set()

    async def _check(self, url: str) -> None:
        await asyncio.to_thread(check_url, url)

    async def _goto(self, page: Page, url: str) -> None:
        await page.goto(url, wait_until="domcontentloaded", timeout=self.timeout_ms)

    @property
    def timeout_ms(self) -> int:
        try:
            return max(1_000, int(os.environ.get(TIMEOUT_ENV, DEFAULT_TIMEOUT_MS)))
        except ValueError:
            return DEFAULT_TIMEOUT_MS

    async def context(self) -> BrowserContext:
        async with self._launch_lock:
            if self._context is not None:
                return self._context
            from playwright.async_api import async_playwright

            playwright = await async_playwright().start()
            proxy = PinnedProxy()
            try:
                context = await playwright.chromium.launch_persistent_context(
                    os.environ.get(PROFILE_DIR_ENV, DEFAULT_PROFILE_DIR),
                    headless=True,
                    viewport={"width": 1280, "height": 800},
                    proxy={"server": await proxy.start()},
                    args=list(CHROMIUM_ARGS),
                )
            except BaseException:
                await proxy.close()
                await playwright.stop()
                raise
            context.set_default_timeout(self.timeout_ms)
            context.set_default_navigation_timeout(self.timeout_ms)
            await context.route("**/*", _guard_route)
            self._playwright, self._context, self._proxy = playwright, context, proxy
            return context

    async def page(self) -> Page:
        """The one active page; popups are folded back into it."""
        context = await self.context()
        pages = [page for page in context.pages if not page.is_closed()]
        if not pages:
            return await context.new_page()
        main, *extra = pages
        for popup in extra:
            with contextlib.suppress(Exception):
                await popup.wait_for_load_state("domcontentloaded", timeout=3_000)
            target = popup.url
            with contextlib.suppress(Exception):
                await popup.close()
            if target.startswith(("http://", "https://")):
                with contextlib.suppress(Exception):
                    await self._check(target)
                    await self._goto(main, target)
        return main

    async def close(self) -> None:
        async with self._launch_lock:
            context, playwright, proxy = self._context, self._playwright, self._proxy
            self._context = self._playwright = self._proxy = None
        if context is not None:
            with contextlib.suppress(Exception):
                await context.close()
        if proxy is not None:
            await proxy.close()
        if playwright is not None:
            with contextlib.suppress(Exception):
                await playwright.stop()

    async def run(self, request: ActionRequest) -> Snapshot:
        async with self._turn():
            if request.action not in READ_ACTIONS:
                raise HTTPException(403, "confirmation_required")
            await self._perform(await self.page(), request)
            return await self._result(request)

    async def confirm(self, request: ConfirmRequest) -> Snapshot:
        """Do what the owner approved, or refuse before anything happens."""
        async with self._turn():
            page = await self.page()
            target = None
            if request.action not in READ_ACTIONS:
                target = await self._approved_target(page, request)
            try:
                await self._perform(page, request, target)
                return await self._result(request)
            except (HTTPException, UrlRejected):
                if request.action in READ_ACTIONS:
                    raise
                raise HTTPException(500, "outcome_unknown: left the allowed addresses") from None
            except Exception as error:
                # A click that navigates may time out although it went through.
                raise HTTPException(500, f"outcome_unknown: {_reason(error)}") from error

    async def _approved_target(self, page: Page, request: ConfirmRequest) -> Locator:
        """The one element that is what the owner approved."""
        expect = request.expect
        if expect is None:
            raise HTTPException(422, "confirm needs expect")
        if request.action in {"press", "select"} and not request.value:
            raise HTTPException(422, f"{request.action} needs value")
        typed = sha256(request.value) if request.value is not None else None
        if typed != expect.value_sha256:
            raise HTTPException(409, "value_changed")
        url = page.url
        if page_origin(url) != expect.origin or page_address(url) != expect.page:
            raise HTTPException(409, "page_changed")
        mark = secrets.token_hex(8)
        found = await page.evaluate(CANDIDATES_JS, mark)
        matches = [index for index, raw in enumerate(found) if element_print(raw) == expect.element]
        if not matches:
            raise HTTPException(409, "element_changed")
        if len(matches) > 1:
            raise HTTPException(409, "element_ambiguous")
        target = page.locator(f'[data-vuzol-confirm="{mark}-{matches[0]}"]')
        if request.action == "click":
            try:
                # Playwright's own checks without the click: a failure here did nothing.
                await target.click(trial=True, timeout=self.timeout_ms)
            except Exception as error:
                raise HTTPException(409, f"element_not_clickable: {_reason(error)}") from error
        return target

    async def _result(self, request: ActionRequest) -> Snapshot:
        page = await self.page()
        await self._settle(page)
        try:
            await self._check(page.url)
        except UrlRejected:
            # A redirect or history step landed somewhere private: leave it.
            if page.url != "about:blank":
                await page.goto("about:blank")
                raise
        return await self._snapshot(page, request)

    async def _perform(
        self, page: Page, request: ActionRequest, target: Locator | None = None
    ) -> None:
        timeout = self.timeout_ms
        action = request.action
        if action == "open":
            if not request.url:
                raise HTTPException(422, "open needs url")
            try:
                await self._check(request.url)
            except UrlRejected as error:
                raise HTTPException(403, f"url_rejected: {error}") from error
            await self._goto(page, request.url)
        elif action == "back":
            await page.go_back(wait_until="domcontentloaded", timeout=timeout)
        elif action == "scroll":
            delta = -SCROLL_PIXELS if (request.value or "down").lower() == "up" else SCROLL_PIXELS
            await page.evaluate("(dy) => window.scrollBy(0, dy)", delta)
        elif target is not None:
            value = request.value or ""
            if action == "click":
                await target.click(timeout=timeout)
            elif action == "fill":
                await target.fill(value, timeout=timeout)
            elif action == "select":
                await target.select_option(value, timeout=timeout)
            elif action == "press":
                await target.press(value, timeout=timeout)

    async def _settle(self, page: Page) -> None:
        """Let the DOM settle without hanging on pages whose network never goes quiet."""
        with contextlib.suppress(Exception):
            await page.wait_for_load_state("domcontentloaded", timeout=3_000)
        with contextlib.suppress(Exception):
            await page.wait_for_load_state("networkidle", timeout=2_500)
        await asyncio.sleep(0.3)

    async def _snapshot(self, page: Page, request: ActionRequest) -> Snapshot:
        data = await page.evaluate(SNAPSHOT_JS, [MAX_ELEMENTS, MAX_TEXT_CHARS])
        elements = list(data["elements"])[:MAX_ELEMENTS]
        for element in elements:
            element["fingerprint"] = element_print(element["fingerprint"]).model_dump()
        shot: str | None = None
        if request.include_screenshot or request.action == "screenshot":
            image = await page.screenshot(type="jpeg", quality=75, full_page=False)
            shot = base64.b64encode(image).decode("ascii")
        return Snapshot(
            url=page.url,
            title=(await page.title())[:300],
            text=str(data["text"])[:MAX_TEXT_CHARS],
            elements=elements,
            screenshot_b64=shot,
            page=page_address(page.url),
        )


def _reason(error: Exception) -> str:
    lines = str(error).splitlines()
    return f"{type(error).__name__}: {lines[0][:300] if lines else ''}"


async def _guard_route(route: Route, request: Request) -> None:
    """Refuse non-public navigations (every frame, every redirect hop); pass the rest."""
    url = request.url
    try:
        if request.is_navigation_request():
            await asyncio.to_thread(check_url, url)
        elif url.startswith(("http://", "https://")):
            check_url_literal(url)
    except UrlRejected:
        await route.abort("blockedbyclient")
        return
    await route.continue_()


# --- Pinned connections ---------------------------------------------------------------------


class PinnedProxy:
    """A forward proxy on loopback that connects only to the public address it has checked.

    It sees what route handlers do not: redirect hops of images and scripts, and a host name
    that resolves to something else the second time.
    """

    def __init__(self) -> None:
        self._server: asyncio.Server | None = None

    async def start(self) -> str:
        self._server = await asyncio.start_server(
            self._serve, "127.0.0.1", 0, limit=PROXY_HEAD_BYTES
        )
        port = self._server.sockets[0].getsockname()[1]
        return f"http://127.0.0.1:{port}"

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            self._server = None

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        upstream: asyncio.StreamWriter | None = None
        try:
            async with asyncio.timeout(PROXY_TIMEOUT_SECONDS):
                head = await reader.readuntil(b"\r\n\r\n")
                host, port, forward = _proxy_target(head)
                addresses = await asyncio.to_thread(resolve_public, host)
                source, upstream = await _connect(addresses, port)
            if forward is None:
                writer.write(b"HTTP/1.1 200 Connection established\r\n\r\n")
            else:
                upstream.write(forward)
            await asyncio.gather(_pipe(reader, upstream), _pipe(source, writer))
        except (UrlRejected, ValueError):
            await _refuse(writer, b"403 Forbidden")
        except (OSError, TimeoutError, asyncio.IncompleteReadError, asyncio.LimitOverrunError):
            await _refuse(writer, b"502 Bad Gateway")
        finally:
            for end in (upstream, writer):
                if end is not None:
                    end.close()


def _proxy_target(head: bytes) -> tuple[str, int, bytes | None]:
    """Host, port and, for a plain http request, the head to send on."""
    first, _, headers = head.decode("latin-1").partition("\r\n")
    method, target, version = first.split(" ")
    if method == "CONNECT":
        parts = urlsplit(f"//{target}")
        return _host_of(f"https://{target}/"), parts.port or 443, None
    host, parts = _host_of(target), urlsplit(target)
    if parts.scheme != "http":
        raise UrlRejected("only plain http is forwarded")
    kept = [
        line
        for line in headers.split("\r\n")
        if line and line.split(":", 1)[0].lower() not in {"connection", "proxy-connection"}
    ]
    path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    # One request per connection: the next one may be for another host.
    lines = [f"{method} {path} {version}", *kept, "Connection: close", "", ""]
    return host, parts.port or 80, "\r\n".join(lines).encode("latin-1")


async def _connect(
    addresses: list[str], port: int
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    failure: OSError | None = None
    for address in addresses:
        try:
            return await asyncio.open_connection(address, port)
        except OSError as error:
            failure = error
    raise failure or OSError("no address")


async def _pipe(source: asyncio.StreamReader, target: asyncio.StreamWriter) -> None:
    with contextlib.suppress(OSError):
        while data := await source.read(64 * 1024):
            target.write(data)
            await target.drain()
    with contextlib.suppress(OSError, RuntimeError):
        if target.can_write_eof():
            target.write_eof()


async def _refuse(writer: asyncio.StreamWriter, status: bytes) -> None:
    with contextlib.suppress(OSError):
        writer.write(b"HTTP/1.1 " + status + b"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        await writer.drain()


# --- Isolated sessions ----------------------------------------------------------------------


class IsolatedSession(BrowserSession):
    """A temporary context without cookies, limited to the hosts it was opened for."""

    def __init__(self, request: SessionRequest, assistant: BrowserSession) -> None:
        super().__init__()
        self._mode = request.mode
        self._hosts = frozenset(request.allowed_hosts)
        self._assistant = assistant
        self._closed = False
        self._redirect: str | None = None
        self._refused: str | None = None
        self._answered = False
        self._blocked: list[str] = []

    async def start(self, browser: Browser) -> None:
        context = await browser.new_context(
            viewport={"width": 1280, "height": 800},
            accept_downloads=False,
            service_workers="block",
        )
        context.set_default_timeout(self.timeout_ms)
        context.set_default_navigation_timeout(self.timeout_ms)
        await context.route("**/*", self._route)
        # A socket is neither GET nor HEAD in effect, and no handler sees what it sends.
        await context.route_web_socket("**/*", self._refuse_socket)
        self._context = context

    async def context(self) -> BrowserContext:
        if self._context is None or self._closed:
            raise HTTPException(404, "session_not_found")
        return self._context

    async def close(self) -> None:
        self._closed = True
        if self._context is not None:
            with contextlib.suppress(Exception):
                await self._context.close()

    async def run(self, request: ActionRequest) -> Snapshot:
        await self._stand_back()
        return await super().run(request)

    async def confirm(self, request: ConfirmRequest) -> Snapshot:
        if self._mode == "read":
            raise HTTPException(403, "read_only_session")
        await self._stand_back()
        return await super().confirm(request)

    async def _stand_back(self) -> None:
        """The assistant's step goes first; it never waits for an isolated one."""
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._assistant.idle.wait(), ASSISTANT_WAIT_SECONDS)

    async def _check(self, url: str) -> None:
        if _host_of(url) not in self._hosts:
            raise UrlRejected("host is not in allowed_hosts")
        await super()._check(url)

    async def _goto(self, page: Page, url: str) -> None:
        """Open a page, taking each redirect as a navigation of its own."""
        for _ in range(MAX_REDIRECTS):
            self._redirect = self._refused = None
            self._answered = False
            try:
                await super()._goto(page, url)
            except Exception:
                # A page that came and then tried to leave for a refused address stays.
                stays = self._answered and self._refused is not None
                if self._redirect is None and not stays:
                    if self._refused is not None:
                        raise UrlRejected(self._refused) from None
                    raise
            if self._redirect is None:
                return
            url = self._redirect
        raise UrlRejected("too many redirects")

    async def _settle(self, page: Page) -> None:
        await super()._settle(page)
        target, self._redirect = self._redirect, None
        if target is not None:  # The page itself, or a sent form, went to a redirect.
            await self._goto(page, target)
            await super()._settle(page)

    async def _snapshot(self, page: Page, request: ActionRequest) -> Snapshot:
        snapshot = await super()._snapshot(page, request)
        snapshot.blocked, self._blocked = self._blocked, []
        return snapshot

    def _note(self, what: str) -> None:
        if len(self._blocked) < MAX_BLOCKED and what not in self._blocked:
            self._blocked.append(what)

    async def _refuse_socket(self, socket_route: WebSocketRoute) -> None:
        self._note(f"websocket {socket_route.url[:200]}")
        await socket_route.close()

    async def _route(self, route: Route, request: Request) -> None:
        url, navigation = request.url, request.is_navigation_request()
        try:
            if self._mode == "read" and request.method not in {"GET", "HEAD"}:
                raise UrlRejected("only GET and HEAD are allowed")
            if navigation:
                await self._check(url)
                await self._navigate(route, request)
                return
            if url.startswith(("http://", "https://")):
                await asyncio.to_thread(check_url, url)
        except UrlRejected as error:
            self._note(f"{request.method} {url[:200]}: {error}")
            if navigation and _is_main_frame(request):
                self._refused = str(error)
            # An aborted navigation leaves the page where it was, not on an error page.
            await route.abort("aborted" if navigation else "blockedbyclient")
            return
        except Exception:
            # The site did not answer, or the session was closed meanwhile.
            with contextlib.suppress(Exception):
                await route.abort("failed")
            return
        await route.continue_()

    async def _navigate(self, route: Route, request: Request) -> None:
        """Answer a navigation without following its redirect, which nobody would check."""
        response = await route.fetch(max_redirects=0, timeout=self.timeout_ms)
        location = response.headers.get("location")
        if response.status not in {301, 302, 303, 307, 308} or not location:
            if _is_main_frame(request):
                self._answered = True
            await route.fulfill(response=response)
            return
        if response.status in {307, 308} and request.method not in {"GET", "HEAD"}:
            raise UrlRejected("a redirect that sends the form again")
        target = urljoin(request.url, location)
        await self._check(target)
        if _is_main_frame(request):
            self._redirect = target
        await route.abort("aborted")


def _is_main_frame(request: Request) -> bool:
    try:
        return request.frame.parent_frame is None
    except Exception:  # A new page has no frame yet.
        return True


class IsolatedSessions:
    """At most MAX_SESSIONS temporary contexts in one browser, which lives as long as they do."""

    def __init__(self, assistant: BrowserSession) -> None:
        self._assistant = assistant
        self._lock = asyncio.Lock()
        self._live: dict[str, IsolatedSession] = {}
        self._timers: dict[str, asyncio.Task[None]] = {}
        self._playwright: Playwright | None = None
        self._browser: Browser | None = None
        self._proxy: PinnedProxy | None = None

    def get(self, session_id: str) -> IsolatedSession:
        found = self._live.get(session_id)
        if found is None:
            raise HTTPException(404, "session_not_found")
        return found

    async def open(self, request: SessionRequest) -> str:
        if len(self._live) >= MAX_SESSIONS:
            raise HTTPException(429, "session_limit")
        session_id = secrets.token_urlsafe(24)
        # Takes its place before the first await, so that two requests cannot share one.
        opened = self._live[session_id] = IsolatedSession(request, self._assistant)
        deadline = time.monotonic() + request.ttl_seconds
        try:
            async with self._lock:
                await opened.start(await self._launch())
        except BaseException:
            await self.close(session_id)
            raise
        self._timers[session_id] = asyncio.create_task(self._expire(session_id, deadline))
        return session_id

    async def close(self, session_id: str) -> bool:
        found = self._live.pop(session_id, None)
        if found is None:
            return False
        timer = self._timers.pop(session_id, None)
        if timer is not None and timer is not asyncio.current_task():
            timer.cancel()
        await found.close()
        async with self._lock:
            if not self._live:
                await self._stop()
        return True

    async def shutdown(self) -> None:
        for session_id in list(self._live):
            await self.close(session_id)

    async def _expire(self, session_id: str, deadline: float) -> None:
        await asyncio.sleep(max(0.0, deadline - time.monotonic()))
        await self.close(session_id)

    async def _launch(self) -> Browser:
        if self._browser is not None and self._browser.is_connected():
            return self._browser
        await self._stop()
        from playwright.async_api import async_playwright

        self._playwright = await async_playwright().start()
        self._proxy = PinnedProxy()
        self._browser = await self._playwright.chromium.launch(
            headless=True,
            proxy={"server": await self._proxy.start()},
            args=[
                *CHROMIUM_ARGS,
                # Requests of a shared worker reach no route handler.
                "--disable-blink-features=SharedWorker",
            ],
        )
        return self._browser

    async def _stop(self) -> None:
        browser, proxy, playwright = self._browser, self._proxy, self._playwright
        self._browser = self._proxy = self._playwright = None
        for ending in (
            browser.close if browser is not None else None,
            proxy.close if proxy is not None else None,
            playwright.stop if playwright is not None else None,
        ):
            if ending is not None:
                with contextlib.suppress(Exception):
                    await ending()


session = BrowserSession()
sessions = IsolatedSessions(session)


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    if not os.environ.get(TOKEN_ENV, "").strip():
        raise RuntimeError(f"{TOKEN_ENV} must be set to a non-empty token")
    try:
        yield
    finally:
        await sessions.shutdown()
        await session.close()


app = FastAPI(title="vuzol-browser", lifespan=lifespan, docs_url=None, redoc_url=None)


@app.get("/healthz")
async def healthz() -> dict[str, bool]:
    return {"ok": True}


def _authorize(authorization: str | None) -> None:
    token = os.environ.get(TOKEN_ENV, "").strip()
    supplied = (authorization or "").removeprefix("Bearer ").strip()
    if not token or not supplied or not hmac.compare_digest(supplied, token):
        raise HTTPException(401, "unauthorized")


async def _answer(running: Awaitable[Snapshot]) -> Snapshot:
    """Failures that reach this point happened while reading or before a confirmed action."""
    try:
        return await running
    except HTTPException:
        raise
    except UrlRejected as error:
        raise HTTPException(403, f"url_rejected: {error}") from error
    except Exception as error:
        raise HTTPException(422, _reason(error)) from error


def _session(request: ActionRequest) -> BrowserSession:
    return session if request.session_id is None else sessions.get(request.session_id)


@app.post("/action")
async def action(
    request: ActionRequest, authorization: Annotated[str | None, Header()] = None
) -> Snapshot:
    _authorize(authorization)
    return await _answer(_session(request).run(request))


@app.post("/confirm")
async def confirm(
    request: ConfirmRequest, authorization: Annotated[str | None, Header()] = None
) -> Snapshot:
    _authorize(authorization)
    return await _answer(_session(request).confirm(request))


@app.post("/sessions")
async def open_session(
    request: SessionRequest, authorization: Annotated[str | None, Header()] = None
) -> SessionCreated:
    _authorize(authorization)
    try:
        return SessionCreated(session_id=await sessions.open(request))
    except HTTPException:
        raise
    except Exception as error:
        raise HTTPException(503, _reason(error)) from error


@app.delete("/sessions/{session_id}")
async def close_session(
    session_id: str, authorization: Annotated[str | None, Header()] = None
) -> dict[str, bool]:
    _authorize(authorization)
    if not await sessions.close(session_id):
        raise HTTPException(404, "session_not_found")
    return {"closed": True}
