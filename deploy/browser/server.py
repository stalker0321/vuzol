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
is refused, before ``goto`` and again on every navigation request the page makes (redirects
included).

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
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Annotated, Any, Literal
from urllib.parse import urlsplit

from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

if TYPE_CHECKING:
    from playwright.async_api import (
        BrowserContext,
        Locator,
        Page,
        Playwright,
        Request,
        Route,
    )

PROFILE_DIR_ENV = "VUZOL_BROWSER_PROFILE_DIR"
TOKEN_ENV = "VUZOL_BROWSER_TOKEN"  # noqa: S105
TIMEOUT_ENV = "VUZOL_BROWSER_TIMEOUT_MS"
DEFAULT_PROFILE_DIR = "/data/profile"
DEFAULT_TIMEOUT_MS = 20_000
MAX_ELEMENTS = 40
MAX_TEXT_CHARS = 8_000
SCROLL_PIXELS = 700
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
    host = _host_of(url)
    if _is_ip_literal(host):
        if not _address_allowed(host):
            raise UrlRejected("private or reserved address")
        return
    try:
        infos = socket.getaddrinfo(host, None, type=socket.SOCK_STREAM)
    except OSError as error:
        raise UrlRejected("host does not resolve") from error
    addresses = {str(info[4][0]) for info in infos}
    if not addresses:
        raise UrlRejected("host does not resolve")
    for address in addresses:
        if not _address_allowed(address):
            raise UrlRejected("host resolves to a private or reserved address")


# --- API models -----------------------------------------------------------------------------


class ActionRequest(BaseModel):
    action: Action
    url: str | None = Field(default=None, max_length=2000)
    ref: int | None = Field(default=None, ge=1, le=100)
    selector: str | None = Field(default=None, max_length=300)
    value: str | None = Field(default=None, max_length=2000)
    include_screenshot: bool = False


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


class Snapshot(BaseModel):
    url: str
    title: str
    text: str
    elements: list[dict[str, Any]]
    screenshot_b64: str | None = None
    # The address without its fragment, as an approval names it.
    page: str = ""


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
            try:
                context = await playwright.chromium.launch_persistent_context(
                    os.environ.get(PROFILE_DIR_ENV, DEFAULT_PROFILE_DIR),
                    headless=True,
                    viewport={"width": 1280, "height": 800},
                    args=["--no-sandbox", "--disable-dev-shm-usage"],
                )
            except BaseException:
                await playwright.stop()
                raise
            context.set_default_timeout(self.timeout_ms)
            context.set_default_navigation_timeout(self.timeout_ms)
            await context.route("**/*", _guard_route)
            self._playwright, self._context = playwright, context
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
                    await asyncio.to_thread(check_url, target)
                    await main.goto(target, wait_until="domcontentloaded")
        return main

    async def close(self) -> None:
        async with self._launch_lock:
            context, playwright = self._context, self._playwright
            self._context = self._playwright = None
        if context is not None:
            with contextlib.suppress(Exception):
                await context.close()
        if playwright is not None:
            with contextlib.suppress(Exception):
                await playwright.stop()

    async def run(self, request: ActionRequest) -> Snapshot:
        async with self._action_lock:
            if request.action not in READ_ACTIONS:
                raise HTTPException(403, "confirmation_required")
            await self._perform(await self.page(), request)
            return await self._result(request)

    async def confirm(self, request: ConfirmRequest) -> Snapshot:
        """Do what the owner approved, or refuse before anything happens."""
        async with self._action_lock:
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
            await asyncio.to_thread(check_url, page.url)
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
                await asyncio.to_thread(check_url, request.url)
            except UrlRejected as error:
                raise HTTPException(403, f"url_rejected: {error}") from error
            await page.goto(request.url, wait_until="domcontentloaded", timeout=timeout)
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


session = BrowserSession()


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
    if not os.environ.get(TOKEN_ENV, "").strip():
        raise RuntimeError(f"{TOKEN_ENV} must be set to a non-empty token")
    try:
        yield
    finally:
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


@app.post("/action")
async def action(
    request: ActionRequest, authorization: Annotated[str | None, Header()] = None
) -> Snapshot:
    _authorize(authorization)
    return await _answer(session.run(request))


@app.post("/confirm")
async def confirm(
    request: ConfirmRequest, authorization: Annotated[str | None, Header()] = None
) -> Snapshot:
    _authorize(authorization)
    return await _answer(session.confirm(request))
