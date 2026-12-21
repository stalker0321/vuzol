"""Isolated browser service for the Vuzol personal assistant.

One persistent Chromium profile, one active page, one ``POST /action`` endpoint. Every action
returns a compact snapshot of the page (visible text plus numbered interactive elements and,
on request, a JPEG screenshot), so a language model can drive it step by step.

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
import hmac
import ipaddress
import os
import socket
from collections.abc import AsyncIterator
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


class Snapshot(BaseModel):
    url: str
    title: str
    text: str
    elements: list[dict[str, Any]]
    screenshot_b64: str | None = None


# Numbers the interactive elements currently in view and reads the visible text. Deterministic:
# document order, at most MAX_ELEMENTS, compact strings.
SNAPSHOT_JS = r"""
([maxElements, maxText]) => {
  document.querySelectorAll('[data-vuzol-ref]').forEach(
    (el) => el.removeAttribute('data-vuzol-ref'));
  const clip = (value, limit) =>
    String(value || '').replace(/\s+/g, ' ').trim().slice(0, limit);
  const query = 'a, button, input, textarea, select, [role="button"], [role="link"]';
  const elements = [];
  for (const el of document.querySelectorAll(query)) {
    if (elements.length >= maxElements) break;
    if (el.tagName === 'INPUT' && el.type === 'hidden') continue;
    const rect = el.getBoundingClientRect();
    if (rect.width <= 0 || rect.height <= 0) continue;
    if (rect.bottom <= 0 || rect.top >= window.innerHeight) continue;
    if (rect.right <= 0 || rect.left >= window.innerWidth) continue;
    const style = window.getComputedStyle(el);
    if (style.visibility === 'hidden' || style.display === 'none') continue;
    const ref = elements.length + 1;
    el.setAttribute('data-vuzol-ref', String(ref));
    const item = { ref, tag: el.tagName.toLowerCase() };
    const fields = {
      role: el.getAttribute('role'),
      type: el.getAttribute('type'),
      text: clip(el.innerText || el.getAttribute('aria-label') || el.title || el.value, 80),
      placeholder: clip(el.getAttribute('placeholder'), 80),
      href: clip(el.getAttribute('href'), 200),
      name: clip(el.getAttribute('name') || el.id, 60),
    };
    for (const [key, value] of Object.entries(fields)) {
      if (value) item[key] = value;
    }
    elements.push(item);
  }
  const body = document.body ? document.body.innerText : '';
  const text = String(body || '').replace(/[ \t]+/g, ' ').replace(/\n{3,}/g, '\n\n')
    .trim().slice(0, maxText);
  return { elements, text };
}
"""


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
            page = await self.page()
            await self._perform(page, request)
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

    async def _perform(self, page: Page, request: ActionRequest) -> None:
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
        elif action == "press":
            if not request.value:
                raise HTTPException(422, "press needs value (a key name)")
            if request.ref is not None or request.selector:
                await _target(page, request).press(request.value, timeout=timeout)
            else:
                await page.keyboard.press(request.value)
        elif action == "click":
            await _target(page, request).click(timeout=timeout)
        elif action == "fill":
            await _target(page, request).fill(request.value or "", timeout=timeout)
        elif action == "select":
            if request.value is None:
                raise HTTPException(422, "select needs value")
            await _target(page, request).select_option(request.value, timeout=timeout)

    async def _settle(self, page: Page) -> None:
        """Let the DOM settle without hanging on pages whose network never goes quiet."""
        with contextlib.suppress(Exception):
            await page.wait_for_load_state("domcontentloaded", timeout=3_000)
        with contextlib.suppress(Exception):
            await page.wait_for_load_state("networkidle", timeout=2_500)
        await asyncio.sleep(0.3)

    async def _snapshot(self, page: Page, request: ActionRequest) -> Snapshot:
        data = await page.evaluate(SNAPSHOT_JS, [MAX_ELEMENTS, MAX_TEXT_CHARS])
        shot: str | None = None
        if request.include_screenshot or request.action == "screenshot":
            image = await page.screenshot(type="jpeg", quality=75, full_page=False)
            shot = base64.b64encode(image).decode("ascii")
        return Snapshot(
            url=page.url,
            title=(await page.title())[:300],
            text=str(data["text"])[:MAX_TEXT_CHARS],
            elements=list(data["elements"])[:MAX_ELEMENTS],
            screenshot_b64=shot,
        )


def _target(page: Page, request: ActionRequest) -> Locator:
    if request.ref is not None:
        return page.locator(f'[data-vuzol-ref="{request.ref}"]').first
    if request.selector:
        return page.locator(request.selector).first
    raise HTTPException(422, "this action needs ref or selector")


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


@app.post("/action")
async def action(
    request: ActionRequest, authorization: Annotated[str | None, Header()] = None
) -> Snapshot:
    token = os.environ.get(TOKEN_ENV, "").strip()
    supplied = (authorization or "").removeprefix("Bearer ").strip()
    if not token or not supplied or not hmac.compare_digest(supplied, token):
        raise HTTPException(401, "unauthorized")
    try:
        return await session.run(request)
    except HTTPException:
        raise
    except UrlRejected as error:
        raise HTTPException(403, f"url_rejected: {error}") from error
    except Exception as error:
        lines = str(error).splitlines()
        raise HTTPException(
            422, f"{type(error).__name__}: {lines[0][:300] if lines else ''}"
        ) from error
