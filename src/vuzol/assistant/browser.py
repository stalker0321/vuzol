"""Client of the isolated Playwright browser service (deploy/browser).

The service runs on another host; its port is forwarded to a unix socket by an SSH tunnel
(deploy/production/systemd/vuzol-browser-tunnel@.service), or reached by URL. Pages are
untrusted data: this client only moves JSON and never interprets what a page says.

Reading goes through ``act``. A step the owner approved goes through ``confirm``, with a
fingerprint of the page and the element instead of the element's number, which the next
snapshot gives to something else. An older service has no such endpoint and refuses.

``open_session`` gives a temporary context without the assistant's cookies. Steps name it with
``session_id``; without one a step runs on the assistant's own profile.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, Field, ValidationError

_LOCAL_BASE = "http://browser"


class BrowserError(Exception):
    """The browser service was unreachable, refused the action or failed it."""


class BrowserRefused(BrowserError):
    """The service answered that it did not do what was confirmed."""


class BrowserOutcomeUnknown(BrowserError):
    """The request was sent, but nothing proves whether it was carried out."""


class ElementPrint(BaseModel):
    """What the service says an element is; the same fields as in deploy/browser/server.py."""

    tag: str = ""
    role: str = ""
    type: str = ""
    name: str = ""
    text: str = ""
    placeholder: str = ""
    href: str = ""
    form: str = ""
    values: str = ""


class BrowserTarget(BaseModel):
    """What a confirmation is about, as the service saw it when the owner was asked."""

    origin: str = Field(min_length=1, max_length=300)
    page: str = Field(min_length=1, max_length=4000)
    element: ElementPrint
    value_sha256: str | None = None


class BrowserPage(BaseModel):
    """The last snapshot of a turn, kept for the steps that wait for the owner."""

    page: str = Field(min_length=1, max_length=4000)
    elements: dict[int, ElementPrint]

    def target(self, ref: int | None, value: str | None) -> BrowserTarget | None:
        element = self.elements.get(ref) if ref is not None else None
        if element is None:
            return None
        return BrowserTarget(
            origin=_origin(self.page),
            page=self.page,
            element=element,
            value_sha256=(
                hashlib.sha256(value.encode("utf-8", "surrogatepass")).hexdigest()
                if value is not None
                else None
            ),
        )

    def refreshed(self, target: BrowserTarget) -> BrowserTarget:
        """The target after another confirmed step filled in the form it belongs to.

        Only the typed values may differ; anything else keeps the old fingerprint, which the
        service then refuses.
        """
        same = [
            element
            for element in self.elements.values()
            if element.model_copy(update={"values": target.element.values}) == target.element
        ]
        if self.page != target.page or len(same) != 1:
            return target
        return target.model_copy(update={"element": same[0]})


def take_page(result: dict[str, Any]) -> BrowserPage | None:
    """Take the fingerprints out of a snapshot: they are not for the model.

    None from a service too old to give them, or for a page that cannot be named.
    """
    page = result.pop("page", None)
    # What an isolated session blocked; its caller has read it by now.
    result.pop("blocked", None)
    elements = result.get("elements")
    prints = {
        element.get("ref"): element.pop("fingerprint")
        for element in (elements if isinstance(elements, list) else [])
        if isinstance(element, dict) and "fingerprint" in element
    }
    try:
        return BrowserPage.model_validate({"page": page, "elements": prints})
    except ValidationError:
        return None


def _origin(url: str) -> str:
    # As the service computes it.
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}".lower()


class BrowserClient:
    def __init__(
        self,
        socket_path: Path | None = None,
        base_url: str | None = None,
        token: str | None = None,
        token_file: Path | None = None,
        timeout_seconds: float = 35.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        if socket_path is None and not base_url and transport is None:
            raise ValueError("BrowserClient needs a socket_path, a base_url or a transport")
        self._socket_path = socket_path
        self._base_url = (base_url or _LOCAL_BASE).rstrip("/")
        self._token = token
        self._token_file = token_file
        self._timeout = timeout_seconds
        self._transport = transport

    def _auth(self) -> dict[str, str]:
        token = self._token
        if token is None and self._token_file is not None:
            try:
                token = self._token_file.read_text(encoding="utf-8")
            except OSError as error:
                raise BrowserError("browser_token_unreadable") from error
        token = (token or "").strip()
        return {"Authorization": f"Bearer {token}"} if token else {}

    def _http(self) -> httpx.AsyncClient:
        transport = self._transport
        if transport is None and self._socket_path is not None and not self._base_url_given():
            transport = httpx.AsyncHTTPTransport(uds=str(self._socket_path))
        return httpx.AsyncClient(
            base_url=self._base_url, transport=transport, timeout=self._timeout, trust_env=False
        )

    def _base_url_given(self) -> bool:
        return self._base_url != _LOCAL_BASE

    async def healthz(self) -> bool:
        try:
            async with self._http() as http:
                response = await http.get("/healthz")
        except httpx.HTTPError:
            return False
        if response.status_code != 200:
            return False
        try:
            body = response.json()
        except ValueError:
            return False
        return isinstance(body, dict) and body.get("ok") is True

    async def act(self, payload: dict[str, Any]) -> dict[str, Any]:
        """A step that only reads."""
        return await self._post("/action", payload)

    async def confirm(
        self, payload: dict[str, Any], target: BrowserTarget | None
    ) -> dict[str, Any]:
        """A step the owner approved.

        ``BrowserRefused``: it was not done. ``BrowserOutcomeUnknown``: it may have been. Any
        other ``BrowserError``: it never reached the service and may be tried again.
        """
        expect = target.model_dump(mode="json") if target is not None else None
        return await self._post("/confirm", {**payload, "expect": expect}, confirmed=True)

    async def open_session(
        self,
        allowed_hosts: list[str],
        *,
        ttl_seconds: int,
        mode: Literal["read", "act"] = "read",
    ) -> str:
        """A temporary context, limited to these hosts; the caller closes it."""
        body = await self._post(
            "/sessions",
            {"mode": mode, "allowed_hosts": allowed_hosts, "ttl_seconds": ttl_seconds},
        )
        session_id = body.get("session_id")
        if not isinstance(session_id, str) or not session_id:
            raise BrowserError("browser_bad_response")
        return session_id

    async def close_session(self, session_id: str) -> None:
        await self._send("DELETE", f"/sessions/{session_id}", None)

    async def _post(
        self, path: str, payload: dict[str, Any], *, confirmed: bool = False
    ) -> dict[str, Any]:
        return await self._send("POST", path, payload, confirmed=confirmed)

    async def _send(
        self, method: str, path: str, payload: dict[str, Any] | None, *, confirmed: bool = False
    ) -> dict[str, Any]:
        lost = BrowserOutcomeUnknown if confirmed else BrowserError
        headers = self._auth()
        try:
            async with self._http() as http:
                response = await http.request(method, path, json=payload, headers=headers)
        except (httpx.ConnectError, httpx.ConnectTimeout) as error:
            raise BrowserError(f"browser_unreachable: {type(error).__name__}") from error
        except httpx.TimeoutException as error:
            raise lost("browser_timeout") from error
        except httpx.HTTPError as error:
            raise lost(f"browser_unreachable: {type(error).__name__}") from error
        if response.status_code >= 400:
            refused = BrowserRefused if response.status_code < 500 else lost
            raise refused(f"browser_{response.status_code}: {_detail(response)}")
        try:
            body = response.json()
        except ValueError as error:
            raise lost("browser_bad_response") from error
        if not isinstance(body, dict):
            raise lost("browser_bad_response")
        return body


def _detail(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return ""
    detail = body.get("detail") if isinstance(body, dict) else None
    return detail[:200] if isinstance(detail, str) else ""
