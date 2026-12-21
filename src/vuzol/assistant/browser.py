"""Client of the isolated Playwright browser service (deploy/browser).

The service runs on another host; its port is forwarded to a unix socket by an SSH tunnel
(deploy/production/systemd/vuzol-browser-tunnel@.service), or reached by URL. Pages are
untrusted data: this client only moves JSON and never interprets what a page says.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import httpx

_LOCAL_BASE = "http://browser"


class BrowserError(Exception):
    """The browser service was unreachable, refused the action or failed it."""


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
        headers = self._auth()
        try:
            async with self._http() as http:
                response = await http.post("/action", json=payload, headers=headers)
        except httpx.TimeoutException as error:
            raise BrowserError("browser_timeout") from error
        except httpx.HTTPError as error:
            raise BrowserError(f"browser_unreachable: {type(error).__name__}") from error
        if response.status_code >= 400:
            raise BrowserError(f"browser_{response.status_code}: {_detail(response)}")
        try:
            body = response.json()
        except ValueError as error:
            raise BrowserError("browser_bad_response") from error
        if not isinstance(body, dict):
            raise BrowserError("browser_bad_response")
        return body


def _detail(response: httpx.Response) -> str:
    try:
        body = response.json()
    except ValueError:
        return ""
    detail = body.get("detail") if isinstance(body, dict) else None
    return detail[:200] if isinstance(detail, str) else ""
