"""Minimal CONNECT-only proxy with pinned DNS checks and optional LLM batch bridge.

The process that validates DNS is also the process that opens the outbound
socket.  It connects to the validated numeric sockaddr, so the operating
system never performs a second hostname lookup between policy and connect.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import hmac
import ipaddress
import json
import socket
import ssl
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

MAX_HEADER_BYTES = 8192
MAX_BRIDGE_BODY_BYTES = 4 * 1024 * 1024
# Longer answers are passed on, but their token usage is not read.
MAX_METERED_BYTES = 1024 * 1024
# The key of the line with running totals that the proxy prints after every answer.
USAGE_KEY = "vuzol_batch_usage"
MAX_DNS_RESULTS = 16
MAX_UPSTREAM_HEADERS = 16
_LOCAL_BRIDGE_HOSTS = frozenset({"vuzol-proxy", "127.0.0.1", "localhost"})
_PROHIBITED_UPSTREAM_HEADERS = frozenset(
    {
        "host",
        "authorization",
        "content-length",
        "content-type",
        "connection",
        "transfer-encoding",
        "accept-encoding",
        "accept",
    }
)


class ConnectProxyError(RuntimeError):
    """A request or runtime condition violated the closed proxy contract."""


def _parse_upstream_headers(raw: object) -> tuple[tuple[str, str], ...]:
    if raw is None:
        return ()
    if not isinstance(raw, dict) or len(raw) > MAX_UPSTREAM_HEADERS:
        raise ConnectProxyError("proxy llm_bridge upstream_headers is invalid")
    parsed: list[tuple[str, str]] = []
    for key, value in raw.items():
        if (
            not isinstance(key, str)
            or not key
            or len(key) > 64
            or not all(c.isascii() and (c.isalnum() or c == "-") for c in key)
            or key.lower() in _PROHIBITED_UPSTREAM_HEADERS
        ):
            raise ConnectProxyError("proxy llm_bridge upstream_headers key is invalid")
        if (
            not isinstance(value, str)
            or not value
            or len(value) > 256
            or not all(32 <= ord(c) <= 126 for c in value)
        ):
            raise ConnectProxyError("proxy llm_bridge upstream_headers value is invalid")
        parsed.append((key, value))
    return tuple(parsed)


@dataclass(frozen=True)
class LlmBridgeConfig:
    token: str
    upstream_host: str
    upstream_port: int
    upstream_path_prefix: str
    upstream_api_key: str
    allowed_models: frozenset[str]
    max_concurrency: int
    max_requests: int
    request_timeout_seconds: float
    upstream_headers: tuple[tuple[str, str], ...] = ()

    @classmethod
    def from_raw(cls, raw: object) -> LlmBridgeConfig:
        required = {
            "token",
            "upstream_host",
            "upstream_port",
            "upstream_path_prefix",
            "upstream_api_key",
            "allowed_models",
            "max_concurrency",
            "max_requests",
            "request_timeout_seconds",
        }
        if not isinstance(raw, dict) or not (
            required <= set(raw) <= (required | {"upstream_headers"})
        ):
            raise ConnectProxyError("proxy llm_bridge has an unexpected shape")
        token = raw["token"]
        upstream_host = raw["upstream_host"]
        upstream_port = raw["upstream_port"]
        upstream_path_prefix = raw["upstream_path_prefix"]
        upstream_api_key = raw["upstream_api_key"]
        allowed_models = raw["allowed_models"]
        if (
            not isinstance(token, str)
            or not token
            or not isinstance(upstream_host, str)
            or not _is_canonical_hostname(upstream_host)
            or isinstance(upstream_port, bool)
            or upstream_port != 443
            or not isinstance(upstream_path_prefix, str)
            or not upstream_path_prefix.startswith("/")
            or not isinstance(upstream_api_key, str)
            or not upstream_api_key
            or not isinstance(allowed_models, list)
            or not allowed_models
            or any(not isinstance(item, str) or not item for item in allowed_models)
        ):
            raise ConnectProxyError("proxy llm_bridge configuration is invalid")
        return cls(
            token=token,
            upstream_host=upstream_host,
            upstream_port=443,
            upstream_path_prefix=upstream_path_prefix.rstrip("/"),
            upstream_api_key=upstream_api_key,
            allowed_models=frozenset(allowed_models),
            max_concurrency=_bounded_integer(raw, "max_concurrency", 1, 64),
            max_requests=_bounded_integer(raw, "max_requests", 1, 100_000),
            request_timeout_seconds=_bounded_number(raw, "request_timeout_seconds", 1, 600),
            upstream_headers=_parse_upstream_headers(raw.get("upstream_headers")),
        )


@dataclass(frozen=True)
class ConnectProxyPolicy:
    targets: frozenset[tuple[str, int]]
    connect_timeout_seconds: float
    idle_timeout_seconds: float
    tunnel_timeout_seconds: float
    maximum_bytes_per_direction: int
    llm_bridge: LlmBridgeConfig | None = None

    @classmethod
    def load(cls, path: Path) -> ConnectProxyPolicy:
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as error:
            raise ConnectProxyError("proxy policy is unavailable or malformed") from error
        base_keys = {
            "version",
            "targets",
            "connect_timeout_seconds",
            "idle_timeout_seconds",
            "tunnel_timeout_seconds",
            "maximum_bytes_per_direction",
        }
        if not isinstance(raw, dict) or set(raw) not in (base_keys, base_keys | {"llm_bridge"}):
            raise ConnectProxyError("proxy policy has an unexpected shape")
        # A bridge alone needs no CONNECT targets: then nothing but model requests gets out.
        if (
            raw["version"] != 1
            or not isinstance(raw["targets"], list)
            or not (raw["targets"] or raw.get("llm_bridge"))
        ):
            raise ConnectProxyError("proxy policy version or targets are invalid")
        targets: set[tuple[str, int]] = set()
        for item in raw["targets"]:
            if not isinstance(item, dict) or set(item) != {"hostname", "port"}:
                raise ConnectProxyError("proxy target has an unexpected shape")
            hostname, port = item["hostname"], item["port"]
            if isinstance(port, bool):
                raise ConnectProxyError("proxy target port is prohibited")
            if not isinstance(hostname, str) or not _is_canonical_hostname(hostname):
                raise ConnectProxyError("proxy target hostname is not canonical")
            if port != 443:
                raise ConnectProxyError("proxy target port is prohibited")
            targets.add((hostname, port))
        bridge = (
            LlmBridgeConfig.from_raw(raw["llm_bridge"])
            if raw.get("llm_bridge") is not None
            else None
        )
        return cls(
            targets=frozenset(targets),
            connect_timeout_seconds=_bounded_number(raw, "connect_timeout_seconds", 0.1, 30),
            idle_timeout_seconds=_bounded_number(raw, "idle_timeout_seconds", 1, 300),
            tunnel_timeout_seconds=_bounded_number(raw, "tunnel_timeout_seconds", 1, 86400),
            maximum_bytes_per_direction=_bounded_integer(
                raw, "maximum_bytes_per_direction", 1024, 1_073_741_824
            ),
            llm_bridge=bridge,
        )


class _BridgeState:
    def __init__(self, config: LlmBridgeConfig) -> None:
        self.config = config
        self.semaphore = asyncio.Semaphore(config.max_concurrency)
        self.request_count = 0
        self.ssl_context = ssl.create_default_context()
        # Requests that went upstream; request_count also holds those still being read.
        self.sent = 0
        self.input_tokens = 0
        self.output_tokens = 0
        # Answers without a readable usage: the token totals miss them.
        self.unmetered = 0

    def report(self) -> None:
        totals = {
            "requests": self.sent,
            "input_tokens": self.input_tokens,
            "output_tokens": self.output_tokens,
            "unmetered": self.unmetered,
        }
        print(json.dumps({USAGE_KEY: totals}, separators=(",", ":")), flush=True)


class _UsageMeter:
    """Finds the token usage in an answer that is passed on unchanged."""

    def __init__(self, head: list[str]) -> None:
        headers = {
            name.strip().lower(): value.strip().lower()
            for name, _, value in (line.partition(":") for line in head[1:])
        }
        status = head[0].split(" ")
        self.succeeded = len(status) > 1 and status[1].startswith("2")
        self._chunked = "chunked" in headers.get("transfer-encoding", "")
        self._stream = headers.get("content-type", "").startswith("text/event-stream")
        self._framed = bytearray()
        self._left = 0
        self._body = bytearray()
        self._usage: tuple[int, int] | None = None
        self._readable = True

    def feed(self, data: bytes) -> None:
        if not self._readable:
            return
        if not self._chunked:
            self._take(data)
            return
        self._framed += data
        while self._framed and self._readable:
            if self._left:
                part = bytes(self._framed[: self._left])
                del self._framed[: len(part)]
                self._left -= len(part)
                self._take(part)
                continue
            line, found, rest = self._framed.partition(b"\r\n")
            if not found:
                self._readable = len(self._framed) <= MAX_HEADER_BYTES
                return
            self._framed = rest
            if line:  # An empty one ends the previous chunk.
                try:
                    self._left = int(line.split(b";", 1)[0], 16)
                except ValueError:
                    self._readable = False

    def usage(self) -> tuple[int, int] | None:
        if not self._stream and self._readable:
            self._read(bytes(self._body))
        return self._usage

    def _take(self, data: bytes) -> None:
        self._body += data
        if self._stream:
            *lines, rest = self._body.split(b"\n")
            self._body = rest
            for line in lines:
                if line.startswith(b"data:") and b'"usage"' in line:
                    self._read(bytes(line[5:]))
        if len(self._body) > MAX_METERED_BYTES:
            self._readable = False
            self._body.clear()

    def _read(self, raw: bytes) -> None:
        try:
            usage = json.loads(raw)["usage"]
            tokens = usage["prompt_tokens"], usage["completion_tokens"]
        except (ValueError, KeyError, TypeError, RecursionError):
            return
        # Streams repeat a growing usage, so the last one is the total.
        if all(type(count) is int and 0 <= count < 2**40 for count in tokens):
            self._usage = tokens


def _bounded_number(raw: dict[str, Any], key: str, minimum: float, maximum: float) -> float:
    value = raw[key]
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ConnectProxyError(f"proxy policy {key} is invalid")
    result = float(value)
    if not minimum <= result <= maximum:
        raise ConnectProxyError(f"proxy policy {key} is out of bounds")
    return result


def _bounded_integer(raw: dict[str, Any], key: str, minimum: int, maximum: int) -> int:
    value = raw[key]
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise ConnectProxyError(f"proxy policy {key} is invalid")
    return int(value)


def _is_canonical_hostname(hostname: str) -> bool:
    if not hostname or hostname != hostname.lower() or len(hostname) > 253:
        return False
    if hostname.startswith(".") or hostname.endswith(".") or ".." in hostname:
        return False
    if hostname == "localhost" or hostname.endswith((".local", ".localhost")):
        return False
    if hostname == "metadata.google.internal":
        return False
    with contextlib.suppress(ValueError):
        ipaddress.ip_address(hostname)
        return False
    labels = hostname.split(".")
    return all(
        1 <= len(label) <= 63
        and label[0].isalnum()
        and label[-1].isalnum()
        and all(
            character.isascii() and (character.isalnum() or character == "-") for character in label
        )
        for label in labels
    )


def _parse_connect_request(header: bytes) -> tuple[str, int] | None:
    try:
        text = header.decode("ascii")
    except UnicodeDecodeError as error:
        raise ConnectProxyError("proxy request headers must be ASCII") from error
    lines = text.split("\r\n")
    if not lines or lines[-2:] != ["", ""]:
        raise ConnectProxyError("proxy request headers are malformed")
    request = lines[0].split(" ")
    if request == ["GET", "/healthz", "HTTP/1.1"]:
        return None
    if len(request) != 3 or request[0] != "CONNECT" or request[2] != "HTTP/1.1":
        raise ConnectProxyError("only HTTP/1.1 CONNECT is supported")
    authority = request[1]
    if authority.count(":") != 1:
        raise ConnectProxyError("CONNECT authority must be hostname:port")
    hostname, port_text = authority.rsplit(":", 1)
    if not _is_canonical_hostname(hostname) or port_text != "443":
        raise ConnectProxyError("CONNECT authority is prohibited")
    host_headers = [line[5:].strip() for line in lines[1:-2] if line.lower().startswith("host:")]
    # Node/Undici omits the default HTTPS port in Host even for CONNECT.
    # Route solely by the validated CONNECT authority; permit only these two
    # equivalent Host spellings, never another destination or another port.
    if len(host_headers) != 1 or host_headers[0].lower() not in {authority, hostname}:
        raise ConnectProxyError("Host header must match CONNECT authority")
    if any(line[:1] in {" ", "\t"} or ":" not in line for line in lines[1:-2]):
        raise ConnectProxyError("proxy request contains a malformed header")
    return hostname, 443


def _parse_http_headers(header: bytes) -> tuple[str, str, str, dict[str, str]]:
    try:
        text = header.decode("ascii")
    except UnicodeDecodeError as error:
        raise ConnectProxyError("proxy request headers must be ASCII") from error
    lines = text.split("\r\n")
    if not lines or lines[-2:] != ["", ""]:
        raise ConnectProxyError("proxy request headers are malformed")
    request = lines[0].split(" ")
    if len(request) != 3 or request[2] != "HTTP/1.1":
        raise ConnectProxyError("unsupported HTTP request line")
    headers: dict[str, str] = {}
    for line in lines[1:-2]:
        if line[:1] in {" ", "\t"} or ":" not in line:
            raise ConnectProxyError("proxy request contains a malformed header")
        key, value = line.split(":", 1)
        headers[key.strip().lower()] = value.strip()
    return request[0], request[1], request[2], headers


def _normalize_bridge_path(raw_target: str) -> str | None:
    if raw_target.startswith(("http://", "https://")):
        parsed = urlsplit(raw_target)
        if parsed.scheme != "http" or (parsed.hostname or "").lower() not in _LOCAL_BRIDGE_HOSTS:
            return None
        return parsed.path or "/"
    if raw_target.startswith("/"):
        return raw_target.split("?", 1)[0]
    return None


def _address_is_public(address: str) -> bool:
    try:
        parsed = ipaddress.ip_address(address)
    except ValueError:
        return False
    return bool(
        parsed.is_global
        and not parsed.is_private
        and not parsed.is_loopback
        and not parsed.is_link_local
        and not parsed.is_multicast
        and not parsed.is_reserved
        and not parsed.is_unspecified
        and not (isinstance(parsed, ipaddress.IPv6Address) and parsed.ipv4_mapped is not None)
    )


async def _resolve_public(hostname: str, port: int) -> tuple[int, tuple[Any, ...]]:
    loop = asyncio.get_running_loop()
    try:
        answers = await loop.getaddrinfo(
            hostname, port, family=socket.AF_UNSPEC, type=socket.SOCK_STREAM
        )
    except OSError as error:
        raise ConnectProxyError("approved hostname resolution failed") from error
    unique: list[tuple[int, tuple[Any, ...]]] = []
    seen: set[tuple[int, str]] = set()
    for family, socktype, _protocol, _canonical, sockaddr in answers:
        if family not in {socket.AF_INET, socket.AF_INET6} or socktype != socket.SOCK_STREAM:
            continue
        address = str(sockaddr[0])
        key = family, address
        if key not in seen:
            seen.add(key)
            unique.append((family, sockaddr))
    if not unique or len(unique) > MAX_DNS_RESULTS:
        raise ConnectProxyError("approved hostname resolution is empty or excessive")
    if any(not _address_is_public(str(sockaddr[0])) for _family, sockaddr in unique):
        raise ConnectProxyError("approved hostname resolved to a prohibited address")
    return unique[0]


async def _open_pinned_connection(
    family: int,
    sockaddr: tuple[Any, ...],
    timeout_seconds: float,
    *,
    ssl_context: ssl.SSLContext | None = None,
    server_hostname: str | None = None,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    sock = socket.socket(family, socket.SOCK_STREAM)
    sock.setblocking(False)
    try:
        async with asyncio.timeout(timeout_seconds):
            await asyncio.get_running_loop().sock_connect(sock, sockaddr)
        if ssl_context is not None:
            return await asyncio.open_connection(
                sock=sock, ssl=ssl_context, server_hostname=server_hostname
            )
        return await asyncio.open_connection(sock=sock)
    except BaseException:
        sock.close()
        raise


async def _send_json_error(
    writer: asyncio.StreamWriter, status: int, reason: str, code: str
) -> None:
    payload = json.dumps({"error": {"code": code, "message": code}}).encode("utf-8")
    response = (
        f"HTTP/1.1 {status} {reason}\r\n"
        "Content-Type: application/json\r\n"
        f"Content-Length: {len(payload)}\r\n"
        "Connection: close\r\n\r\n"
    ).encode("ascii") + payload
    writer.write(response)
    with contextlib.suppress(OSError):
        await writer.drain()


async def _read_chunked_body(reader: asyncio.StreamReader, max_bytes: int) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while True:
        size_line = await reader.readline()
        if not size_line:
            raise ConnectProxyError("incomplete chunked request body")
        size = int(size_line.split(b";", 1)[0].strip(), 16)
        if size == 0:
            while True:
                trailer = await reader.readline()
                if trailer in (b"", b"\r\n"):
                    break
            return b"".join(chunks)
        total += size
        if total > max_bytes:
            raise ConnectProxyError("bridge request body exceeded limit")
        chunks.append(await reader.readexactly(size))
        crlf = await reader.readexactly(2)
        if crlf != b"\r\n":
            raise ConnectProxyError("malformed chunked request framing")


async def _read_bridge_body(
    reader: asyncio.StreamReader, headers: dict[str, str], timeout_seconds: float
) -> bytes:
    if "chunked" in headers.get("transfer-encoding", "").lower():
        return await asyncio.wait_for(
            _read_chunked_body(reader, MAX_BRIDGE_BODY_BYTES), timeout_seconds
        )
    raw_len = headers.get("content-length")
    if raw_len is None:
        return b""
    try:
        length = int(raw_len)
    except ValueError as error:
        raise ConnectProxyError("invalid content-length") from error
    if length < 0 or length > MAX_BRIDGE_BODY_BYTES:
        raise ConnectProxyError("bridge request body out of bounds")
    if length == 0:
        return b""
    return await asyncio.wait_for(reader.readexactly(length), timeout_seconds)


async def _admit_bridge_body(
    method: str,
    headers: dict[str, str],
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    policy: ConnectProxyPolicy,
    bridge: LlmBridgeConfig,
) -> bytes | None:
    """The body to send upstream, or None when the request was answered with an error."""
    if method != "POST":
        return b""
    try:
        body_bytes = await _read_bridge_body(reader, headers, policy.idle_timeout_seconds)
        payload = json.loads(body_bytes.decode("utf-8"))
    except (ConnectProxyError, UnicodeDecodeError, json.JSONDecodeError, TimeoutError):
        await _send_json_error(writer, 400, "Bad Request", "invalid_json_body")
        return None
    if not isinstance(payload, dict):
        await _send_json_error(writer, 400, "Bad Request", "invalid_json_body")
        return None
    requested_model = payload.get("model")
    if requested_model is None and len(bridge.allowed_models) == 1:
        payload["model"] = next(iter(bridge.allowed_models))
        return json.dumps(payload, separators=(",", ":")).encode("utf-8")
    if not isinstance(requested_model, str) or requested_model not in bridge.allowed_models:
        await _send_json_error(writer, 403, "Forbidden", "model_not_allowed")
        return None
    return body_bytes


async def _handle_bridge_request(
    method: str,
    raw_target: str,
    headers: dict[str, str],
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    policy: ConnectProxyPolicy,
    state: _BridgeState,
) -> None:
    bridge = state.config
    path = _normalize_bridge_path(raw_target)
    if path not in {"/v1/chat/completions", "/v1/models"} or (
        (path == "/v1/chat/completions" and method != "POST")
        or (path == "/v1/models" and method != "GET")
    ):
        await _send_json_error(writer, 404, "Not Found", "unsupported_bridge_route")
        return

    auth = headers.get("authorization", "")
    provided = auth[7:].strip() if auth.startswith("Bearer ") else ""
    if not provided or not hmac.compare_digest(provided, bridge.token):
        await _send_json_error(writer, 401, "Unauthorized", "invalid_bridge_token")
        return

    if state.request_count >= bridge.max_requests:
        # Not 429: clients retry that, and no retry can succeed after the cap.
        await _send_json_error(writer, 402, "Payment Required", "bridge_request_limit_exceeded")
        return

    # Counted before the first await, so parallel requests cannot all pass the check above.
    state.request_count += 1
    body_bytes: bytes | None = None
    try:
        body_bytes = await _admit_bridge_body(method, headers, reader, writer, policy, bridge)
    finally:
        if body_bytes is None:
            # Refused or cut off before anything went upstream: the slot is free again.
            state.request_count -= 1
    if body_bytes is None:
        return

    upstream_writer: asyncio.StreamWriter | None = None
    meter: _UsageMeter | None = None
    state.sent += 1
    try:
        async with state.semaphore, asyncio.timeout(bridge.request_timeout_seconds):
            family, sockaddr = await asyncio.wait_for(
                _resolve_public(bridge.upstream_host, bridge.upstream_port),
                policy.connect_timeout_seconds,
            )
            upstream_reader, upstream_writer = await _open_pinned_connection(
                family,
                sockaddr,
                policy.connect_timeout_seconds,
                ssl_context=state.ssl_context,
                server_hostname=bridge.upstream_host,
            )
            subpath = path.removeprefix("/v1")
            upstream_path = f"{bridge.upstream_path_prefix}{subpath}" or "/"
            req_lines = [
                f"{method} {upstream_path} HTTP/1.1",
                f"Host: {bridge.upstream_host}",
                f"Authorization: Bearer {bridge.upstream_api_key}",
                "Accept: application/json",
                "Accept-Encoding: identity",
                "Connection: close",
            ]
            for name, value in bridge.upstream_headers:
                req_lines.append(f"{name}: {value}")
            if method == "POST":
                req_lines.append("Content-Type: application/json")
                req_lines.append(f"Content-Length: {len(body_bytes)}")
            raw_req = ("\r\n".join(req_lines) + "\r\n\r\n").encode("ascii") + body_bytes
            upstream_writer.write(raw_req)
            await upstream_writer.drain()

            resp_head = await upstream_reader.readuntil(b"\r\n\r\n")
            resp_lines = resp_head.decode("latin-1").split("\r\n")
            meter = _UsageMeter(resp_lines[:-2])
            status_line = resp_lines[0]
            forwarded_headers = [status_line]
            skip_headers = {
                "connection",
                "keep-alive",
                "proxy-authenticate",
                "proxy-authorization",
            }
            for line in resp_lines[1:-2]:
                name = line.split(":", 1)[0].strip().lower()
                if name in skip_headers:
                    continue
                forwarded_headers.append(line)
            forwarded_headers.append("Connection: close")
            writer.write(("\r\n".join(forwarded_headers) + "\r\n\r\n").encode("latin-1"))
            await writer.drain()

            total_resp = 0
            while True:
                chunk = await upstream_reader.read(65_536)
                if not chunk:
                    break
                total_resp += len(chunk)
                if total_resp > policy.maximum_bytes_per_direction:
                    raise ConnectProxyError("bridge response exceeded byte limit")
                meter.feed(chunk)
                writer.write(chunk)
                await writer.drain()
    except TimeoutError:
        await _send_json_error(writer, 504, "Gateway Timeout", "upstream_timeout")
    except (ConnectProxyError, asyncio.IncompleteReadError, OSError, ssl.SSLError):
        await _send_json_error(writer, 502, "Bad Gateway", "upstream_connection_failed")
    finally:
        if method == "POST" and meter is not None and meter.succeeded:
            usage = meter.usage()
            if usage is None:
                state.unmetered += 1
            else:
                state.input_tokens += usage[0]
                state.output_tokens += usage[1]
        state.report()
        if upstream_writer is not None:
            upstream_writer.close()
            with contextlib.suppress(OSError):
                await upstream_writer.wait_closed()


async def _relay(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    *,
    maximum: int,
    idle_timeout: float,
    shared_idle: asyncio.Timeout | None = None,
) -> None:
    total = 0
    while True:
        chunk = (
            await asyncio.wait_for(reader.read(65_536), timeout=idle_timeout)
            if shared_idle is None
            else await reader.read(65_536)
        )
        if not chunk:
            # Pass the end of stream on, so the other side can finish now and not at the
            # idle limit. The opposite direction stays open. A peer that is already gone
            # refuses the shutdown; the opposite relay sees that by itself.
            if writer.can_write_eof():
                with contextlib.suppress(OSError):
                    writer.write_eof()
            return
        total += len(chunk)
        if total > maximum:
            raise ConnectProxyError("proxy tunnel byte limit exceeded")
        if shared_idle is not None:
            # HTTP/SSE normally has a silent request direction while the
            # response streams. Activity belongs to the duplex tunnel, not
            # independently to each socket reader. Drain is bounded too.
            shared_idle.reschedule(asyncio.get_running_loop().time() + idle_timeout)
        writer.write(chunk)
        await writer.drain()


async def _relay_tunnel(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    upstream_reader: asyncio.StreamReader,
    upstream_writer: asyncio.StreamWriter,
    policy: ConnectProxyPolicy,
) -> None:
    async with (
        asyncio.timeout(policy.tunnel_timeout_seconds),
        asyncio.timeout(policy.idle_timeout_seconds) as idle,
    ):
        relays = [
            asyncio.create_task(
                _relay(
                    source,
                    destination,
                    maximum=policy.maximum_bytes_per_direction,
                    idle_timeout=policy.idle_timeout_seconds,
                    shared_idle=idle,
                ),
                name=f"vuzol-connect-relay-{direction}",
            )
            for direction, source, destination in (
                ("request", reader, upstream_writer),
                ("response", upstream_reader, writer),
            )
        ]
        try:
            await asyncio.gather(*relays)
        finally:
            # gather alone does not cancel siblings when one relay fails.
            # Never leave a reader or a stalled drain alive after tunnel exit.
            for relay in relays:
                relay.cancel()
            await asyncio.gather(*relays, return_exceptions=True)


async def _handle_client(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    policy: ConnectProxyPolicy,
    bridge_state: _BridgeState | None = None,
) -> None:
    upstream: asyncio.StreamWriter | None = None
    try:
        header = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), policy.idle_timeout_seconds)
        if len(header) > MAX_HEADER_BYTES:
            raise ConnectProxyError("proxy request headers are too large")
        method, raw_target, _version, req_headers = _parse_http_headers(header)
        if method == "GET" and raw_target == "/healthz":
            writer.write(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
            return
        if method != "CONNECT" and policy.llm_bridge is not None and bridge_state is not None:
            await _handle_bridge_request(
                method, raw_target, req_headers, reader, writer, policy, bridge_state
            )
            return
        target = _parse_connect_request(header)
        if target is None:
            writer.write(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
            await writer.drain()
            return
        if target not in policy.targets:
            raise ConnectProxyError("CONNECT destination is not approved")
        family, sockaddr = await asyncio.wait_for(
            _resolve_public(*target), policy.connect_timeout_seconds
        )
        upstream_reader, upstream = await _open_pinned_connection(
            family, sockaddr, policy.connect_timeout_seconds
        )
        writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        await writer.drain()
        await _relay_tunnel(reader, writer, upstream_reader, upstream, policy)
    except (ConnectProxyError, asyncio.IncompleteReadError, OSError, TimeoutError):
        if upstream is None:
            writer.write(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
            with contextlib.suppress(OSError):
                await writer.drain()
    finally:
        for stream in (upstream, writer):
            if stream is not None:
                stream.close()
                with contextlib.suppress(OSError):
                    await stream.wait_closed()


async def serve(
    policy_path: Path,
    host: str = "0.0.0.0",  # noqa: S104 - container network listener
    port: int = 8888,
) -> None:
    policy = ConnectProxyPolicy.load(policy_path)
    bridge_state = _BridgeState(policy.llm_bridge) if policy.llm_bridge is not None else None
    server = await asyncio.start_server(
        lambda reader, writer: _handle_client(reader, writer, policy, bridge_state), host, port
    )
    async with server:
        await server.serve_forever()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--policy", type=Path, required=True)
    args = parser.parse_args()
    asyncio.run(serve(args.policy))


if __name__ == "__main__":
    main()
