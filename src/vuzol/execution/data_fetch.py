"""Host-side data downloader and node geo/ToS policy evaluator for project inputs."""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import os
import re
import socket
import tempfile
import zipfile
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import httpx

from vuzol.config.settings import ExecutionNode
from vuzol.providers.jev_classifier import FetchSourceAssessment

_SAFE_FILENAME_RE = re.compile(r"^[a-zA-Z0-9._-]{1,180}$")
_DATA_ARCHIVE_EXTENSIONS = frozenset(
    {
        ".inpx",
        ".zip",
        ".gz",
        ".tgz",
        ".tar",
        ".bz2",
        ".xz",
        ".7z",
        ".jsonl",
        ".json",
        ".csv",
        ".tsv",
        ".parquet",
        ".sqlite",
        ".db",
    }
)


def _node_fetch_verdict(
    *,
    node_id: str,
    fetch_policy: str,
    geo_region: str,
    assessment: FetchSourceAssessment,
) -> tuple[bool, str | None]:
    tier = assessment.trust_tier
    geo = assessment.geo_sensitivity
    if fetch_policy == "disabled":
        return False, "скачивание на этой ноде отключено политикой"
    if fetch_policy == "trusted_only" and tier != "trusted_public":
        return False, (
            "политика ноды (trusted_only / облачный ToS): разрешены только доверенные "
            "публичные источники (GitHub, HuggingFace, PyPI, Zenodo и т.п.)"
        )
    if fetch_policy == "neutral" and tier not in {"trusted_public", "neutral_web"}:
        return False, (
            "нейтральная нода: источник классифицирован как рискованный/неясный, "
            "лучше качать с домашней ноды (fetch_policy=home) или подтвердить вручную"  # noqa: RUF001
        )
    if geo == "ru_origin" and geo_region.lower() == "ua":
        return False, "возможен геоблок: RU-источник с UA IP"  # noqa: RUF001
    if geo == "ua_origin" and geo_region.lower() == "ru":
        return False, "возможен геоблок: UA-источник с RU IP"  # noqa: RUF001
    return True, None


def evaluate_fetch_nodes(
    assessment: FetchSourceAssessment,
    nodes: Sequence[ExecutionNode],
    *,
    local_fetch_policy: str = "neutral",
    local_geo: str = "eu",
) -> dict[str, Any]:
    """Classify local and configured remote nodes as recommended or blocked for a URL."""
    recommended: list[dict[str, str]] = []
    blocked: list[dict[str, str]] = []
    candidates = [
        ("local", "Local control host", local_fetch_policy, local_geo),
        *((node.id, node.label or node.id, node.fetch_policy, node.geo_region) for node in nodes),
    ]
    for node_id, label, policy, geo in candidates:
        allowed, reason = _node_fetch_verdict(
            node_id=node_id,
            fetch_policy=policy,
            geo_region=geo,
            assessment=assessment,
        )
        entry = {"id": node_id, "label": label, "fetch_policy": policy, "geo_region": geo}
        if allowed:
            recommended.append(entry)
        else:
            blocked.append({**entry, "reason": reason or "blocked"})
    return {
        "trust_tier": assessment.trust_tier,
        "geo_sensitivity": assessment.geo_sensitivity,
        "classifier_source": assessment.source,
        "requires_confirmation": assessment.trust_tier in {"risky_or_restricted", "abstain"},
        "recommended_nodes": recommended,
        "blocked_nodes": blocked,
    }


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


async def _validate_public_https_url(url: str) -> str:
    parsed = urlsplit(url.strip())
    host = (parsed.hostname or "").lower().rstrip(".")
    if parsed.scheme != "https" or not host or parsed.username or parsed.password:
        raise ValueError("fetch URL must be credential-free https://")
    if host in {"localhost", "metadata.google.internal"} or host.endswith((".local", ".localhost")):
        raise ValueError("fetch URL host is prohibited")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        raise ValueError("fetch URL must use a DNS hostname, not a raw IP")
    port = parsed.port or 443
    if port != 443:
        raise ValueError("fetch URL port must be 443")
    loop = asyncio.get_running_loop()
    try:
        answers = await loop.getaddrinfo(
            host, port, family=socket.AF_UNSPEC, type=socket.SOCK_STREAM
        )
    except OSError as error:
        raise ValueError(f"cannot resolve host '{host}'") from error
    if not answers:
        raise ValueError(f"empty DNS resolution for '{host}'")
    for _family, _socktype, _proto, _canon, sockaddr in answers:
        if not _address_is_public(str(sockaddr[0])):
            raise ValueError(f"host '{host}' resolved to a non-public address")
    return host


def _resolve_safe_filename(url: str, filename: str | None) -> str:
    candidate = filename.strip() if filename else ""
    if not candidate:
        raw_path = unquote(urlsplit(url).path.rstrip("/"))
        candidate = raw_path.rsplit("/", 1)[-1] if raw_path else ""
    if not candidate or candidate in {".", ".."} or not _SAFE_FILENAME_RE.fullmatch(candidate):
        raise ValueError(f"invalid target filename: '{candidate}'")
    return candidate


async def fetch_project_data(
    *,
    data_root: Path,
    project_id: str,
    url: str,
    filename: str | None = None,
    max_bytes: int = 300 * 1024 * 1024,
    trust_tier: str = "neutral_web",
    timeout_seconds: float = 180.0,
    client: httpx.AsyncClient | None = None,
    validate_dns: bool = True,
) -> dict[str, Any]:
    """Safely download a public HTTPS artifact into <data_root>/<project_id>/inputs/."""
    if not re.fullmatch(r"^[a-z0-9][a-z0-9_-]{0,99}$", project_id):
        raise ValueError("invalid project_id")
    if max_bytes < 1 or max_bytes > 2 * 1024**3:
        raise ValueError("max_bytes out of range")
    if validate_dns:
        await _validate_public_https_url(url)
    else:
        parsed = urlsplit(url.strip())
        if parsed.scheme != "https" or not parsed.hostname:
            raise ValueError("fetch URL must be https://")
    safe_name = _resolve_safe_filename(url, filename)
    inputs_dir = data_root / project_id / "inputs"
    await asyncio.to_thread(inputs_dir.mkdir, parents=True, exist_ok=True)
    await asyncio.to_thread(os.chmod, data_root / project_id, 0o750)
    await asyncio.to_thread(os.chmod, inputs_dir, 0o750)

    ext = Path(safe_name).suffix.lower()
    hasher = hashlib.sha256()
    size_bytes = 0
    fd, tmp_name = tempfile.mkstemp(prefix=f".{safe_name}.", dir=inputs_dir)
    tmp_path = Path(tmp_name)
    os.close(fd)
    try:

        async def _stream(http: httpx.AsyncClient) -> tuple[str, str]:
            nonlocal size_bytes
            async with http.stream("GET", url, follow_redirects=True) as resp:
                resp.raise_for_status()
                final_url = str(resp.url)
                if validate_dns and final_url != url:
                    await _validate_public_https_url(final_url)
                ctype = (resp.headers.get("content-type") or "").split(";", 1)[0].strip().lower()
                if ext in _DATA_ARCHIVE_EXTENSIONS and ctype in {
                    "text/html",
                    "application/xhtml+xml",
                }:
                    raise ValueError(
                        f"unexpected HTML response ({ctype}) for binary/data file '{safe_name}'"
                    )
                cl_raw = resp.headers.get("content-length")
                if cl_raw and cl_raw.isdigit() and int(cl_raw) > max_bytes:
                    raise ValueError(
                        f"remote content-length {cl_raw} exceeds max_bytes {max_bytes}"
                    )
                out = await asyncio.to_thread(tmp_path.open, "wb")
                try:
                    async for chunk in resp.aiter_bytes(chunk_size=65_536):
                        size_bytes += len(chunk)
                        if size_bytes > max_bytes:
                            raise ValueError(f"download exceeded max_bytes limit ({max_bytes})")
                        hasher.update(chunk)
                        await asyncio.to_thread(out.write, chunk)
                finally:
                    await asyncio.to_thread(out.close)
                return final_url, ctype

        if client is None:
            async with httpx.AsyncClient(timeout=timeout_seconds) as owned:
                final_url, content_type = await _stream(owned)
        else:
            final_url, content_type = await _stream(client)

        if size_bytes == 0:
            raise ValueError("downloaded file is empty")
        digest = hasher.hexdigest()
        target_path = inputs_dir / safe_name
        await asyncio.to_thread(os.chmod, tmp_path, 0o640)
        await asyncio.to_thread(os.replace, tmp_path, target_path)

        meta = {
            "url": url,
            "final_url": final_url,
            "filename": safe_name,
            "size_bytes": size_bytes,
            "sha256": digest,
            "content_type": content_type,
            "trust_tier": trust_tier,
            "fetched_at": datetime.now(UTC).isoformat(),
        }
        meta_path = inputs_dir / f"{safe_name}.meta.json"
        meta_body = json.dumps(meta, ensure_ascii=False, indent=2) + "\n"
        await asyncio.to_thread(meta_path.write_text, meta_body, "utf-8")
        await asyncio.to_thread(os.chmod, meta_path, 0o640)
        return {
            "status": "downloaded",
            "filename": safe_name,
            "path_in_sandbox": f"/data/inputs/{safe_name}",
            "host_path": str(target_path),
            "size_bytes": size_bytes,
            "sha256": digest,
            "content_type": content_type,
            "trust_tier": trust_tier,
        }
    except BaseException:
        await asyncio.to_thread(tmp_path.unlink, missing_ok=True)
        raise


_PREVIEW_CHARS = 400
_TEXT_PREVIEW_SUFFIXES = frozenset({".csv", ".tsv", ".txt", ".md"})
_JSON_PREVIEW_SUFFIXES = frozenset({".json", ".jsonl"})


def _human_size(size: int) -> str:
    if size < 1024:
        return f"{size} B"
    value = float(size)
    for unit in ("KiB", "MiB"):
        value /= 1024
        if value < 1024:
            return f"{value:.1f} {unit}"
    return f"{value / 1024:.1f} GiB"


def _clip(text: str, limit: int = _PREVIEW_CHARS) -> str:
    text = text.replace("\x00", "")
    return text if len(text) <= limit else text[: limit - 1] + "…"


def _head_lines(path: Path, count: int) -> list[str]:
    with path.open("rb") as handle:
        raw = handle.read(4096)
    return raw.decode("utf-8", errors="replace").splitlines()[:count]


def _zip_summary(path: Path) -> str:
    with zipfile.ZipFile(path) as archive:
        entries = [i for i in archive.infolist() if not i.is_dir()]
        counts: dict[str, int] = {}
        for info in entries:
            suffix = Path(info.filename).suffix.lower() or "(none)"
            counts[suffix] = counts.get(suffix, 0) + 1
        parts = [
            f"{len(entries)} entries",
            "extensions: " + ", ".join(f"{k}={v}" for k, v in sorted(counts.items())[:10]),
            "first: " + ", ".join(i.filename[:80] for i in entries[:5]),
        ]
        by_name = {Path(i.filename).name.lower(): i for i in entries}
        previews: list[str] = []
        for key in ("structure.info", "version.info"):
            meta_info = by_name.get(key)
            if meta_info is not None:
                with archive.open(meta_info) as handle:
                    text = handle.read(1024).decode("utf-8", errors="replace")
                previews.append(f"{key}: " + " | ".join(text.splitlines()[:3]))
        inp = next((i for i in entries if i.filename.lower().endswith(".inp")), None)
        if inp is not None:
            with archive.open(inp) as handle:
                lines = handle.read(2048).decode("utf-8", errors="replace").splitlines()[:2]
            previews.append(f"{inp.filename[:80]} head: " + " | ".join(lines))
    if previews:
        parts.append(_clip("; ".join(previews)))
    return "; ".join(parts)


def _json_summary(path: Path) -> str:
    if path.suffix.lower() == ".json" and path.stat().st_size <= 5 * 1024 * 1024:
        with path.open(encoding="utf-8", errors="replace") as handle:
            document = json.load(handle)
        if isinstance(document, dict):
            return _clip("object keys: " + ", ".join(str(k) for k in list(document)[:20]))
        if isinstance(document, list):
            return f"array of {len(document)} items"
    return _clip(" | ".join(_head_lines(path, 2)))


def _summarize_file(path: Path) -> str:
    suffix = path.suffix.lower()
    if suffix in {".zip", ".inpx"} and zipfile.is_zipfile(path):
        return _zip_summary(path)
    if suffix in _TEXT_PREVIEW_SUFFIXES:
        return _clip(" | ".join(_head_lines(path, 5)))
    if suffix in _JSON_PREVIEW_SUFFIXES:
        return _json_summary(path)
    return "binary or unknown format"


def summarize_project_inputs(
    data_root: Path, project_id: str, *, max_files: int = 20
) -> list[dict[str, Any]]:
    """Bounded, safe descriptions of the files mounted at /data/inputs for planners."""
    inputs = data_root / project_id / "inputs"
    if not inputs.is_dir():
        return []
    try:
        names = sorted(p.name for p in inputs.iterdir())
    except OSError:
        return []
    result: list[dict[str, Any]] = []
    for name in names:
        path = inputs / name
        if name.endswith(".meta.json") or path.is_symlink() or not path.is_file():
            continue
        if len(result) >= max_files:
            break
        try:
            size = path.stat().st_size
        except OSError:
            continue
        entry: dict[str, Any] = {
            "sandbox_path": f"/data/inputs/{name}",
            "name": name,
            "size_bytes": size,
            "size_human": _human_size(size),
        }
        try:
            entry["summary"] = _summarize_file(path)
        except (OSError, zipfile.BadZipFile, UnicodeDecodeError, ValueError):
            entry["summary"] = "unreadable or corrupt file"
        try:
            sidecar = json.loads((inputs / f"{name}.meta.json").read_text(encoding="utf-8"))
            if isinstance(sidecar, dict) and isinstance(sidecar.get("source_url"), str):
                entry["source_url"] = sidecar["source_url"][:300]
        except (OSError, ValueError):
            pass
        result.append(entry)
    return result
