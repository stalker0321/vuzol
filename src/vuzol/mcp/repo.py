"""Read-only repository browsing, code search, and git inspection for MCP.

All operations enforce repository boundary checks, reject flag-like git refs,
pass ``safe.directory=*`` for read-only cross-UID mounts, and redact/skip
common secret files so credentials never leak over MCP.
"""

from __future__ import annotations

import asyncio
import re
from pathlib import Path, PurePosixPath
from typing import Any, Literal

_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/@~^{}-]{0,159}$")
_GLOB_RE = re.compile(r"^[A-Za-z0-9._/*?\[\]-]{1,120}$")
_MAX_OUTPUT_CHARS = 45_000
_MAX_READ_LINES = 500
_GIT_TIMEOUT_SECONDS = 15.0

_SENSITIVE_NAMES = {
    ".env",
    "secrets.env",
    "token.json",
    "auth.json",
    "google-client.json",
    "credentials.json",
    "id_rsa",
    "id_ed25519",
    "id_ecdsa",
}
_SENSITIVE_SUFFIXES = (".pem", ".key", ".p12", ".pfx", ".jks", ".kdbx")


def is_sensitive_path(raw_path: str) -> bool:
    posix = PurePosixPath(raw_path)
    parts = [part.lower() for part in posix.parts]
    if any(part == ".git" for part in parts):
        return True
    name = posix.name.lower()
    if name in _SENSITIVE_NAMES or name.startswith(".env.") or name.endswith(".env"):
        return True
    if any(name.endswith(suffix) for suffix in _SENSITIVE_SUFFIXES):
        return True
    # Source code / docs that merely mention secrets in their name stay readable.
    return any(
        token in name
        for token in ("secret", "credential", "private_key", "private-key", "service-account")
    ) and not name.endswith((".py", ".ts", ".tsx", ".js", ".md", ".txt", ".rst"))


def _validate_rel_path(raw: str, *, allow_empty: bool = False) -> str:
    cleaned = raw.strip()
    # Drop only "./" prefixes: stripping characters would turn ".env" into "env".
    while cleaned.startswith("./"):
        cleaned = cleaned[2:]
    if not cleaned or cleaned == ".":
        if allow_empty:
            return ""
        raise ValueError("path_required")
    posix = PurePosixPath(cleaned)
    if (
        posix.is_absolute()
        or "\\" in cleaned
        or "\x00" in cleaned
        or cleaned.startswith("-")
        or any(part in {"..", ".git"} for part in posix.parts)
    ):
        raise ValueError("unsafe_path")
    normalized = posix.as_posix()
    if is_sensitive_path(normalized):
        raise PermissionError("sensitive_path_blocked")
    return normalized


def _validate_ref(ref: str | None) -> str | None:
    if ref is None:
        return None
    cleaned = ref.strip()
    if not cleaned:
        return None
    if cleaned.startswith("-") or ".." in cleaned or not _REF_RE.match(cleaned):
        raise ValueError("invalid_git_ref")
    return cleaned


async def _run_git(repo_path: Path, *args: str, allow_exit_codes: tuple[int, ...] = (0,)) -> str:
    process = await asyncio.create_subprocess_exec(
        "git",
        "-c",
        "safe.directory=*",
        "--no-pager",
        "-C",
        str(repo_path),
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=_GIT_TIMEOUT_SECONDS)
    except TimeoutError:
        process.kill()
        await process.communicate()
        raise TimeoutError("git_timeout") from None
    if process.returncode not in allow_exit_codes:
        detail = stderr.decode("utf-8", errors="replace").strip()[:300]
        raise ValueError(f"git_failed: {detail or process.returncode}")
    return stdout.decode("utf-8", errors="replace")


def _worktree_file(repo_path: Path, rel: str) -> str | None:
    resolved = (repo_path / rel).resolve()
    try:
        target = resolved.relative_to(repo_path.resolve())
    except ValueError:
        raise ValueError("unsafe_path") from None
    # A symlink with a harmless name must not expose a secret file or .git.
    if is_sensitive_path(target.as_posix()):
        raise PermissionError("sensitive_path_blocked")
    if not resolved.is_file():
        return None
    return resolved.read_text(encoding="utf-8", errors="replace")


def _truncate(text: str, limit: int = _MAX_OUTPUT_CHARS) -> tuple[str, bool]:
    if len(text) <= limit:
        return text, False
    return text[:limit] + "\n... [truncated]", True


async def list_repo_files(
    repo_path: Path,
    *,
    path: str = "",
    ref: str | None = None,
    max_entries: int = 200,
) -> dict[str, Any]:
    rel = _validate_rel_path(path, allow_empty=True)
    safe_ref = _validate_ref(ref) or "HEAD"
    limit = max(1, min(max_entries, 500))
    args = ["ls-tree", "-r", "--name-only", safe_ref]
    if rel:
        args.extend(["--", rel])
    raw = await _run_git(repo_path, *args)
    files = [line for line in raw.splitlines() if line.strip() and not is_sensitive_path(line)]
    truncated = len(files) > limit
    return {
        "ref": safe_ref,
        "path": rel or ".",
        "total_files": len(files),
        "truncated": truncated,
        "files": files[:limit],
    }


async def read_repo_file(
    repo_path: Path,
    *,
    path: str,
    start_line: int = 1,
    end_line: int = 250,
    ref: str | None = None,
) -> dict[str, Any]:
    rel = _validate_rel_path(path, allow_empty=False)
    safe_ref = _validate_ref(ref)
    start = max(1, start_line)
    end = max(start, min(end_line, start + _MAX_READ_LINES - 1))
    if safe_ref is not None:
        raw = await _run_git(repo_path, "show", f"{safe_ref}:{rel}")
    else:
        local = await asyncio.to_thread(_worktree_file, repo_path, rel)
        # Fall back to HEAD when the repo is bare or the file is not checked out.
        raw = local if local is not None else await _run_git(repo_path, "show", f"HEAD:{rel}")
    lines = raw.splitlines()
    selected = lines[start - 1 : end]
    numbered = "\n".join(f"{idx}: {line}" for idx, line in enumerate(selected, start=start))
    content, truncated = _truncate(numbered)
    return {
        "path": rel,
        "ref": safe_ref or "worktree",
        "start_line": start,
        "end_line": min(end, len(lines)),
        "total_lines": len(lines),
        "truncated": truncated or end < len(lines),
        "content": content,
    }


async def search_repo_code(
    repo_path: Path,
    *,
    query: str,
    path: str = "",
    glob: str | None = None,
    ref: str | None = None,
    max_matches: int = 50,
) -> dict[str, Any]:
    cleaned_query = query.strip()
    if not cleaned_query or len(cleaned_query) > 300:
        raise ValueError("invalid_query")
    safe_ref = _validate_ref(ref) or "HEAD"
    rel = _validate_rel_path(path, allow_empty=True)
    limit = max(1, min(max_matches, 200))
    args = ["grep", "-n", "-I", "-F", "-e", cleaned_query, safe_ref]
    pathspec = rel
    if glob is not None and glob.strip():
        cleaned_glob = glob.strip()
        if cleaned_glob.startswith("-") or not _GLOB_RE.match(cleaned_glob):
            raise ValueError("invalid_glob")
        # Git ORs several pathspecs, so a path narrows the glob by prefixing it.
        pathspec = f"{rel}/{cleaned_glob}" if rel else cleaned_glob
    if pathspec:
        args.extend(["--", pathspec])
    raw = await _run_git(repo_path, *args, allow_exit_codes=(0, 1))
    matches: list[dict[str, Any]] = []
    prefix = f"{safe_ref}:"
    for line in raw.splitlines():
        if line.startswith(prefix):
            line = line[len(prefix) :]
        parts = line.split(":", 2)
        if len(parts) != 3:
            continue
        file_path, line_no, snippet = parts
        if is_sensitive_path(file_path):
            continue
        matches.append(
            {
                "path": file_path,
                "line": int(line_no) if line_no.isdigit() else 0,
                "text": snippet[:400],
            }
        )
        if len(matches) >= limit:
            break
    return {
        "ref": safe_ref,
        "query": cleaned_query,
        "count": len(matches),
        "truncated": len(matches) >= limit,
        "matches": matches,
    }


async def git_inspect(
    repo_path: Path,
    *,
    mode: Literal["log", "status", "diff", "show", "branches"] = "log",
    ref: str | None = None,
    base_ref: str | None = None,
    path: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    safe_ref = _validate_ref(ref)
    safe_base = _validate_ref(base_ref)
    safe_path = _validate_rel_path(path, allow_empty=True) if path is not None else ""
    max_items = max(1, min(limit, 50))
    if mode == "branches":
        raw = await _run_git(
            repo_path,
            "for-each-ref",
            f"--count={max_items}",
            "--sort=-committerdate",
            "--format=%(refname:short)\t%(objectname:short)\t%(committerdate:iso8601)\t%(subject)",
            "refs/heads",
        )
        branches = []
        for line in raw.splitlines():
            parts = line.split("\t", 3)
            if len(parts) == 4:
                branches.append(
                    {
                        "branch": parts[0],
                        "commit": parts[1],
                        "date": parts[2],
                        "subject": parts[3],
                    }
                )
        return {"mode": "branches", "branches": branches}
    if mode == "status":
        # Stay read-only: no index refresh, and no repository-configured monitor hook.
        args = [
            "-c",
            "core.fsmonitor=false",
            "--no-optional-locks",
            "status",
            "--porcelain=v1",
            "--branch",
            "-z",
        ]
        if safe_path:
            args.extend(["--", safe_path])
        raw = await _run_git(repo_path, *args)
        text, truncated = _truncate(_redact_sensitive_status(raw))
        return {"mode": "status", "truncated": truncated, "output": text}
    if mode == "log":
        target = safe_ref or "HEAD"
        args = [
            "log",
            f"-n{max_items}",
            "--pretty=format:%H\t%h\t%ci\t%an\t%s",
            target,
        ]
        if safe_path:
            args.extend(["--", safe_path])
        raw = await _run_git(repo_path, *args)
        commits = []
        for line in raw.splitlines():
            parts = line.split("\t", 4)
            if len(parts) == 5:
                commits.append(
                    {
                        "sha": parts[0],
                        "short_sha": parts[1],
                        "date": parts[2],
                        "author": parts[3],
                        "subject": parts[4],
                    }
                )
        return {"mode": "log", "ref": target, "commits": commits}
    if mode == "show":
        target = safe_ref or "HEAD"
        args = ["show", "--stat", "--patch", target]
        if safe_path:
            args.extend(["--", safe_path])
        raw = await _run_git(repo_path, *args)
        text, truncated = _truncate(_redact_sensitive_diff(raw))
        return {"mode": "show", "ref": target, "truncated": truncated, "output": text}
    if mode == "diff":
        target = safe_ref or "HEAD"
        spec = f"{safe_base}...{target}" if safe_base else f"{target}~1..{target}"
        args = ["diff", "--stat", "--patch", spec]
        if safe_path:
            args.extend(["--", safe_path])
        raw = await _run_git(repo_path, *args)
        text, truncated = _truncate(_redact_sensitive_diff(raw))
        return {
            "mode": "diff",
            "base_ref": safe_base,
            "ref": target,
            "truncated": truncated,
            "output": text,
        }
    raise ValueError("unsupported_git_mode")


def _redact_sensitive_status(porcelain: str) -> str:
    """Drop entries for sensitive files from NUL-separated porcelain v1 output."""
    out: list[str] = []
    fields = iter(porcelain.split("\0"))
    for entry in fields:
        if not entry:
            continue
        if entry.startswith("## "):
            out.append(entry)
            continue
        state, paths = entry[:2], [entry[3:]]
        # A rename or copy carries its source path in the following field.
        if "R" in state or "C" in state:
            paths.append(next(fields, ""))
        if not any(is_sensitive_path(p) for p in paths):
            out.append(f"{state} {' <- '.join(paths)}")
    return "\n".join(out)


def _redact_sensitive_diff(patch: str) -> str:
    """Drop patch hunks belonging to sensitive files."""
    out: list[str] = []
    skipping = False
    for line in patch.splitlines():
        if line.startswith("diff --git "):
            parts = line.split()
            paths = [p.removeprefix("a/").removeprefix("b/") for p in parts[2:4]]
            skipping = any(is_sensitive_path(p) for p in paths)
            if skipping:
                out.append(f"{line} [redacted sensitive file]")
                continue
        if not skipping:
            out.append(line)
    return "\n".join(out)
