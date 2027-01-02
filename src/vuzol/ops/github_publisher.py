"""Isolated GitHub private-repository publisher and Actions CI sync."""
# ruff: noqa: RUF001

from __future__ import annotations

import asyncio
import io
import os
import re
import shutil
import stat
import tempfile
import uuid
import zipfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from vuzol.execution.secret_patterns import REJECTED_SECRET_PATTERNS, redact_text

GITHUB_PUBLISH_DESTINATION = "github_publish"
REPO_NAME_PATTERN = re.compile(r"^[a-z][a-z0-9-]{1,79}$")
_COMMIT_SHA_PATTERN = re.compile(r"^[0-9a-f]{40,64}$")
_ALLOWED_PUSH_BRANCHES = frozenset({"main", "ci"})
_COMPILED_SECRET_PATTERNS = tuple(re.compile(p) for p in REJECTED_SECRET_PATTERNS)
_SAFE_SEGMENT = re.compile(r"[^A-Za-z0-9._-]+")
_ISO_TIMESTAMP_PREFIX = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\s*")
_POST_CLEANUP_MARKER = re.compile(
    r"(?:Post job cleanup\.|##\[group\]Post |Post Run |Cleaning up orphan processes)"
)
_CI_ERROR_MARKER = re.compile(
    r"(?:##\[error\]|FAILURE:\s*Build failed|>\s*Task\s+:.*FAILED|(?:Exception|Error):)"
)
_API_HEADERS = {
    "Accept": "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28",
    "User-Agent": "vuzol-github-publisher/1.0",
}


class GitHubPublishError(RuntimeError):
    """Domain error with stable machine code for GitHub publishing and CI sync."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


class GitHubRepoUnknownError(GitHubPublishError):
    """Repository exists remotely in an ambiguous state requiring owner decision."""


@dataclass(frozen=True, slots=True)
class ActionsSyncResult:
    run_id: int | None
    status: str
    conclusion: str | None
    summary: str
    artifacts: tuple[str, ...] = ()
    html_url: str | None = None


def extract_ci_failure_excerpt(
    raw_log: str, *, failed_steps: Sequence[str] = (), max_chars: int = 3000
) -> str:
    """Drop post-job cleanup noise and extract failing step and error context."""
    cleaned = redact_text(raw_log)
    lines: list[str] = []
    for raw_line in cleaned.splitlines():
        line = _ISO_TIMESTAMP_PREFIX.sub("", raw_line)
        if _POST_CLEANUP_MARKER.search(line):
            break
        lines.append(line)

    hits = [idx for idx, line in enumerate(lines) if _CI_ERROR_MARKER.search(line)]
    if hits:
        selected_indices: list[int] = []
        seen: set[int] = set()
        for hit in hits:
            start = max(0, hit - 12)
            end = min(len(lines), hit + 7)
            for idx in range(start, end):
                if idx not in seen:
                    seen.add(idx)
                    selected_indices.append(idx)
        body = "\n".join(lines[idx] for idx in selected_indices)
    else:
        body = "\n".join(lines)

    header = f"Failed step(s): {', '.join(failed_steps)}\n" if failed_steps else ""
    budget = max(200, max_chars - len(header))
    if len(body) > budget:
        body = body[-budget:]
    return (header + body).strip()


def validate_repo_name(value: object) -> str:
    if not isinstance(value, str):
        raise GitHubPublishError("github_repo_name_invalid", "Repository name must be a string")
    cleaned = value.strip()
    if not REPO_NAME_PATTERN.fullmatch(cleaned):
        raise GitHubPublishError(
            "github_repo_name_invalid",
            "Repository name must match ^[a-z][a-z0-9-]{1,79}$",
        )
    return cleaned


def _safe_segment(raw: str, *, fallback: str = "artifact") -> str:
    cleaned = _SAFE_SEGMENT.sub("_", raw).strip("._-")
    return cleaned[:80] or fallback


async def _run_git(repository: Path, *args: str) -> tuple[int, bytes, bytes]:
    safe_dir = str(await asyncio.to_thread(repository.resolve))
    proc = await asyncio.create_subprocess_exec(
        "git",
        "-c",
        f"safe.directory={safe_dir}",
        "-C",
        str(repository),
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    return proc.returncode or 0, stdout, stderr


async def resolve_branch_commit(repository: Path, branch: str) -> str:
    code, stdout, _ = await _run_git(
        repository, "rev-parse", "--verify", "--quiet", f"{branch}^{{commit}}"
    )
    if code != 0:
        raise GitHubPublishError("github_commit_missing", f"Branch or ref not found: {branch}")
    sha = stdout.decode("utf-8", errors="replace").strip()
    if not _COMMIT_SHA_PATTERN.fullmatch(sha):
        raise GitHubPublishError("github_commit_missing", "Invalid resolved commit SHA")
    return sha


async def git_tree_stats(repository: Path, commit_sha: str) -> tuple[int, int]:
    code, count_out, _ = await _run_git(repository, "rev-list", "--count", commit_sha)
    commits = int(count_out.decode("utf-8").strip()) if code == 0 else 0
    code, tree_out, _ = await _run_git(repository, "ls-tree", "-r", "--name-only", commit_sha)
    files = len([line for line in tree_out.splitlines() if line.strip()]) if code == 0 else 0
    return commits, files


async def repo_has_workflows(repository: Path, commit_sha: str) -> bool:
    code, out, _ = await _run_git(
        repository, "ls-tree", "-r", "--name-only", commit_sha, "--", ".github/workflows"
    )
    if code != 0:
        return False
    return any(
        line.decode("utf-8", errors="replace").strip().endswith((".yml", ".yaml"))
        for line in out.splitlines()
    )


async def scan_git_commits_for_secrets(
    repository: Path, commit_sha: str, *, since_sha: str | None = None
) -> str | None:
    """Scan added lines in commits up to commit_sha; never return matched secret values."""
    rev_spec = commit_sha
    if since_sha and since_sha != commit_sha:
        # Verify since_sha is still an ancestor; otherwise scan full history to commit_sha.
        code, _, _ = await _run_git(
            repository, "merge-base", "--is-ancestor", since_sha, commit_sha
        )
        if code == 0:
            rev_spec = f"{since_sha}..{commit_sha}"
    elif since_sha == commit_sha:
        return None

    code, rev_out, _ = await _run_git(repository, "rev-list", rev_spec)
    if code != 0:
        raise GitHubPublishError("github_scan_failed", "Failed to enumerate git commits")
    commits = [line.decode("utf-8").strip() for line in rev_out.splitlines() if line.strip()]
    for sha in commits:
        diff_code, patch_bytes, _ = await _run_git(
            repository, "diff-tree", "--no-commit-id", "-p", "--root", sha
        )
        if diff_code != 0:
            raise GitHubPublishError("github_scan_failed", f"Failed to inspect commit {sha[:7]}")
        text = patch_bytes.decode("utf-8", errors="replace")
        for line in text.splitlines():
            if not line.startswith("+") or line.startswith("+++"):
                continue
            added = line[1:]
            for pattern in _COMPILED_SECRET_PATTERNS:
                if pattern.search(added):
                    return f"обнаружен потенциальный секрет в коммите {sha[:7]}"
    return None


def _request_marker(request_id: uuid.UUID) -> str:
    return f"[vuzol:{request_id.hex[:12]}]"


def _tagged_description(description: str, request_id: uuid.UUID) -> str:
    marker = _request_marker(request_id)
    clean = " ".join(description.split())
    limit = 250 - len(marker) - 1
    if not clean:
        return marker
    if len(clean) > limit:
        clean = clean[: max(0, limit - 1)].rstrip() + "…"
    return f"{clean} {marker}"


def _safe_extract_zip(zip_bytes: bytes, destination: Path, *, max_bytes: int) -> list[str]:
    destination.mkdir(parents=True, exist_ok=True)
    os.chmod(destination, 0o755)  # noqa: S103 - readable by executor delivery
    dest_resolved = destination.resolve(strict=True)
    total = 0
    saved: list[str] = []
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue
            if stat.S_ISLNK(info.external_attr >> 16):
                raise GitHubPublishError("github_artifact_unsafe", "Symlinks in artifact zip")
            raw_name = info.filename.replace("\\", "/")
            if not raw_name or raw_name.startswith("/"):
                raise GitHubPublishError("github_artifact_unsafe", "Unsafe path in artifact zip")
            parts = [p for p in raw_name.split("/") if p and p != "."]
            if not parts or any(p == ".." for p in parts) or any("\x00" in p for p in parts):
                raise GitHubPublishError("github_artifact_unsafe", "Traversal in artifact zip")
            total += info.file_size
            if total > max_bytes:
                raise GitHubPublishError("github_artifact_too_large", "Artifact exceeds size limit")
            target = (dest_resolved / Path(*parts)).resolve()
            if not target.is_relative_to(dest_resolved):
                raise GitHubPublishError("github_artifact_unsafe", "Escaping path in artifact zip")
            target.parent.mkdir(parents=True, exist_ok=True)
            for parent in target.parents:
                if parent == dest_resolved:
                    break
                os.chmod(parent, 0o755)  # noqa: S103 - readable by executor delivery
            data = zf.read(info)
            if len(data) > max_bytes:
                raise GitHubPublishError("github_artifact_too_large", "Artifact entry too large")
            target.write_bytes(data)
            os.chmod(target, 0o644)
            saved.append(Path(*parts).as_posix())
    return saved


class GitHubApiClient:
    """Async GitHub REST client holding token only in memory per request."""

    def __init__(
        self,
        *,
        api_base_url: str = "https://api.github.com",
        token_file: Path = Path("/var/lib/vuzol/secrets/github-publisher.token"),
        token: str | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = api_base_url.rstrip("/")
        self._token_file = token_file
        self._token = token
        self._transport = transport

    def _read_token(self) -> str:
        if self._token is not None:
            tok = self._token.strip()
            if tok:
                return tok
            raise GitHubPublishError("github_token_missing", "GitHub token is empty")
        try:
            tok = self._token_file.read_text(encoding="utf-8").strip()
        except OSError as error:
            raise GitHubPublishError("github_token_missing", "GitHub token file missing") from error
        if not tok:
            raise GitHubPublishError("github_token_missing", "GitHub token file is empty")
        return tok

    def _client(self, *, authenticated: bool = True) -> httpx.AsyncClient:
        headers = dict(_API_HEADERS)
        if authenticated:
            headers["Authorization"] = f"Bearer {self._read_token()}"
        kwargs: dict[str, Any] = {
            "headers": headers,
            "timeout": httpx.Timeout(30.0, connect=10.0),
        }
        if self._transport is not None:
            kwargs["transport"] = self._transport
        return httpx.AsyncClient(**kwargs)

    async def create_private_repo(
        self,
        owner: str,
        name: str,
        description: str,
        *,
        is_org: bool = False,
        request_id: uuid.UUID,
    ) -> dict[str, Any]:
        repo_name = validate_repo_name(name)
        marker = _request_marker(request_id)
        endpoint = (
            f"{self._base_url}/orgs/{owner}/repos" if is_org else f"{self._base_url}/user/repos"
        )
        payload = {
            "name": repo_name,
            "description": _tagged_description(description, request_id),
            "private": True,
            "auto_init": False,
        }
        async with self._client() as client:
            try:
                resp = await client.post(endpoint, json=payload)
            except httpx.HTTPError:
                return await self._adopt_or_fail(client, owner, repo_name, marker)

            if resp.status_code in {200, 201}:
                data = resp.json()
                if data.get("private") is not True:
                    raise GitHubPublishError(
                        "github_repo_not_private", "GitHub returned non-private repository"
                    )
                return dict(data)
            if resp.status_code in {401, 403}:
                raise GitHubPublishError(
                    "github_auth_failed",
                    f"GitHub rejected repository creation (HTTP {resp.status_code})",
                )
            if resp.status_code in {422, 409} or resp.status_code >= 500:
                return await self._adopt_or_fail(client, owner, repo_name, marker)
            raise GitHubPublishError(
                "github_api_failed", f"GitHub API error HTTP {resp.status_code}"
            )

    async def _adopt_or_fail(
        self, client: httpx.AsyncClient, owner: str, repo_name: str, marker: str
    ) -> dict[str, Any]:
        try:
            lookup = await client.get(f"{self._base_url}/repos/{owner}/{repo_name}")
        except httpx.HTTPError as error:
            raise GitHubRepoUnknownError(
                "github_repo_unknown", "GitHub repository creation outcome is unknown"
            ) from error
        if lookup.status_code != 200:
            raise GitHubPublishError(
                "github_api_failed",
                f"GitHub repository creation failed and lookup returned HTTP {lookup.status_code}",
            )
        repo = lookup.json()
        desc = str(repo.get("description") or "")
        if repo.get("private") is True and int(repo.get("size", 1)) == 0 and marker in desc:
            return dict(repo)
        raise GitHubRepoUnknownError(
            "github_repo_unknown",
            f"Repository {owner}/{repo_name} already exists and does not match this request",
        )

    async def push_commit(
        self,
        repository: Path,
        clone_url: str,
        commit_sha: str,
        *,
        branch: str = "main",
    ) -> None:
        if branch not in _ALLOWED_PUSH_BRANCHES:
            raise GitHubPublishError("github_branch_invalid", "Unsupported target branch")
        if not _COMMIT_SHA_PATTERN.fullmatch(commit_sha):
            raise GitHubPublishError("github_commit_missing", "Invalid commit SHA")
        if self._token is None and not await asyncio.to_thread(self._token_file.is_file):
            raise GitHubPublishError("github_token_missing", "GitHub token file missing")

        tmpdir = tempfile.mkdtemp(prefix="vuzol-gh-askpass-")
        os.chmod(tmpdir, 0o700)
        try:
            token_path = self._token_file
            if self._token is not None:
                token_path = Path(tmpdir) / "tok"
                token_path.write_text(self._token, encoding="utf-8")
                os.chmod(token_path, 0o600)
            askpass = Path(tmpdir) / "askpass.sh"
            askpass.write_text(
                "#!/bin/sh\n"
                'case "$1" in\n'
                "  *Username*) printf 'x-access-token\\n' ;;\n"
                '  *) tr -d "\\r\\n" < "$VUZOL_GH_TOKEN_FILE" ;;\n'
                "esac\n",
                encoding="utf-8",
            )
            os.chmod(askpass, 0o700)
            env = {
                **os.environ,
                "GIT_TERMINAL_PROMPT": "0",
                "GIT_ASKPASS": str(askpass),
                "VUZOL_GH_TOKEN_FILE": str(token_path),
            }
            safe_dir = str(await asyncio.to_thread(repository.resolve))
            proc = await asyncio.create_subprocess_exec(
                "git",
                "-c",
                f"safe.directory={safe_dir}",
                "-C",
                str(repository),
                "push",
                clone_url,
                f"{commit_sha}:refs/heads/{branch}",
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            _stdout, stderr = await proc.communicate()
            if proc.returncode != 0:
                raw_err = redact_text(stderr.decode("utf-8", errors="replace").strip())
                if any(
                    hint in raw_err.lower()
                    for hint in ("non-fast-forward", "fetch first", "rejected")
                ):
                    raise GitHubPublishError("remote_diverged", raw_err[:400])
                raise GitHubPublishError("github_push_failed", raw_err[:400] or "git push failed")
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)

    async def _download_redirect_safe(self, client: httpx.AsyncClient, url: str) -> httpx.Response:
        resp = await client.get(url, follow_redirects=False)
        if resp.status_code in {301, 302, 303, 307, 308}:
            location = resp.headers.get("location")
            if not location:
                raise GitHubPublishError("github_api_failed", "Redirect missing Location header")
            async with self._client(authenticated=False) as anon:
                return await anon.get(location, follow_redirects=True)
        return resp

    async def sync_actions_run(
        self,
        owner: str,
        repo_name: str,
        *,
        commit_sha: str,
        data_root: Path,
        project_id: str,
        artifact_max_bytes: int,
    ) -> ActionsSyncResult:
        async with self._client() as client:
            runs_resp = await client.get(
                f"{self._base_url}/repos/{owner}/{repo_name}/actions/runs",
                params={"head_sha": commit_sha, "per_page": "5"},
            )
            if runs_resp.status_code != 200:
                raise GitHubPublishError(
                    "github_ci_failed",
                    f"Failed to query GitHub Actions runs (HTTP {runs_resp.status_code})",
                )
            runs = runs_resp.json().get("workflow_runs") or []
            if not runs:
                return ActionsSyncResult(
                    run_id=None,
                    status="queued",
                    conclusion=None,
                    summary="Ожидаю запуска GitHub Actions…",
                )
            run = runs[0]
            run_id = int(run["id"])
            status = str(run.get("status") or "unknown")
            conclusion = str(run["conclusion"]) if run.get("conclusion") is not None else None
            html_url = str(run.get("html_url") or "") or None
            if status != "completed":
                return ActionsSyncResult(
                    run_id=run_id,
                    status=status,
                    conclusion=None,
                    summary=f"Сборка выполняется ({status})…",
                    html_url=html_url,
                )

            if conclusion == "success":
                arts_resp = await client.get(
                    f"{self._base_url}/repos/{owner}/{repo_name}/actions/runs/{run_id}/artifacts"
                )
                saved_paths: list[str] = []
                if arts_resp.status_code == 200:
                    artifacts = arts_resp.json().get("artifacts") or []
                    ci_root = data_root / project_id / "outputs" / "ci" / str(run_id)
                    for art in artifacts:
                        if art.get("expired"):
                            continue
                        size = int(art.get("size_in_bytes", 0))
                        if size <= 0 or size > artifact_max_bytes:
                            continue
                        dl_url = str(art.get("archive_download_url") or "")
                        if not dl_url:
                            continue
                        dl_resp = await self._download_redirect_safe(client, dl_url)
                        if dl_resp.status_code != 200:
                            continue
                        art_name = _safe_segment(str(art.get("name") or "artifact"))
                        extracted = _safe_extract_zip(
                            dl_resp.content,
                            ci_root / art_name,
                            max_bytes=artifact_max_bytes,
                        )
                        for rel in extracted:
                            saved_paths.append(f"ci/{run_id}/{art_name}/{rel}")
                summary = (
                    f"Сборка успешна; артефактов: {len(saved_paths)}"
                    if saved_paths
                    else "Сборка успешна (артефактов нет)"
                )
                return ActionsSyncResult(
                    run_id=run_id,
                    status=status,
                    conclusion=conclusion,
                    summary=summary,
                    artifacts=tuple(saved_paths),
                    html_url=html_url,
                )

            # Failure path: pull logs from failing jobs.
            jobs_resp = await client.get(
                f"{self._base_url}/repos/{owner}/{repo_name}/actions/runs/{run_id}/jobs"
            )
            log_snippets: list[str] = []
            if jobs_resp.status_code == 200:
                jobs = jobs_resp.json().get("jobs") or []
                failed_jobs = [
                    j for j in jobs if j.get("conclusion") not in {None, "success", "skipped"}
                ]
                for job in failed_jobs[:2]:
                    job_id = job.get("id")
                    job_name = str(job.get("name") or "job")
                    failed_steps = [
                        str(step.get("name"))
                        for step in (job.get("steps") or [])
                        if isinstance(step, dict)
                        and step.get("conclusion") not in {None, "success", "skipped"}
                        and step.get("name")
                    ]
                    if not job_id:
                        continue
                    logs_resp = await self._download_redirect_safe(
                        client,
                        f"{self._base_url}/repos/{owner}/{repo_name}/actions/jobs/{job_id}/logs",
                    )
                    if logs_resp.status_code == 200:
                        excerpt = extract_ci_failure_excerpt(
                            logs_resp.text, failed_steps=failed_steps
                        )
                        log_snippets.append(f"[{job_name}]\n{excerpt}")
                    else:
                        step_note = (
                            f"Failed step(s): {', '.join(failed_steps)} · " if failed_steps else ""
                        )
                        log_snippets.append(
                            f"[{job_name}]\n{step_note}"
                            f"логи недоступны (HTTP {logs_resp.status_code})"
                        )
            summary = "\n\n".join(log_snippets) or f"Сборка завершилась со статусом: {conclusion}"
            return ActionsSyncResult(
                run_id=run_id,
                status=status,
                conclusion=conclusion,
                summary=summary[:3500],
                html_url=html_url,
            )
