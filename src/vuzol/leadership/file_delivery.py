"""Project-lead delivery of repository or data-output files to the owner."""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import secrets
import shutil
import tempfile
import urllib.parse
import uuid
import zipfile
from collections.abc import Mapping
from pathlib import Path, PurePosixPath
from typing import Any

from vuzol.discussion.domain import DomainError
from vuzol.execution.paths import PathViolation, contained, trusted_root
from vuzol.leadership.persistence import ManagedGoal
from vuzol.storage.unit_of_work import UnitOfWork
from vuzol.telegram.projections import enqueue_chat_notice

DEFAULT_DOWNLOADS_ROOT = Path("/srv/vuzol/downloads")
DEFAULT_DOWNLOADS_BASE_URL = "https://hryshyn.dev/download"
DEFAULT_TELEGRAM_FILE_MAX_BYTES = 45 * 1024 * 1024
DEFAULT_DOWNLOAD_FILE_MAX_BYTES = 500 * 1024 * 1024
_CHUNK_BYTES = 1024 * 1024
_CAPTION_MAX_CHARS = 900
_UNSAFE_FILENAME_CHARS = re.compile(r'[\x00-\x1f\x7f<>:"/\\|?*]+')


def _normalize_rel_path(raw: object) -> PurePosixPath:
    if raw is None:
        return PurePosixPath(".")
    text = str(raw).strip()
    if not text or text == ".":
        return PurePosixPath(".")
    if "\x00" in text or "\\" in text or text.startswith("/"):
        raise DomainError("deliver_file_path_invalid", "Relative POSIX path is required")
    parts: list[str] = []
    for part in text.split("/"):
        if not part or part == ".":
            continue
        if part in {"..", ".git"}:
            raise DomainError("deliver_file_path_invalid", "Unsafe path component")
        parts.append(part)
    if not parts:
        return PurePosixPath(".")
    return PurePosixPath(*parts)


def _sanitize_filename(
    requested: object,
    *,
    rel_path: PurePosixPath,
    project_id: str,
    as_archive: bool,
) -> str:
    if isinstance(requested, str) and requested.strip():
        candidate = PurePosixPath(requested.strip().replace("\\", "/")).name
    elif rel_path == PurePosixPath("."):
        candidate = project_id
    else:
        candidate = rel_path.name
    cleaned = _UNSAFE_FILENAME_CHARS.sub("_", candidate).strip(" .")
    if not cleaned or cleaned in {".", ".."}:
        cleaned = project_id or "artifact"
    if len(cleaned) > 120:
        stem, dot, ext = cleaned.rpartition(".")
        cleaned = f"{stem[: 120 - len(ext) - 1]}.{ext}" if dot and len(ext) <= 16 else cleaned[:120]
    if as_archive and not cleaned.lower().endswith(".zip"):
        cleaned = f"{cleaned[:116]}.zip"
    return cleaned


def _format_size(size_bytes: int) -> str:
    if size_bytes < 1024:
        return f"{size_bytes} Б"
    if size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.1f} КБ"
    return f"{size_bytes / (1024 * 1024):.1f} МБ"


async def _run_git(repository: Path, *args: str) -> tuple[int, bytes, bytes]:
    proc = await asyncio.create_subprocess_exec(
        "git",
        "-C",
        str(repository),
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout, stderr = await proc.communicate()
    return proc.returncode or 0, stdout, stderr


async def _stream_git_to_file(
    repository: Path,
    args: tuple[str, ...],
    destination: Path,
    *,
    max_bytes: int,
) -> int:
    proc = await asyncio.create_subprocess_exec(
        "git",
        "-C",
        str(repository),
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    assert proc.stdout is not None
    assert proc.stderr is not None
    written = 0
    try:
        with destination.open("wb") as handle:
            while True:
                chunk = await proc.stdout.read(_CHUNK_BYTES)
                if not chunk:
                    break
                written += len(chunk)
                if written > max_bytes:
                    proc.kill()
                    await proc.wait()
                    raise DomainError("deliver_file_too_large", "File exceeds maximum size")
                handle.write(chunk)
    except BaseException:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        raise
    stderr = await proc.stderr.read()
    code = await proc.wait()
    if code != 0:
        msg = stderr.decode("utf-8", errors="replace").strip() or "git command failed"
        raise DomainError("deliver_file_not_found", msg)
    if written <= 0:
        raise DomainError("deliver_file_empty", "Delivered file is empty")
    return written


async def _resolve_git_ref(repository: Path, goal: ManagedGoal) -> str:
    candidates: list[str] = []
    for ref in (goal.integration_branch, "main", "HEAD"):
        if ref and ref not in candidates:
            candidates.append(ref)
    for ref in candidates:
        code, _, _ = await _run_git(
            repository, "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"
        )
        if code == 0:
            return ref
    raise DomainError("deliver_file_not_found", "Repository has no commits to deliver")


async def _stage_from_repo(
    repository: Path | None,
    goal: ManagedGoal,
    rel_path: PurePosixPath,
    *,
    archive: bool,
    requested_filename: object,
    stage_dir: Path,
    max_bytes: int,
) -> tuple[Path, str, int]:
    if repository is None or not await asyncio.to_thread(repository.is_dir):
        raise DomainError("deliver_file_not_found", "Project repository is unavailable")
    ref = await _resolve_git_ref(repository, goal)
    if rel_path == PurePosixPath("."):
        is_tree = True
    else:
        code, stdout, _ = await _run_git(
            repository, "cat-file", "-t", f"{ref}:{rel_path.as_posix()}"
        )
        if code != 0:
            raise DomainError("deliver_file_not_found", "Path not found in project repository")
        obj_type = stdout.decode("utf-8", errors="replace").strip()
        if obj_type == "tree":
            is_tree = True
        elif obj_type == "blob":
            is_tree = False
        else:
            raise DomainError("deliver_file_not_found", "Unsupported git object type")
    as_archive = is_tree or archive
    safe_name = _sanitize_filename(
        requested_filename,
        rel_path=rel_path,
        project_id=goal.project_id,
        as_archive=as_archive,
    )
    staged_file = stage_dir / "payload.bin"
    if as_archive:
        args = ["archive", "--format=zip", ref]
        if rel_path != PurePosixPath("."):
            args.extend(["--", rel_path.as_posix()])
        size_bytes = await _stream_git_to_file(
            repository, tuple(args), staged_file, max_bytes=max_bytes
        )
        return staged_file, safe_name, size_bytes

    code, size_out, _ = await _run_git(repository, "cat-file", "-s", f"{ref}:{rel_path.as_posix()}")
    if code != 0:
        raise DomainError("deliver_file_not_found", "File not found in project repository")
    blob_size = int(size_out.decode("utf-8").strip())
    if blob_size <= 0:
        raise DomainError("deliver_file_empty", "Delivered file is empty")
    if blob_size > max_bytes:
        raise DomainError("deliver_file_too_large", "File exceeds maximum allowed size")
    size_bytes = await _stream_git_to_file(
        repository,
        ("show", f"{ref}:{rel_path.as_posix()}"),
        staged_file,
        max_bytes=max_bytes,
    )
    return staged_file, safe_name, size_bytes


def _zip_outputs_target(
    outputs_root: Path,
    target: Path,
    destination: Path,
    *,
    max_bytes: int,
) -> int:
    files_added = 0
    with zipfile.ZipFile(destination, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        if target.is_file():
            if target.is_symlink():
                raise DomainError("deliver_file_path_invalid", "Symlinks are prohibited")
            contained(outputs_root, target, must_exist=True)
            zf.write(target, arcname=target.name)
            files_added = 1
        else:
            for dirpath, dirnames, filenames in os.walk(target, followlinks=False):
                current_dir = Path(dirpath)
                for dirname in dirnames:
                    if (current_dir / dirname).is_symlink():
                        raise DomainError("deliver_file_path_invalid", "Symlinks are prohibited")
                for fname in sorted(filenames):
                    file_path = current_dir / fname
                    if file_path.is_symlink():
                        raise DomainError("deliver_file_path_invalid", "Symlinks are prohibited")
                    resolved = contained(outputs_root, file_path, must_exist=True)
                    arcname = resolved.relative_to(target).as_posix()
                    zf.write(resolved, arcname=arcname)
                    files_added += 1
                    if destination.exists() and destination.stat().st_size > max_bytes:
                        raise DomainError("deliver_file_too_large", "Archive exceeds maximum size")
    if files_added == 0:
        raise DomainError("deliver_file_empty", "Directory contains no files")
    size_bytes = destination.stat().st_size
    if size_bytes <= 0:
        raise DomainError("deliver_file_empty", "Archive is empty")
    if size_bytes > max_bytes:
        raise DomainError("deliver_file_too_large", "Archive exceeds maximum size")
    return size_bytes


def _stage_from_outputs(
    data_root: Path | None,
    goal: ManagedGoal,
    rel_path: PurePosixPath,
    *,
    archive: bool,
    requested_filename: object,
    stage_dir: Path,
    max_bytes: int,
) -> tuple[Path, str, int]:
    if data_root is None:
        raise DomainError("deliver_file_not_found", "Project data directory is unavailable")
    outputs_root = data_root / goal.project_id / "outputs"
    if not outputs_root.exists():
        raise DomainError("deliver_file_not_found", "Project outputs directory does not exist")
    try:
        trusted_outputs = trusted_root(outputs_root, create=False)
        if rel_path == PurePosixPath("."):
            target = trusted_outputs
        else:
            target = contained(
                trusted_outputs, trusted_outputs / rel_path.as_posix(), must_exist=True
            )
    except PathViolation as error:
        raise DomainError("deliver_file_path_invalid", str(error)) from error
    except FileNotFoundError as error:
        raise DomainError("deliver_file_not_found", "Output path not found") from error

    if not target.is_dir() and not target.is_file():
        raise DomainError("deliver_file_not_found", "Target is neither file nor directory")
    as_archive = target.is_dir() or archive
    safe_name = _sanitize_filename(
        requested_filename,
        rel_path=rel_path,
        project_id=goal.project_id,
        as_archive=as_archive,
    )
    staged_file = stage_dir / "payload.bin"
    if as_archive:
        size_bytes = _zip_outputs_target(trusted_outputs, target, staged_file, max_bytes=max_bytes)
        return staged_file, safe_name, size_bytes

    size_bytes = target.stat().st_size
    if size_bytes <= 0:
        raise DomainError("deliver_file_empty", "Delivered file is empty")
    if size_bytes > max_bytes:
        raise DomainError("deliver_file_too_large", "File exceeds maximum allowed size")
    shutil.copyfile(target, staged_file)
    return staged_file, safe_name, size_bytes


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(_CHUNK_BYTES)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _install_file(staged_file: Path, dest_dir: Path, filename: str, *, base_root: Path) -> Path:
    base_root.mkdir(parents=True, exist_ok=True)
    os.chmod(base_root, 0o755)  # noqa: S103 - readable by Caddy and delivery container
    dest_dir.mkdir(parents=True, exist_ok=True)
    os.chmod(dest_dir, 0o755)  # noqa: S103 - readable by Caddy and delivery container
    dest_file = dest_dir / filename
    shutil.move(str(staged_file), str(dest_file))
    os.chmod(dest_file, 0o644)
    return dest_file


async def deliver_project_file(
    uow: UnitOfWork,
    goal: ManagedGoal,
    payload: Mapping[str, Any],
    *,
    repository: Path | None,
    data_root: Path | None,
    artifact_root: Path,
    downloads_root: Path = DEFAULT_DOWNLOADS_ROOT,
    downloads_base_url: str = DEFAULT_DOWNLOADS_BASE_URL,
    telegram_file_max_bytes: int = DEFAULT_TELEGRAM_FILE_MAX_BYTES,
    download_file_max_bytes: int = DEFAULT_DOWNLOAD_FILE_MAX_BYTES,
) -> dict[str, Any]:
    """Package or copy a project file and enqueue Telegram document or 24h download link."""
    if goal.source_chat_id is None or goal.source_thread_id is None:
        raise DomainError("deliver_file_topic_missing", "Goal has no Telegram topic")

    source = str(payload.get("source") or "").strip()
    if source not in {"repo", "outputs"}:
        raise DomainError("deliver_file_path_invalid", "Invalid file delivery source")
    rel_path = _normalize_rel_path(payload.get("path"))
    archive = bool(payload.get("archive", False))
    raw_caption = payload.get("caption")
    caption = (
        raw_caption.strip()[:_CAPTION_MAX_CHARS]
        if isinstance(raw_caption, str) and raw_caption.strip()
        else ""
    )

    with tempfile.TemporaryDirectory(prefix="vuzol-deliver-") as tmp:
        stage_dir = Path(tmp)
        if source == "repo":
            staged_file, safe_name, size_bytes = await _stage_from_repo(
                repository,
                goal,
                rel_path,
                archive=archive,
                requested_filename=payload.get("filename"),
                stage_dir=stage_dir,
                max_bytes=download_file_max_bytes,
            )
        else:
            staged_file, safe_name, size_bytes = _stage_from_outputs(
                data_root,
                goal,
                rel_path,
                archive=archive,
                requested_filename=payload.get("filename"),
                stage_dir=stage_dir,
                max_bytes=download_file_max_bytes,
            )

        sha256 = _sha256_file(staged_file)
        if size_bytes <= telegram_file_max_bytes:
            deliveries_root = artifact_root / "deliveries"
            delivery_id = uuid.uuid4().hex
            dest_dir = deliveries_root / delivery_id
            _install_file(staged_file, dest_dir, safe_name, base_root=deliveries_root)
            rel_delivery = f"deliveries/{delivery_id}/{safe_name}"
            await uow.outbox.enqueue(
                destination="telegram",
                operation_type="send_message",
                entity_type="managed_goal",
                entity_id=goal.id,
                idempotency_key=f"lead:file:{goal.id}:{uuid.uuid4()}",
                payload={
                    "role": "lead_file_delivery",
                    "chat_id": goal.source_chat_id,
                    "message_thread_id": goal.source_thread_id,
                    "delivery_rel_path": rel_delivery,
                    "sha256": sha256,
                    "size_bytes": size_bytes,
                    "filename": safe_name,
                    "caption": caption,
                },
            )
            return {
                "mode": "telegram",
                "filename": safe_name,
                "size_bytes": size_bytes,
                "sha256": sha256,
            }

        token = secrets.token_urlsafe(24)
        dest_dir = downloads_root / token
        _install_file(staged_file, dest_dir, safe_name, base_root=downloads_root)
        url = f"{downloads_base_url.rstrip('/')}/{token}/{urllib.parse.quote(safe_name)}"
        lines = [caption, ""] if caption else []
        lines.extend(
            [
                f"📦 {safe_name} ({_format_size(size_bytes)})",
                f"🔗 {url}",
                "⏳ Ссылка действует 24 часа.",
            ]
        )
        assert uow.session is not None
        await enqueue_chat_notice(
            uow.session,
            chat_id=goal.source_chat_id,
            thread_id=goal.source_thread_id,
            key=f"lead:file-link:{goal.id}:{uuid.uuid4()}",
            text="\n".join(lines),
            markdown=False,
        )
        return {
            "mode": "download_link",
            "filename": safe_name,
            "size_bytes": size_bytes,
            "sha256": sha256,
            "url": url,
        }
