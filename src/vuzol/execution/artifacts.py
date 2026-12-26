"""Bounded atomic content-addressed artifact persistence."""

import asyncio
import hashlib
import os
import re
import uuid
from datetime import timedelta
from pathlib import Path

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.execution.paths import contained, trusted_root
from vuzol.storage.models import Artifact
from vuzol.storage.types import ArtifactStorageState


class ArtifactError(RuntimeError):
    """Artifact persistence failed a size or containment invariant."""


class ArtifactSecretError(ArtifactError):
    """Artifact content matched a configured secret pattern."""


BUILTIN_SECRET_PATTERNS = (
    r"AKIA[0-9A-Z]{16}",
    r"(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})",
    r"sk-[A-Za-z0-9_-]{20,}",
    r"(?i:authorization\s*:\s*bearer\s+)[A-Za-z0-9._~+/-]{20,}",
    # Linear on hostile input: a body is bounded and never runs into the next BEGIN. Keys
    # cut off before END or padded beyond 16 KB still redact/reject the header + 16 KB.
    (
        r"-----BEGIN [A-Z0-9 ]{0,40}PRIVATE KEY-----"
        r"(?:(?:(?!-----BEGIN )[\s\S]){0,16384}?-----END [A-Z0-9 ]{0,40}PRIVATE KEY-----"
        r"|(?:(?!-----BEGIN )[\s\S]){0,16384})"
    ),
)


class ArtifactHashMismatch(ArtifactError):
    """Bytes read back do not match the recorded content hash."""


class ArtifactStore:
    def __init__(
        self,
        root: Path,
        *,
        max_bytes: int,
        retention_days: int,
        redaction_patterns: tuple[str, ...] = (),
    ) -> None:
        self._root = trusted_root(root, create=True)
        self._max_bytes = max_bytes
        self._retention_days = retention_days
        effective_patterns = tuple(dict.fromkeys((*BUILTIN_SECRET_PATTERNS, *redaction_patterns)))
        self._redactors = tuple(re.compile(pattern.encode()) for pattern in effective_patterns)
        self._redaction_revision = hashlib.sha256(
            "\0".join(effective_patterns).encode()
        ).hexdigest()

    def reject_secrets(self, content: bytes) -> None:
        if any(pattern.search(content) for pattern in self._redactors):
            raise ArtifactSecretError("artifact matched a configured secret pattern")

    @property
    def max_bytes(self) -> int:
        return self._max_bytes

    def path_for(self, content_uri: str) -> Path:
        """Resolve a managed URI without allowing foreign/escaping paths."""
        if not content_uri.startswith("artifact:"):
            raise ArtifactError("artifact reference is not managed")
        relative = content_uri[len("artifact:") :]
        if not relative or relative.startswith("/") or ".." in Path(relative).parts:
            raise ArtifactError("artifact reference is unsafe")
        return contained(self._root, self._root / relative)

    def redact(self, content: bytes) -> tuple[bytes, str | None]:
        redacted = content
        matched = False
        for pattern in self._redactors:
            redacted, substitutions = pattern.subn(b"[REDACTED]", redacted)
            matched = matched or substitutions > 0
        return redacted, self._redaction_revision if matched else None

    def read(self, content_uri: str) -> bytes:
        """Read immutable bytes back for a persisted artifact reference.

        The reference is validated against the configured root before any read,
        so a tampered or foreign URI fails closed.
        """

        prefix = "artifact:"
        if not content_uri.startswith(prefix):
            raise ArtifactError("artifact reference is not a managed artifact URI")
        relative = content_uri[len(prefix) :]
        if not relative or relative.startswith("/") or ".." in Path(relative).parts:
            raise ArtifactError("artifact reference is unsafe")
        destination = contained(self._root, self._root / relative)
        if not destination.is_file():
            raise ArtifactError("artifact bytes are missing")
        if destination.stat().st_size > self._max_bytes:
            raise ArtifactError("artifact exceeds configured byte limit")
        with destination.open("rb") as stream:
            content = stream.read(self._max_bytes + 1)
        if len(content) > self._max_bytes:
            raise ArtifactError("artifact exceeds configured byte limit")
        return content

    def read_verified(self, content_uri: str, expected_hash: str) -> bytes:
        """Read back with hash verification (transfer receipt path).

        A transfer that arrives corrupted is rejected instead of persisted
        under a mismatched hash.
        """

        content = self.read(content_uri)
        if hashlib.sha256(content).hexdigest() != expected_hash:
            raise ArtifactHashMismatch("artifact bytes do not match the recorded hash")
        return content

    async def persist(
        self,
        session: AsyncSession,
        *,
        task_id: uuid.UUID,
        run_id: uuid.UUID,
        step_id: uuid.UUID,
        artifact_type: str,
        content: bytes,
        media_type: str,
        sensitivity: str = "internal",
        visibility: str = "private",
        redaction_revision: str | None = None,
        producer_process_id: uuid.UUID | None = None,
    ) -> Artifact:
        if len(content) > self._max_bytes:
            raise ArtifactError("artifact exceeds configured byte limit")
        content, applied_revision = await asyncio.to_thread(self.redact, content)
        if redaction_revision is None:
            redaction_revision = applied_revision
        # The replacement can be longer than what a configured pattern matched.
        if len(content) > self._max_bytes:
            raise ArtifactError("artifact exceeds configured byte limit")
        digest = hashlib.sha256(content).hexdigest()
        relative = Path(digest[:2]) / digest
        storage_key = f"{task_id}/{run_id}/{step_id}/{artifact_type}/{digest}"
        existing = await session.scalar(select(Artifact).where(Artifact.storage_key == storage_key))
        if existing is not None:
            return existing
        destination = self._root / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        contained(self._root, destination.parent)
        if not destination.exists():
            temporary = destination.with_name(f".{digest}.{uuid.uuid4()}.tmp")
            descriptor = os.open(
                temporary,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
            )
            try:
                os.write(descriptor, content)
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
            os.replace(temporary, destination)
        row = Artifact(
            task_id=task_id,
            run_id=run_id,
            step_id=step_id,
            artifact_type=artifact_type,
            content_uri=f"artifact:{relative.as_posix()}",
            storage_key=storage_key,
            size_bytes=len(content),
            content_hash=digest,
            media_type=media_type,
            sensitivity=sensitivity,
            visibility=visibility,
            retention_until=func.now() + timedelta(days=self._retention_days),
            storage_state=ArtifactStorageState.AVAILABLE,
            redaction_revision=redaction_revision,
            verified_at=func.now(),
            producer_process_id=producer_process_id,
        )
        session.add(row)
        await session.flush()
        return row
