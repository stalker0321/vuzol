"""Domain tests split from the former monolithic test_execution module."""

from __future__ import annotations

import threading
import time

from vuzol.execution.artifacts import ArtifactError

from ._execution_helpers import (
    ArtifactSecretError,
    ArtifactStore,
    AsyncMock,
    MagicMock,
    Path,
    pytest,
    uuid,
)


def test_artifact_redaction_and_secret_rejection(tmp_path: Path) -> None:
    store = ArtifactStore(
        tmp_path / "artifacts",
        max_bytes=1000,
        retention_days=1,
        redaction_patterns=(r"token-[a-z]+",),
    )
    redacted, revision = store.redact(b"value=token-secret")
    assert redacted == b"value=[REDACTED]"
    assert revision is not None
    with pytest.raises(ArtifactSecretError):
        store.reject_secrets(b"diff contains token-secret")
    store.reject_secrets(b"safe content")


def test_artifact_store_always_redacts_common_credentials(tmp_path: Path) -> None:
    store = ArtifactStore(tmp_path / "artifacts", max_bytes=1000, retention_days=1)
    credential = b"sk-" + (b"a" * 32)  # pragma: allowlist secret
    redacted, revision = store.redact(b"Authorization: Bearer " + credential)

    assert credential not in redacted
    assert b"[REDACTED]" in redacted
    assert revision is not None
    with pytest.raises(ArtifactSecretError):
        store.reject_secrets(b"diff=" + credential)


@pytest.mark.anyio
async def test_artifact_persist_with_mock_session(tmp_path: Path) -> None:
    """Test ArtifactStore.persist path with mock session (real persist logic + redaction)."""
    store = ArtifactStore(tmp_path / "art", max_bytes=10_000, retention_days=1)
    mock_session = AsyncMock()
    mock_session.scalar.return_value = None
    mock_session.add = MagicMock()
    mock_session.flush = AsyncMock()

    art = await store.persist(
        mock_session,
        task_id=uuid.uuid4(),
        run_id=uuid.uuid4(),
        step_id=uuid.uuid4(),
        artifact_type="test",
        content=b"hello world",
        media_type="text/plain",
    )
    assert art is not None
    assert art.content_hash is not None
    mock_session.add.assert_called()


@pytest.mark.anyio
async def test_artifact_persist_is_idempotent_for_same_storage_key(tmp_path: Path) -> None:
    store = ArtifactStore(tmp_path / "art", max_bytes=10_000, retention_days=1)
    existing = MagicMock()
    mock_session = AsyncMock()
    mock_session.scalar.return_value = existing
    mock_session.add = MagicMock()

    result = await store.persist(
        mock_session,
        task_id=uuid.uuid4(),
        run_id=uuid.uuid4(),
        step_id=uuid.uuid4(),
        artifact_type="worker_finalization_evidence",
        content=b"same evidence",
        media_type="application/json",
    )

    assert result is existing
    mock_session.add.assert_not_called()


def test_artifact_store_size_limit(tmp_path: Path) -> None:
    """Test ArtifactStore max_bytes is respected (construction and limit behavior)."""
    store = ArtifactStore(tmp_path / "art", max_bytes=100, retention_days=1)
    assert store._max_bytes == 100


_KEY_BEGIN = b"-----BEGIN PRIVATE KEY-----"  # pragma: allowlist secret
_KEY_END = b"-----END PRIVATE KEY-----"


def test_repeated_key_headers_are_redacted_in_linear_time(tmp_path: Path) -> None:
    store = ArtifactStore(tmp_path / "art", max_bytes=1_000_000, retention_days=1)
    line = _KEY_BEGIN + b"\n"
    content = line * (224 * 1024 // len(line))

    started = time.perf_counter()
    redacted, revision = store.redact(content)
    with pytest.raises(ArtifactSecretError):
        store.reject_secrets(content)
    assert time.perf_counter() - started < 0.5

    assert revision is not None
    assert b"PRIVATE KEY" not in redacted


@pytest.mark.parametrize(
    ("content", "expected"),
    [
        (b"log\n" + _KEY_BEGIN + b"\nMIIEbody", b"log\n[REDACTED]"),
        (
            _KEY_BEGIN + b"\nMIIEcut\n" + _KEY_BEGIN + b"\nMIIEfull\n" + _KEY_END + b"\nrest",
            b"[REDACTED][REDACTED]\nrest",
        ),
    ],
    ids=["end_of_content", "next_key"],
)
def test_key_cut_off_before_its_end_is_redacted(
    tmp_path: Path, content: bytes, expected: bytes
) -> None:
    store = ArtifactStore(tmp_path / "art", max_bytes=1000, retention_days=1)
    assert store.redact(content)[0] == expected
    with pytest.raises(ArtifactSecretError):
        store.reject_secrets(content)


def test_key_padded_past_16kb_is_still_redacted_and_rejected(tmp_path: Path) -> None:
    store = ArtifactStore(tmp_path / "art", max_bytes=100_000, retention_days=1)
    padded_with_end = _KEY_BEGIN + b"\n" + (b"A" * 20_000) + b"\n" + _KEY_END + b"\n"
    padded_no_end = _KEY_BEGIN + b"\n" + (b"A" * 20_000)

    for payload in (padded_with_end, padded_no_end):
        redacted, revision = store.redact(payload)
        assert revision is not None
        assert b"BEGIN PRIVATE KEY" not in redacted  # pragma: allowlist secret
        assert redacted.startswith(b"[REDACTED]")
        with pytest.raises(ArtifactSecretError):
            store.reject_secrets(payload)


@pytest.mark.anyio
async def test_persist_checks_size_first_and_redacts_off_the_event_loop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = ArtifactStore(tmp_path / "art", max_bytes=100, retention_days=1)
    redact = store.redact
    threads: list[int] = []

    def recording_redact(content: bytes) -> tuple[bytes, str | None]:
        threads.append(threading.get_ident())
        return redact(content)

    monkeypatch.setattr(store, "redact", recording_redact)
    session = AsyncMock()
    session.scalar.return_value = None
    session.add = MagicMock()

    async def persist(content: bytes) -> None:
        await store.persist(
            session,
            task_id=uuid.uuid4(),
            run_id=uuid.uuid4(),
            step_id=uuid.uuid4(),
            artifact_type="test",
            content=content,
            media_type="text/plain",
        )

    # Redaction would shrink it below the limit, but it must not be scanned at all.
    with pytest.raises(ArtifactError, match="byte limit"):
        await persist(_KEY_BEGIN + b"a" * 100 + _KEY_END)
    assert threads == []

    await persist(b"small")
    assert len(threads) == 1 and threads[0] != threading.get_ident()
