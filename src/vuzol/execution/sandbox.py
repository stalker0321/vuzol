"""Fail-closed rootless Docker runtime adapter."""

import asyncio
import contextlib
import hashlib
import io
import json
import os
import stat
import tarfile
import time
import uuid
from collections.abc import Coroutine, Mapping
from pathlib import Path
from typing import Any

from vuzol.execution.domain import MountMode, ProcessEnvelope, SandboxSpec
from vuzol.execution.journal import ExecutionJournal, InvocationJournal
from vuzol.execution.paths import PathViolation
from vuzol.providers.grok import (
    GROK_DIAGNOSTIC_FILE_MAX_BYTES,
    grok_session_id_from_stdout,
    staged_grok_diagnostic_paths,
)
from vuzol.providers.ports import CodexProcessResult
from vuzol.workflows.ports import CancellationContext


class SandboxError(RuntimeError):
    """The external sandbox could not prove or preserve isolation."""


class SandboxInterrupted(SandboxError):
    """A stopped, drained runtime with partial output and proven cleanup."""

    def __init__(self, result: CodexProcessResult) -> None:
        reason = "timed out" if result.exit_code == 124 else "cancelled"
        super().__init__(f"sandbox execution {reason}; runtime cleanup confirmed")
        self.result = result


async def drain_runtime_cleanup(operation: Coroutine[Any, Any, None]) -> None:
    """Join owned resources despite repeated cancellation of the caller.

    Cancellation authority is enforced by workflow fences, never by abandoning
    a running Docker launcher halfway through its cleanup.
    """
    task = asyncio.create_task(operation)
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            continue
    task.result()


class RootlessDockerRuntime:
    def __init__(self, socket: Path, *, journal: ExecutionJournal | None = None) -> None:
        self._socket = socket
        self._journal = journal

    async def preflight(self) -> None:
        if self._socket == Path("/var/run/docker.sock"):
            raise SandboxError("rootful Docker socket is prohibited")
        try:
            socket_stat = self._socket.stat()
        except OSError as error:
            raise SandboxError("rootless Docker socket is unavailable") from error
        if not stat.S_ISSOCK(socket_stat.st_mode):
            raise SandboxError("configured Docker endpoint is not a Unix socket")
        if socket_stat.st_uid != os.geteuid():
            raise SandboxError("rootless Docker socket is not owned by the executor identity")
        security = await self._docker("info", "--format", "{{json .SecurityOptions}}")
        if "rootless" not in security:
            raise SandboxError("Docker daemon does not report rootless mode")
        if "seccomp" not in security:
            raise SandboxError("Docker daemon does not report seccomp enforcement")
        cgroup_version = await self._docker("info", "--format", "{{.CgroupVersion}}")
        if cgroup_version.strip() != "2":
            raise SandboxError("Docker daemon does not report cgroup v2")
        warnings = await self._docker("info", "--format", "{{json .Warnings}}")
        unsupported = ("No memory limit support", "No cpu cfs quota support")
        if any(message in warnings for message in unsupported):
            raise SandboxError("Docker daemon does not enforce required cgroup limits")

    async def run(
        self, envelope: ProcessEnvelope, cancellation: CancellationContext
    ) -> CodexProcessResult:
        name = envelope.container_name
        argv = self._run_argv(name, envelope)
        journal = self._journal.open(envelope) if self._journal is not None else None
        started = time.monotonic()
        try:
            process = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": "/nonexistent"},
            )
        except BaseException:
            if journal is not None:
                journal.close()
            raise
        io: asyncio.Future[tuple[bytes, bytes, None, int]] | None = None
        io_tasks: list[asyncio.Task[bytes] | asyncio.Task[None] | asyncio.Task[int]] = []
        cancel_task: asyncio.Task[None] | None = None
        aborted = True
        interrupted: SandboxError | None = None
        stdout_chunks: list[bytes] = []
        stderr_chunks: list[bytes] = []
        try:
            # Spawn owns cleanup immediately, including stdin failures/cancellation.
            # Drain output concurrently with input: either pipe may fill first.
            async def feed() -> None:
                assert process.stdin is not None
                process.stdin.write(envelope.stdin.encode())
                await process.stdin.drain()
                process.stdin.close()

            feed_task = asyncio.create_task(feed())
            stdout_task = asyncio.create_task(
                _bounded_read(
                    process.stdout,
                    envelope.sandbox.output_bytes,
                    chunks=stdout_chunks,
                    journal=journal,
                    channel="stdout",
                )
            )
            stderr_task = asyncio.create_task(
                _bounded_read(
                    process.stderr,
                    envelope.sandbox.output_bytes,
                    chunks=stderr_chunks,
                    journal=journal,
                    channel="stderr",
                )
            )
            wait_task = asyncio.create_task(process.wait())
            io_tasks.extend((stdout_task, stderr_task, feed_task, wait_task))
            io = asyncio.gather(stdout_task, stderr_task, feed_task, wait_task)
            cancel_task = asyncio.create_task(cancellation.wait(), name="sandbox-cancellation")
            done, _pending = await asyncio.wait(
                (io, cancel_task),
                timeout=envelope.sandbox.timeout_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if io not in done:
                if cancel_task in done:
                    raise SandboxError("sandbox execution cancelled after start")
                raise SandboxError("sandbox execution timed out after start")
            stdout, stderr, _, status = await io
            result = CodexProcessResult(
                exit_code=status,
                stdout=stdout.decode("utf-8", "replace"),
                stderr=stderr.decode("utf-8", "replace"),
                duration_ms=int((time.monotonic() - started) * 1000),
            )
            if envelope.argv[:1] == ("grok",):
                await self._stage_grok_diagnostics(name, envelope, result.stdout)
            aborted = False
            return result
        except ArtifactOutputLimit as error:
            raise SandboxError("sandbox output limit exceeded") from error
        except SandboxError as error:
            interrupted = error
            # Propagate only after finally has joined the launcher and removed
            # the owned container. Failed cleanup still raises its own error.
        except asyncio.CancelledError:
            cancellation.request()
            interrupted = SandboxError("sandbox execution cancelled after start")
        finally:

            async def cleanup() -> None:
                try:
                    if aborted or process.returncode is None:
                        await self._stop_owned_container(name, envelope)
                finally:
                    await drain_launcher()

            async def drain_launcher() -> None:
                cleanup_confirmed = False
                try:
                    # Allow readers to consume the final pipe tail after stop.
                    # Never let a broken Docker launcher make cleanup unbounded.
                    if aborted and io_tasks:
                        with contextlib.suppress(TimeoutError):
                            async with asyncio.timeout(2):
                                await asyncio.gather(*io_tasks, return_exceptions=True)
                    for task in (*io_tasks, io, cancel_task):
                        if task is not None and not task.done():
                            task.cancel()
                    with contextlib.suppress(ProcessLookupError):
                        if process.returncode is None:
                            process.kill()
                    await process.wait()
                    await asyncio.gather(
                        *(task for task in (*io_tasks, io, cancel_task) if task is not None),
                        return_exceptions=True,
                    )
                    await self._remove_owned_container(name, envelope)
                    cleanup_confirmed = True
                finally:
                    if journal is not None:
                        # Disk failure must not prevent container removal or FD
                        # closure. The original read/write failure still escapes.
                        try:
                            with contextlib.suppress(OSError, ValueError):
                                journal.append(
                                    "cleanup",
                                    {
                                        "confirmed": cleanup_confirmed,
                                        "exit_code": process.returncode,
                                        "interrupted": aborted,
                                    },
                                )
                        finally:
                            journal.close()

            await drain_runtime_cleanup(cleanup())
        if interrupted is not None:
            raise SandboxInterrupted(
                CodexProcessResult(
                    exit_code=130 if cancellation.requested else 124,
                    stdout=b"".join(stdout_chunks).decode("utf-8", "replace"),
                    stderr=b"".join(stderr_chunks).decode("utf-8", "replace"),
                    duration_ms=int((time.monotonic() - started) * 1000),
                )
            ) from interrupted
        raise AssertionError("sandbox did not produce a result")

    def _run_argv(self, name: str, envelope: ProcessEnvelope) -> tuple[str, ...]:
        return docker_run_argv(self._socket, name, envelope)

    async def _stage_grok_diagnostics(
        self, name: str, envelope: ProcessEnvelope, stdout: str
    ) -> None:
        session_id = grok_session_id_from_stdout(stdout)
        staging = _artifact_staging(envelope)
        if session_id is None or staging is None:
            return
        paths = staged_grok_diagnostic_paths(staging, session_id)
        if paths is None:
            return
        try:
            container_id = await self._owned_container_id(name, envelope)
            if container_id is None:
                return
            _prepare_diagnostic_destinations(staging, paths)
        except (OSError, SandboxError, ValueError):
            return
        sources = (
            (
                f"/grok-home/.grok/sessions/%2Fworkspace/{session_id}/events.jsonl",
                paths[0],
            ),
            (
                f"/grok-home/.grok/sessions/%2Fworkspace/{session_id}/updates.jsonl",
                paths[1],
            ),
        )
        for source, destination in sources:
            try:
                content = await self._copy_container_regular_file(container_id, source)
                if content is not None:
                    _atomic_write_diagnostic(staging, destination, content)
            except (OSError, SandboxError, tarfile.TarError, ValueError):
                continue

    async def _copy_container_regular_file(self, name: str, source: str) -> bytes | None:
        process = await asyncio.create_subprocess_exec(
            "docker",
            "--host",
            f"unix://{self._socket}",
            "cp",
            f"{name}:{source}",
            "-",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": "/nonexistent"},
        )
        stdout_task = asyncio.create_task(
            _bounded_read(process.stdout, GROK_DIAGNOSTIC_FILE_MAX_BYTES + 1_048_576)
        )
        stderr_task = asyncio.create_task(_bounded_read(process.stderr, 65_536))
        try:
            stdout, _stderr = await asyncio.gather(stdout_task, stderr_task)
            return_code = await process.wait()
        except ArtifactOutputLimit:
            process.kill()
            await process.wait()
            return None
        finally:
            for task in (stdout_task, stderr_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
        if return_code != 0:
            return None
        return _single_regular_tar_file(
            stdout,
            expected_name=Path(source).name,
            maximum=GROK_DIAGNOSTIC_FILE_MAX_BYTES,
        )

    async def _stop_owned_container(self, name: str, envelope: ProcessEnvelope) -> None:
        container_id = await self._owned_container_id(name, envelope)
        if container_id is None:
            return
        try:
            await self._docker(
                "stop", "--time", str(envelope.sandbox.stop_grace_seconds), container_id
            )
        except SandboxError:
            await self._docker("kill", container_id)

    async def cleanup(self, envelope: ProcessEnvelope) -> None:
        """Confirm exact owned resource removal, including after an interrupted launch."""
        name = envelope.container_name
        # Name-only inspection distinguishes absence from a foreign resource
        # excluded by the ownership-filtered legacy lookup.
        names = await self._docker(
            "ps", "--all", "--filter", f"name=^/{name}$", "--format", "{{.Names}}"
        )
        if not names.strip():
            return
        if names.splitlines() != [name]:
            raise SandboxError("sandbox cleanup name is ambiguous")
        try:
            data = json.loads(await self._docker("inspect", name, "--format", "{{json .}}"))
            if (
                data.get("Name") != f"/{name}"
                or data["Config"]["Labels"] != envelope.ownership_labels
            ):
                raise SandboxError("sandbox cleanup refused foreign ownership")
        except (ValueError, KeyError, TypeError, AttributeError) as error:
            raise SandboxError("sandbox cleanup ownership is ambiguous") from error
        await self._stop_owned_container(name, envelope)
        await self._remove_owned_container(name, envelope)
        remaining = await self._docker(
            "ps", "--all", "--filter", f"name=^/{name}$", "--format", "{{.Names}}"
        )
        if remaining.strip():
            raise SandboxError("sandbox remains after cleanup")

    async def _remove_owned_container(self, name: str, envelope: ProcessEnvelope) -> None:
        container_id = await self._owned_container_id(name, envelope)
        if container_id is None:
            return
        await self._docker("rm", "--force", container_id)

    async def _owned_container_id(self, name: str, envelope: ProcessEnvelope) -> str | None:
        filters = (
            f"name=^/{name}$",
            *(f"label={key}={value}" for key, value in envelope.ownership_labels.items()),
        )
        arguments = [
            "docker",
            "--host",
            f"unix://{self._socket}",
            "ps",
            "--all",
            "--no-trunc",
            "--format",
            "{{.ID}}",
        ]
        for item in filters:
            arguments.extend(("--filter", item))
        process = await asyncio.create_subprocess_exec(
            *arguments,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": "/nonexistent"},
        )
        stdout, _stderr = await process.communicate()
        if process.returncode != 0:
            raise SandboxError("managed sandbox container lookup failed")
        matches = stdout.decode("ascii", "strict").splitlines()
        if not matches:
            return None
        if len(matches) != 1 or not all(
            len(value) == 64 and all(character in "0123456789abcdef" for character in value)
            for value in matches
        ):
            raise SandboxError("managed sandbox container identity is malformed")
        if envelope.turn_binding is not None:
            try:
                data = json.loads(
                    await self._docker("inspect", matches[0], "--format", "{{json .}}")
                )
                if (
                    data["Id"] != matches[0]
                    or data["Name"] != f"/{name}"
                    or data["Config"]["Labels"] != envelope.ownership_labels
                ):
                    raise SandboxError("turn sandbox ownership is foreign")
            except (ValueError, KeyError, TypeError) as error:
                raise SandboxError("turn sandbox ownership is ambiguous") from error
        return matches[0]

    async def _docker(self, *args: str) -> str:
        process = await asyncio.create_subprocess_exec(
            "docker",
            "--host",
            f"unix://{self._socket}",
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env={"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": "/nonexistent"},
        )
        stdout, _stderr = await process.communicate()
        if process.returncode != 0:
            raise SandboxError(f"rootless Docker operation failed: {args[0]}")
        return stdout.decode("utf-8", "replace")


class ArtifactOutputLimit(RuntimeError):
    pass


def _artifact_staging(envelope: ProcessEnvelope) -> Path | None:
    matches = [
        mount
        for mount in envelope.sandbox.mounts
        if mount.target == Path("/artifacts") and mount.mode is MountMode.READ_WRITE
    ]
    if len(matches) != 1:
        return None
    source = matches[0].source
    try:
        source_stat = source.lstat()
        resolved = source.resolve(strict=True)
    except OSError:
        return None
    if source.is_symlink() or resolved != source or not stat.S_ISDIR(source_stat.st_mode):
        return None
    return source


def _single_regular_tar_file(payload: bytes, *, expected_name: str, maximum: int) -> bytes | None:
    try:
        with tarfile.open(fileobj=io.BytesIO(payload), mode="r:") as archive:
            members = archive.getmembers()
            if (
                len(members) != 1
                or members[0].name.removeprefix("./") != expected_name
                or "/" in members[0].name.removeprefix("./")
                or not members[0].isreg()
                or members[0].size > maximum
            ):
                return None
            stream = archive.extractfile(members[0])
            if stream is None:
                return None
            content = stream.read(maximum + 1)
    except (EOFError, tarfile.TarError):
        return None
    return content if len(content) <= maximum else None


def _atomic_write_diagnostic(staging: Path, destination: Path, content: bytes) -> None:
    if len(content) > GROK_DIAGNOSTIC_FILE_MAX_BYTES:
        raise ValueError("staged Grok diagnostic exceeds the bounded limit")
    paths = staged_grok_diagnostic_paths(staging, destination.parent.name)
    if paths is None or destination not in paths:
        raise ValueError("staged Grok diagnostic destination is invalid")
    _ensure_diagnostic_directories(destination)
    temporary = destination.with_name(f".{destination.name}.{uuid.uuid4()}.tmp")
    descriptor = os.open(
        temporary,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
        0o600,
    )
    try:
        view = memoryview(content)
        while view:
            written = os.write(descriptor, view)
            if written == 0:
                raise OSError("staged Grok diagnostic write made no progress")
            view = view[written:]
        os.fsync(descriptor)
        os.close(descriptor)
        descriptor = -1
        os.replace(temporary, destination)
    except BaseException:
        if descriptor >= 0:
            os.close(descriptor)
        with contextlib.suppress(OSError):
            temporary.unlink()
        raise


def _prepare_diagnostic_destinations(staging: Path, paths: tuple[Path, Path]) -> None:
    for path in paths:
        _ensure_diagnostic_directories(path)
        try:
            path_stat = path.lstat()
        except FileNotFoundError:
            continue
        if path.is_symlink() or not stat.S_ISREG(path_stat.st_mode):
            raise ValueError("staged Grok diagnostic destination is unsafe")
        path.unlink()


def _ensure_diagnostic_directories(destination: Path) -> None:
    for directory in (destination.parent.parent, destination.parent):
        if directory.exists():
            directory_stat = directory.lstat()
            if directory.is_symlink() or not stat.S_ISDIR(directory_stat.st_mode):
                raise ValueError("staged Grok diagnostic directory is unsafe")
        else:
            directory.mkdir(mode=0o700)


def validate_seccomp_profile(path: Path, expected_sha256: str) -> Path:
    try:
        path_stat = path.lstat()
        resolved = path.resolve(strict=True)
    except OSError as error:
        raise SandboxError("sandbox seccomp profile is unavailable") from error
    if path.is_symlink() or resolved != path:
        raise SandboxError("sandbox seccomp profile must not use symlinks")
    if not stat.S_ISREG(path_stat.st_mode):
        raise SandboxError("sandbox seccomp profile is not a regular file")
    if path_stat.st_uid not in {0, os.geteuid()} or path_stat.st_mode & 0o022:
        raise SandboxError("sandbox seccomp profile ownership or mode is unsafe")
    try:
        actual_sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
    except OSError as error:
        raise SandboxError("sandbox seccomp profile is unreadable") from error
    if actual_sha256 != expected_sha256:
        raise SandboxError("sandbox seccomp profile digest mismatch")
    return resolved


async def _bounded_read(
    stream: asyncio.StreamReader | None,
    maximum: int,
    *,
    chunks: list[bytes] | None = None,
    journal: InvocationJournal | None = None,
    channel: str = "stdout",
) -> bytes:
    if stream is None:
        return b""
    chunks = [] if chunks is None else chunks
    total = 0
    while chunk := await stream.read(65_536):
        total += len(chunk)
        if total > maximum:
            raise ArtifactOutputLimit
        chunks.append(chunk)
        if journal is not None:
            journal.append(channel, chunk)
    return b"".join(chunks)


def sandbox_isolation_options(spec: SandboxSpec, labels: Mapping[str, str]) -> list[str]:
    """Identity, limits and isolation every sandbox gets, whoever starts it."""
    seccomp_profile = validate_seccomp_profile(spec.seccomp_profile, spec.seccomp_profile_sha256)
    arguments = [
        "--pull",
        "never",
        "--network",
        "none" if spec.network_disabled else str(spec.proxy_network),
        "--read-only",
        "--user",
        f"{spec.uid}:{spec.gid}",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges:true",
        "--security-opt",
        f"seccomp={seccomp_profile}",
        "--memory",
        str(spec.memory_bytes),
        "--memory-swap",
        str(spec.memory_bytes),
        "--cpus",
        str(spec.cpu_count),
        "--pids-limit",
        str(spec.pids_limit),
        "--ulimit",
        f"nofile={spec.open_files_limit}:{spec.open_files_limit}",
        "--tmpfs",
        f"/tmp:rw,nosuid,nodev,noexec,size={spec.tmpfs_bytes}",  # noqa: S108
        "--workdir",
        str(spec.working_directory),
    ]
    for key, value in labels.items():
        arguments.extend(("--label", f"{key}={value}"))
    if spec.empty_workspace:
        arguments.extend(("--tmpfs", "/workspace:ro,nosuid,nodev,noexec,size=1048576,mode=0555"))
    return arguments


def sandbox_mount_options(
    spec: SandboxSpec,
    volumes: Mapping[int, tuple[str, str | None]] | None = None,
    *,
    require_volumes: bool = True,
) -> list[str]:
    """Mounts, environment and proxy. Without ``require_volumes`` unlisted mounts stay binds."""
    arguments: list[str] = []
    for index, mount in enumerate(spec.mounts):
        if volumes is not None and (index in volumes or require_volumes):
            volume, subpath = volumes[index]
            mount_spec = f"type=volume,src={volume},dst={mount.target}"
            if subpath is not None:
                mount_spec += f",volume-subpath={subpath}"
            if mount.mode is MountMode.READ_ONLY:
                mount_spec += ",readonly"
            arguments.extend(("--mount", mount_spec))
            continue
        try:
            source = mount.source.resolve(strict=True)
        except OSError as error:
            raise PathViolation("sandbox mount source is unavailable") from error
        if source == Path("/var/run/docker.sock") or source.name == "docker.sock":
            raise PathViolation("Docker socket mount is prohibited")
        mount_spec = f"type=bind,src={source},dst={mount.target}"
        if mount.mode is MountMode.READ_ONLY:
            mount_spec += ",readonly"
        arguments.extend(("--mount", mount_spec))
    for key, value in sorted(spec.environment.items()):
        arguments.extend(("--env", f"{key}={value}"))
    if spec.https_proxy_url is not None:
        proxy_environment = {
            "HTTPS_PROXY": spec.https_proxy_url,
            "HTTP_PROXY": spec.https_proxy_url,
            # Node's built-in fetch ignores proxy variables unless explicitly enabled.
            # Keep this runtime-owned so every Node client uses the controlled egress.
            "NODE_USE_ENV_PROXY": "1",
            "https_proxy": spec.https_proxy_url,
            "http_proxy": spec.https_proxy_url,
            "ALL_PROXY": "",
            "NO_PROXY": "",
            "all_proxy": "",
            "no_proxy": "",
        }
        for key, value in sorted(proxy_environment.items()):
            arguments.extend(("--env", f"{key}={value}"))
    return arguments


def docker_run_argv(
    socket: Path,
    name: str,
    envelope: ProcessEnvelope,
    *,
    volumes: Mapping[int, tuple[str, str | None]] | None = None,
) -> tuple[str, ...]:
    """Volumes replace bind mounts by index: (volume name, subpath for a single file)."""
    spec = envelope.sandbox
    arguments = ["docker", "--host", f"unix://{socket}", "run", "-i", "--name", name]
    arguments.extend(sandbox_isolation_options(spec, envelope.ownership_labels))
    if envelope.argv[:1] in {("pi",), ("codex",), ("kimi",), ("grok",), ("claude",), ("agy",)}:
        # Safe Chain generates an invocation-local interception CA even for
        # ordinary python calls. Never make the checkout its writable home.
        arguments.extend(
            (
                "--tmpfs",
                "/opt/safe-chain/certs:rw,nosuid,nodev,noexec,size=1048576,"
                f"uid={spec.uid},gid={spec.gid},mode=0700",
            )
        )
    arguments.extend(sandbox_mount_options(spec, volumes))
    arguments.append(spec.image)
    if spec.environment.get("PI_CODING_AGENT_DIR") == "/tmp/pi-home":  # noqa: S108
        # A read-only seed and invocation-local tmpfs prevent shared-state writes.
        initialize = (
            "umask 077; mkdir -p /tmp/pi-home; "
            "for name in auth.json models.json settings.json; do "
            'if [ -f "/pi-home/$name" ]; then '
            'cp "/pi-home/$name" "/tmp/pi-home/$name" || exit 70; fi; done; '
            'exec "$@"'
        )
        arguments.extend(("/bin/sh", "-c", initialize, "vuzol-pi", *envelope.argv))
    else:
        arguments.extend(envelope.argv)
    return tuple(arguments)
