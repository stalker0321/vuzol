"""The Docker side of detached runs, on this host or on a node behind a forwarded socket.

A detached container gets the same hardening as a coding sandbox and no network, or, for a run
with a batch profile, one that reaches only its LLM proxy (``detached_bridge``). Its code is a
commit exported into a volume, so later work in the checkout cannot change a running job.
On a node the project's outputs are a volume as well: seeded before the run, brought home after.
"""
# ruff: noqa: RUF001

from __future__ import annotations

import asyncio
import json
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from vuzol.config.registries import ConfigurationBundle, RegistryError
from vuzol.config.secrets import ScopedSecretResolver
from vuzol.config.settings import Settings
from vuzol.execution.data_outputs import prepare_outputs_root
from vuzol.execution.detached_bridge import DetachedBridge, internal_network
from vuzol.execution.detached_runs import (
    LOCAL_NODE,
    Collected,
    LaunchRefused,
    Observation,
    parse_progress,
)
from vuzol.execution.domain import OUTPUTS_MOUNT_PURPOSE, MountMode, SandboxMount, SandboxSpec
from vuzol.execution.git import GitError
from vuzol.execution.node import DEFAULT_MAX_COPY_BACK_BYTES, NodeVolumes, _docker
from vuzol.execution.proxy_service import PROXY_ALIAS, PROXY_PORT
from vuzol.execution.repo_snapshot import build_snapshot, cleanup_snapshot, snapshot_path
from vuzol.execution.sandbox import (
    RootlessDockerRuntime,
    SandboxError,
    sandbox_isolation_options,
    sandbox_mount_options,
)
from vuzol.storage.models import DetachedRun
from vuzol.workflows.ports import CancellationContext

# Datasets and environments are larger than what a coding step stages.
COPY_SECONDS = 1_800
STOP_GRACE_SECONDS = 30
# What Docker reports when the program itself cannot be executed.
_NOT_EXECUTABLE = {126, 127}
_LOST = Collected("Данных прогона на узле нет")


class DependencyRuntime(Protocol):
    async def dependency_runtime(
        self, checkout: Path, project_id: str
    ) -> tuple[tuple[SandboxMount, ...], dict[str, str]]: ...


@dataclass(frozen=True, slots=True)
class _Node:
    socket: Path
    max_copy_back_bytes: int


def run_labels(run: DetachedRun) -> dict[str, str]:
    return {
        "vuzol.managed": "true",
        "vuzol.resource": "detached-run",
        "vuzol.detached_run_id": str(run.id),
    }


def run_environment(
    run: DetachedRun, dependencies: Mapping[str, str], batch: Mapping[str, str] | None = None
) -> dict[str, str]:
    environment = {
        "HOME": "/tmp",  # noqa: S108 - container-scoped tmpfs
        "PYTHONUNBUFFERED": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPATH": "/workspace/src",
        **dependencies,
        **(batch or {}),
        "VUZOL_RUN_ID": str(run.id),
        "VUZOL_PROGRESS_FILE": run.progress_path,
    }
    if run.resumed_from_id is not None and run.checkpoint_path is not None:
        environment["VUZOL_CHECKPOINT"] = run.checkpoint_path
    return environment


class DetachedContainers:
    def __init__(
        self,
        settings: Settings,
        registries: ConfigurationBundle,
        dependencies: DependencyRuntime,
        resolver: ScopedSecretResolver | None = None,
    ) -> None:
        self._settings = settings
        self._registries = registries
        self._dependencies = dependencies
        self._bridge = DetachedBridge(registries, resolver, settings.execution.proxy_image)
        self._local = settings.execution.rootless_docker_socket
        self._nodes = {
            LOCAL_NODE: _Node(self._local, DEFAULT_MAX_COPY_BACK_BYTES),
            **{
                node.id: _Node(node.docker_socket, node.max_copy_back_bytes)
                for node in settings.execution.nodes
            },
        }

    async def launch(self, run: DetachedRun) -> str:
        """Create and start the run's container, or adopt the one a killed executor left."""
        if run.node not in self._nodes:
            raise LaunchRefused(f"узел {run.node} не настроен")
        container = await self._inspect(run)
        if container is None:
            await self._create(run)
            container = await self._inspect(run)
            if container is None:
                raise SandboxError("detached container disappeared after creation")
        if container["State"]["Status"] == "created":
            if run.batch_profile is not None:
                # Its program has not run yet, so a proxy that went down has counted nothing.
                await self._bridge.start(run, self._node(run).socket)
            try:
                await self._docker(run, "start", container["Id"])
            except SandboxError:
                state = (await self._inspect(run) or container)["State"]
                if state.get("ExitCode") in _NOT_EXECUTABLE:
                    raise LaunchRefused(
                        f"команда {run.command[0]} не найдена или не исполняемая"
                    ) from None
                raise
        return str(container["Id"])

    async def observe(self, run: DetachedRun) -> Observation:
        container = await self._inspect(run)
        if container is None:
            return Observation("missing")
        raw = await RootlessDockerRuntime(self._node(run).socket)._copy_container_regular_file(
            container["Id"], run.progress_path
        )
        state = container["State"]
        exited = state["Status"] in {"exited", "dead"}
        batch = None
        if run.batch_profile is not None:
            bridge = await self._bridge.look(run, self._node(run).socket)
            batch = bridge.usage
            if not (exited or bridge.alive):
                return Observation(
                    "missing",
                    progress=parse_progress(raw),
                    reason="Посредник модели остановился раньше программы",
                    batch=batch,
                )
        return Observation(
            "exited" if exited else "running",
            exit_code=state.get("ExitCode") if exited else None,
            oom_killed=bool(state.get("OOMKilled")),
            progress=parse_progress(raw),
            batch=batch,
        )

    async def stop(self, run: DetachedRun) -> bool:
        if run.node not in self._nodes:
            return False
        container = await self._inspect(run)
        if container is not None and container["State"]["Status"] not in {
            "created",
            "exited",
            "dead",
        }:
            await self._docker(run, "stop", "--time", str(STOP_GRACE_SECONDS), container["Id"])
        if run.batch_profile is not None:
            if run.finished_at is None:
                await self._bridge.stop(run, self._node(run).socket)
            else:
                # Given up on while its node was away: no cleanup follows, and a key is in there.
                await self._remove_bridge(run)
        return container is not None

    async def log_tail(self, run: DetachedRun) -> str:
        # Both streams in order: a traceback goes to stderr, prints to stdout.
        try:
            log = await _docker(
                self._node(run).socket,
                "logs",
                "--tail",
                "15",
                run.container_name,
                timeout_seconds=30,
                with_stderr=True,
            )
        except SandboxError:
            # A log is a courtesy: its absence must not keep the run from ending.
            return ""
        return log[-16_384:]

    async def collect(self, run: DetachedRun) -> Collected:
        if run.node == LOCAL_NODE:
            return Collected()  # Bind-mounted: the data has been here all along.
        if run.node not in self._nodes:
            return _LOST
        node = self._node(run)
        volume = f"{run.container_name}-outputs"
        found = await self._docker(run, "volume", "ls", "--quiet", "--filter", f"name={volume}")
        if volume not in found.split():
            return _LOST
        outputs = await asyncio.to_thread(
            prepare_outputs_root, self._settings.execution.data_root, run.project_id
        )
        await self._volumes(run).copy_back(
            outputs,
            volume,
            self._image(run),
            protected=(),
            max_bytes=node.max_copy_back_bytes,
            cancellation=CancellationContext(),
            normalize_permissions=True,
            timeout_seconds=COPY_SECONDS,
        )
        return Collected()

    async def cleanup(self, run: DetachedRun) -> None:
        if run.node in self._nodes:
            container = await self._inspect(run)
            if container is not None:
                await self._docker(run, "rm", "--force", container["Id"])
            if run.batch_profile is not None:
                await self._remove_bridge(run)
            await self._volumes(run).remove_owned(run_labels(run))
        await asyncio.to_thread(
            cleanup_snapshot, snapshot_path(run.id, self._settings.worktree_root)
        )

    async def _remove_bridge(self, run: DetachedRun) -> None:
        await self._bridge.remove(run, self._node(run).socket, self._volumes(run), run_labels(run))

    # --- launch -----------------------------------------------------------------------------

    async def _create(self, run: DetachedRun) -> None:
        # First reach the daemon, so that a failing inspect below means a missing image.
        await self._docker(run, "version", "--format", "{{.Server.Version}}")
        try:
            project = self._registries.projects.get(run.project_id)
            sandbox = self._registries.sandboxes.get(project.sandbox_profile)
        except RegistryError as error:
            raise LaunchRefused("проект или его песочница не настроены") from error
        if not project.enabled or not sandbox.enabled:
            raise LaunchRefused("проект или его песочница выключены")
        execution = self._settings.execution
        seccomp, digest = (
            execution.sandbox_seccomp_profile,
            execution.sandbox_seccomp_profile_sha256,
        )
        if seccomp is None or digest is None:
            raise LaunchRefused("не настроен seccomp-профиль песочницы")
        if run.code_commit is None:
            raise LaunchRefused("у прогона нет кода проекта")
        try:
            await self._docker(run, "image", "inspect", "--format", "{{.Id}}", sandbox.image)
        except SandboxError as error:
            raise LaunchRefused(f"на узле {run.node} нет образа песочницы") from error

        volumes = self._volumes(run)
        # A launch cut short leaves volumes and a snapshot nobody can vouch for.
        if run.batch_profile is not None:
            await self._remove_bridge(run)
        await volumes.remove_owned(run_labels(run))
        root = self._settings.worktree_root
        checkout = snapshot_path(run.id, root)
        await asyncio.to_thread(cleanup_snapshot, checkout)
        try:
            try:
                await build_snapshot(project.repository_path, run.code_commit, run.id, root)
            except (GitError, ValueError) as error:
                raise LaunchRefused(
                    f"не удалось взять код коммита {run.code_commit[:8]}"
                ) from error
            try:
                dependencies, environment = await self._dependencies.dependency_runtime(
                    checkout, run.project_id
                )
            except ValueError as error:
                raise LaunchRefused("зависимости проекта не подготовлены") from error
            batch = None
            network: dict[str, Any] = {}
            if run.batch_profile is not None:
                batch = await self._bridge.create(
                    run, self._node(run).socket, volumes, sandbox.image, run_labels(run)
                )
                network = {
                    "network_disabled": False,
                    "proxy_network": internal_network(run),
                    "https_proxy_url": f"http://{PROXY_ALIAS}:{PROXY_PORT}",
                }
            spec = SandboxSpec(
                image=sandbox.image,
                uid=sandbox.uid,
                gid=sandbox.gid,
                seccomp_profile=seccomp,
                seccomp_profile_sha256=digest,
                working_directory=Path("/workspace"),
                mounts=await asyncio.to_thread(self._mounts, run, checkout, dependencies),
                cpu_count=sandbox.cpu_count,
                memory_bytes=sandbox.memory_bytes,
                pids_limit=sandbox.pids_limit,
                tmpfs_bytes=sandbox.tmpfs_bytes,
                open_files_limit=sandbox.open_files_limit,
                output_bytes=sandbox.output_bytes,
                timeout_seconds=run.max_duration_seconds,
                stop_grace_seconds=STOP_GRACE_SECONDS,
                environment=run_environment(
                    run, environment, batch.sandbox_env if batch is not None else None
                ),
                **network,
            )
            staged = await self._stage(run, spec)
            await self._docker(run, *create_arguments(run, spec, staged))
        finally:
            await asyncio.to_thread(cleanup_snapshot, checkout)

    def _mounts(
        self, run: DetachedRun, checkout: Path, dependencies: tuple[SandboxMount, ...]
    ) -> tuple[SandboxMount, ...]:
        data_root = self._settings.execution.data_root
        mounts = [
            SandboxMount(
                source=checkout,
                target=Path("/workspace"),
                mode=MountMode.READ_ONLY,
                purpose="detached-run-code",
            ),
            *dependencies,
        ]
        inputs = data_root / run.project_id / "inputs"
        if inputs.is_dir() and any(inputs.iterdir()):
            mounts.append(
                SandboxMount(
                    source=inputs.resolve(strict=True),
                    target=Path("/data/inputs"),
                    mode=MountMode.READ_ONLY,
                    purpose="project-data-inputs",
                )
            )
        mounts.append(
            SandboxMount(
                source=prepare_outputs_root(data_root, run.project_id),
                target=Path("/data/outputs"),
                mode=MountMode.READ_WRITE,
                purpose=OUTPUTS_MOUNT_PURPOSE,
            )
        )
        return tuple(mounts)

    async def _stage(
        self, run: DetachedRun, spec: SandboxSpec
    ) -> dict[int, tuple[str, str | None]]:
        """Everything goes to a node; here only the code does, whose snapshot is temporary."""
        volumes = self._volumes(run)
        staged: dict[int, tuple[str, str | None]] = {}
        for index, mount in enumerate(spec.mounts):
            if run.node == LOCAL_NODE and mount.purpose != "detached-run-code":
                continue
            kind = "outputs" if mount.purpose == OUTPUTS_MOUNT_PURPOSE else f"m{index}"
            volume = f"{run.container_name}-{kind}"
            await volumes.create(volume, run_labels(run))
            staged[index] = (
                volume,
                await volumes.copy(mount.source, volume, spec.image, timeout_seconds=COPY_SECONDS),
            )
        return staged

    # --- Docker -----------------------------------------------------------------------------

    def _node(self, run: DetachedRun) -> _Node:
        node = self._nodes.get(run.node)
        if node is None:
            raise SandboxError("detached run belongs to an unknown node")
        return node

    def _volumes(self, run: DetachedRun) -> NodeVolumes:
        return NodeVolumes(
            self._local,
            self._node(run).socket,
            helper_image=self._settings.execution.volume_helper_image,
        )

    def _image(self, run: DetachedRun) -> str:
        project = self._registries.projects.get(run.project_id)
        return self._registries.sandboxes.get(project.sandbox_profile).image

    async def _docker(self, run: DetachedRun, *arguments: str) -> str:
        return await _docker(self._node(run).socket, *arguments)

    async def _inspect(self, run: DetachedRun) -> dict[str, Any] | None:
        """The run's container, or None when the reachable daemon does not have it."""
        found = await self._docker(
            run,
            "ps",
            "--all",
            "--quiet",
            "--no-trunc",
            "--filter",
            f"name=^/?{run.container_name}$",
        )
        if not found.strip():
            return None
        container: dict[str, Any] = json.loads(
            await self._docker(run, "container", "inspect", found.split()[0])
        )[0]
        labels = container["Config"]["Labels"] or {}
        if any(labels.get(key) != value for key, value in run_labels(run).items()):
            raise SandboxError("container name belongs to a foreign resource")
        return container


def create_arguments(
    run: DetachedRun, spec: SandboxSpec, volumes: Mapping[int, tuple[str, str | None]]
) -> tuple[str, ...]:
    """``docker create`` rather than ``run --rm``: exit code and log must outlive the program."""
    return (
        "create",
        "--name",
        run.container_name,
        "--log-driver",
        "json-file",
        "--log-opt",
        "max-size=10m",
        "--log-opt",
        "max-file=2",
        *sandbox_isolation_options(spec, run_labels(run)),
        # The image's Safe Chain writes its certificates there even for plain Python.
        "--tmpfs",
        "/opt/safe-chain/certs:rw,nosuid,nodev,noexec,size=1048576,"
        f"uid={spec.uid},gid={spec.gid},mode=0700",
        *sandbox_mount_options(spec, volumes, require_volumes=False),
        spec.image,
        *run.command,
    )
