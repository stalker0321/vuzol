"""The LLM proxy of one detached run: a second container that alone holds the API key.

The run's container joins an internal Docker network on which only this proxy answers. The proxy
is also on a network of its own that leads out, accepts nothing but model requests and prints
running totals to its log. Everything lives in Docker under the run's labels, not in the
executor, so a restarted executor finds it, and the run's cleanup removes it.
"""
# ruff: noqa: RUF001

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from vuzol.config.registries import ConfigurationBundle, RegistryError
from vuzol.config.secrets import ScopedSecretResolver, SecretResolutionError
from vuzol.execution.batch_bridge import BatchBridgeSpec, build_batch_bridge_spec
from vuzol.execution.connect_proxy import USAGE_KEY
from vuzol.execution.detached_runs import BatchUsage, LaunchRefused
from vuzol.execution.node import NodeVolumes, _docker
from vuzol.execution.proxy_service import POLICY_CONTAINER_PATH, PROXY_ALIAS, _render_policy
from vuzol.execution.sandbox import SandboxError
from vuzol.providers.account_auth import AccountAuthError
from vuzol.storage.models import DetachedRun

_POLICY_FILE = "policy.json"
_READY_ATTEMPTS = 50
_READY = (
    "import socket; s=socket.create_connection(('127.0.0.1',8888),1); "
    "s.sendall(b'GET /healthz HTTP/1.1\\r\\nHost: proxy\\r\\n\\r\\n'); "
    "assert b'204 No Content' in s.recv(1024)"
)


@dataclass(frozen=True, slots=True)
class BridgeState:
    alive: bool
    usage: BatchUsage | None = None


def proxy_name(run: DetachedRun) -> str:
    # Keeps the prefix by which the deploy runner knows detached containers.
    return f"{run.container_name}-llm"


def internal_network(run: DetachedRun) -> str:
    return f"{run.container_name}-internal"


def parse_usage(log: str) -> BatchUsage | None:
    """The totals from the proxy's last line, or None when there are none yet."""
    try:
        data = json.loads(log.strip().rpartition("\n")[2])[USAGE_KEY]
        return BatchUsage(
            requests=int(data["requests"]),
            input_tokens=int(data["input_tokens"]),
            output_tokens=int(data["output_tokens"]),
            unmetered=int(data["unmetered"]),
        )
    except (ValueError, KeyError, TypeError):
        return None


class DetachedBridge:
    def __init__(
        self,
        registries: ConfigurationBundle,
        resolver: ScopedSecretResolver | None,
        proxy_image: str | None,
    ) -> None:
        self._registries = registries
        self._resolver = resolver
        self._image = proxy_image

    async def create(
        self,
        run: DetachedRun,
        socket: Path,
        volumes: NodeVolumes,
        helper_image: str,
        labels: dict[str, str],
    ) -> BatchBridgeSpec:
        """Set the networks and the proxy up and start it; nothing of an earlier try is left."""
        if self._image is None:
            raise LaunchRefused("не настроен посредник для модели")
        spec = await asyncio.to_thread(self._spec, run)
        try:
            await _docker(socket, "image", "inspect", "--format", "{{.Id}}", self._image)
        except SandboxError as error:
            raise LaunchRefused(f"на узле {run.node} нет образа посредника") from error
        name = proxy_name(run)
        egress = f"{run.container_name}-egress"
        for network, options in ((internal_network(run), ("--internal",)), (egress, ())):
            await _docker(
                socket,
                "network",
                "create",
                "--driver",
                "bridge",
                *options,
                *_label_options(labels),
                network,
            )
        # No CONNECT targets: apart from model requests there is no way out.
        policy = _render_policy((), llm_bridge=spec.proxy_config)
        await volumes.create(f"{name}-policy", labels)
        await volumes.write(f"{name}-policy", _POLICY_FILE, policy, helper_image)
        await _docker(socket, *_create_arguments(name, egress, self._image, labels))
        await _docker(
            socket, "network", "connect", "--alias", PROXY_ALIAS, internal_network(run), name
        )
        await self.start(run, socket)
        return spec

    async def start(self, run: DetachedRun, socket: Path) -> None:
        """Start the proxy unless it is running, and wait until it answers."""
        name = proxy_name(run)
        await _docker(socket, "start", name)
        for _attempt in range(_READY_ATTEMPTS):
            try:
                await _docker(socket, "exec", name, "python", "-I", "-c", _READY, timeout_seconds=5)
                return
            except SandboxError:
                if not (await self.look(run, socket)).alive:
                    # The image refuses its policy: it is older than this executor.
                    raise LaunchRefused(
                        "посредник модели не запустился, обнови его образ"
                    ) from None
                await asyncio.sleep(0.1)
        raise SandboxError("detached run proxy is not ready")

    async def look(self, run: DetachedRun, socket: Path) -> BridgeState:
        name = proxy_name(run)
        running = await _docker(
            socket, "ps", "--all", "--filter", f"name=^/?{name}$", "--format", "{{.State}}"
        )
        if not running.strip():
            return BridgeState(alive=False)
        try:
            log = await _docker(socket, "logs", "--tail", "1", name, timeout_seconds=30)
        except SandboxError:
            # The next look brings the totals: they only grow.
            log = ""
        return BridgeState(alive=running.strip() == "running", usage=parse_usage(log))

    async def stop(self, run: DetachedRun, socket: Path) -> None:
        """No more model calls. The log, and with it the totals, stays until the cleanup."""
        if (await self.look(run, socket)).alive:
            await _docker(socket, "stop", "--time", "5", proxy_name(run))

    async def remove(
        self, run: DetachedRun, socket: Path, volumes: NodeVolumes, labels: dict[str, str]
    ) -> None:
        """Remove the proxy, its key and its networks. Only what carries the run's labels."""
        owned = [f"--filter=label={key}={value}" for key, value in sorted(labels.items())]
        name = proxy_name(run)
        found = await _docker(
            socket, "ps", "--all", "--quiet", "--filter", f"name=^/?{name}$", *owned
        )
        for container in found.split():
            await _docker(socket, "rm", "--force", container)
        await volumes.remove(f"{name}-policy", labels)
        networks = await _docker(socket, "network", "ls", "--quiet", *owned)
        for network in networks.split():
            await _docker(socket, "network", "rm", network)

    def _spec(self, run: DetachedRun) -> BatchBridgeSpec:
        assert run.batch_profile is not None and run.max_requests is not None
        try:
            return build_batch_bridge_spec(
                run.batch_profile, self._registries, self._resolver, max_requests=run.max_requests
            )
        except (RegistryError, SecretResolutionError, AccountAuthError, ValueError, OSError):
            # The text may name a path or a key reference on this server.
            raise LaunchRefused(f"модель {run.batch_profile} недоступна на сервере") from None


def _label_options(labels: dict[str, str]) -> list[str]:
    return [part for key, value in sorted(labels.items()) for part in ("--label", f"{key}={value}")]


def _create_arguments(
    name: str, network: str, image: str, labels: dict[str, str]
) -> tuple[Any, ...]:
    """As hardened as the proxy of a coding step; no restart, which would forget its counts."""
    return (
        "create",
        "--name",
        name,
        "--pull",
        "never",
        "--network",
        network,
        "--log-driver",
        "json-file",
        "--log-opt",
        "max-size=1m",
        "--log-opt",
        "max-file=2",
        "--read-only",
        "--user",
        "10002:10002",
        "--cap-drop",
        "ALL",
        "--security-opt",
        "no-new-privileges:true",
        "--memory",
        "268435456",
        "--memory-swap",
        "268435456",
        "--cpus",
        "0.5",
        "--pids-limit",
        "64",
        "--ulimit",
        "nofile=1024:1024",
        "--mount",
        f"type=volume,src={name}-policy,dst={POLICY_CONTAINER_PATH},"
        f"volume-subpath={_POLICY_FILE},readonly",
        *_label_options(labels),
        image,
    )
