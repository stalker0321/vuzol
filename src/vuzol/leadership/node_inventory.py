"""The servers connected to Vuzol, as a project lead may know them.

Only names, roles, limits and whether a node answers: never an address, a socket path, an SSH
user or a key.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any, Literal, get_args

from vuzol.config.models import ProviderProfileConfig
from vuzol.config.settings import ExecutionNode
from vuzol.leadership.overrides import describe_available_targets
from vuzol.ops.server_ops import NodeName

# ``unknown``: this process cannot see the tunnels, which says nothing about the node.
Reachability = Literal["reachable", "tunnel_down", "not_responding", "unknown"]

INVENTORY_KEY = "node_inventory"
_PROBE_SECONDS = 3.0
_PING = b"GET /_ping HTTP/1.0\r\nHost: docker\r\n\r\n"


async def probe_node(socket: Path) -> Reachability:
    """Ask the node's Docker for a ping through its tunnel."""
    writer: asyncio.StreamWriter | None = None
    try:
        async with asyncio.timeout(_PROBE_SECONDS):
            reader, writer = await asyncio.open_unix_connection(str(socket))
            writer.write(_PING)
            await writer.drain()
            status_line = await reader.readline()
    except PermissionError:
        return "unknown"
    except FileNotFoundError:
        return "tunnel_down" if socket.parent.is_dir() else "unknown"
    except ConnectionRefusedError:
        return "tunnel_down"
    # ValueError: a line longer than the reader's limit is no Docker answer.
    except (OSError, TimeoutError, ValueError):
        return "not_responding"
    finally:
        if writer is not None:
            writer.close()
    return "reachable" if b" 200 " in status_line else "not_responding"


async def node_inventory(
    nodes: Sequence[ExecutionNode], profiles: Iterable[ProviderProfileConfig] = ()
) -> list[dict[str, Any]]:
    """This host and every configured node, probed at once."""
    targets = describe_available_targets(nodes, profiles)
    workers = targets["worker_profiles"]
    described = {target["id"]: target for target in targets["nodes"]}
    states = await asyncio.gather(*(probe_node(node.docker_socket) for node in nodes))
    inventory: list[dict[str, Any]] = [
        {
            "id": "local",
            "label": described["local"]["label"],
            "role": "control host: runs Vuzol itself and tasks",
            "reachability": "reachable",
            "worker_profiles": [worker["id"] for worker in workers],
            "remote_ops": False,
        }
    ]
    for node, state in zip(nodes, states, strict=True):
        target = described[node.id]
        inventory.append(
            {
                "id": node.id,
                "label": target["label"],
                "aliases": target["aliases"],
                "role": "execution node: sandboxes over a permanent tunnel",
                "reachability": state,
                "worker_profiles": [
                    worker["id"]
                    for worker in workers
                    if worker["remote_capable"] and node.provider_parallelism > 0
                ],
                "provider_parallelism": node.provider_parallelism,
                "model_call_parallelism": node.model_call_parallelism,
                "geo_region": node.geo_region,
                "fetch_policy": node.fetch_policy,
                # Whether remote_* server operations may name this node.
                "remote_ops": node.id in get_args(NodeName),
            }
        )
    return inventory
