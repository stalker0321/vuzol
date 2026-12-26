"""Allowlisted server operations a project lead may propose and only the owner may run.

Nothing here carries a command. A request is an operation id plus allowlisted names; the
commands live in ``deploy/production/vuzol-ops-runner.sh``, which repeats the allowlist on
the host. The approved request reaches it as a file in a directory only the Telegram ingress
container can write.

Operations on the Vuzol server itself belong to the ``vuzol`` project. Every project may
propose the ``remote_*`` ones, which run on a connected node.
"""
# ruff: noqa: RUF001

import os
import tempfile
import uuid
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, get_args

from pydantic import BaseModel, ConfigDict

# Only the system project's lead may propose operations on the Vuzol server itself.
SERVER_OPS_PROJECT_ID = "vuzol"

DEFAULT_QUEUE_DIR = Path("/var/lib/vuzol/ops")
QUEUE_DIR_ENV = "VUZOL_OPS_QUEUE_DIR"

RemoteOpId = Literal[
    "remote_node_status",
    "remote_service_status",
    "remote_disk_cleanup",
    "remote_wireguard_status",
    "remote_firewall_preview",
    "remote_restart_service",
]
ServerOpId = Literal[
    "disk_status",
    "disk_cleanup",
    "service_status",
    "restart_tunnel",
    "restart_compose_service",
    "node_health",
    "remote_node_status",
    "remote_service_status",
    "remote_disk_cleanup",
    "remote_wireguard_status",
    "remote_firewall_preview",
    "remote_restart_service",
]
NodeName = Literal["gcp", "vps-ua", "vuzol-main"]
# postgres is left out on purpose: the queue and the result delivery depend on it.
ComposeService = Literal[
    "personal",
    "interpreter",
    "worker",
    "mcp",
    "telegram-ingress",
    "telegram-delivery",
    "memory-writer",
]
# tailscaled and ufw can be looked at but not restarted: either can cut the node off.
RestartableNodeService = Literal["wg-quick@wg0", "docker", "microsocks-tailscale"]
NodeService = Literal["wg-quick@wg0", "docker", "microsocks-tailscale", "tailscaled", "ufw"]
OpRisk = Literal["read_only", "mutating"]


class ServerOpError(ValueError):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class _Spec:
    """One reviewed runbook. The texts are what the owner reads before approving."""

    title: str
    # What will run, and where.
    preview: str
    risk: OpRisk
    # What the runner looks at to call the operation successful.
    verification_probe: str
    rollback_hint: str = "Не нужен: операция ничего не меняет."
    # Every parameter is required and takes one of the listed names.
    params: Mapping[str, tuple[str, ...]] = field(default_factory=dict)


_NODES = get_args(NodeName)

_CATALOG: dict[str, _Spec] = {
    "disk_status": _Spec(
        "Проверка диска",
        "Только чтение: свободное место, объём данных Docker, размер релизов и журналов.",
        "read_only",
        "Все команды чтения ответили.",
    ),
    "disk_cleanup": _Spec(
        "Очистка диска",
        "Удалит неиспользуемые образы Docker без тега, кэш сборки сверх 500 МБ, "
        "системные журналы сверх 100 МБ и кэш пакетов apt. Работающие контейнеры, "
        "песочницы исполнителя и данные не затрагиваются.",
        "mutating",
        "Каждый шаг завершился без ошибки; в отчёте свободное место до и после.",
        "Удалённое не вернуть, но кэш и образы соберутся или скачаются заново.",
    ),
    "service_status": _Spec(
        "Состояние сервисов",
        "Только чтение: службы Vuzol, туннели к узлам и контейнеры.",
        "read_only",
        "systemd и Docker ответили.",
    ),
    "restart_tunnel": _Spec(
        "Перезапуск туннеля {node}",
        "Перезапустит SSH-туннель к узлу {node} и проверит связь. "
        "Задачи, которые сейчас выполняются на этом узле, могут прерваться.",
        "mutating",
        "Служба туннеля активна, и Docker на узле отвечает.",
        "Настройки не меняются; если связь не вернулась, перезапуск можно повторить.",
        {"node": _NODES},
    ),
    "restart_compose_service": _Spec(
        "Перезапуск сервиса {service}",
        "Перезапустит один контейнер {service} и проверит, что он работает. "
        "Текущая работа контейнера ненадолго прервётся.",
        "mutating",
        "Контейнер работает и не перезапускается по кругу.",
        "Образ и настройки не меняются; при сбое поможет откат на прошлый релиз.",
        {"service": get_args(ComposeService)},
    ),
    "node_health": _Spec(
        "Проверка узлов",
        "Только чтение: отвечает ли Docker на узлах gcp, vps-ua и vuzol-main.",
        "read_only",
        "Docker ответил на каждом узле.",
    ),
    "remote_node_status": _Spec(
        "Состояние узла {node}",
        "Только чтение на узле {node}: время работы, диск, память, Docker, работающие и "
        "упавшие службы.",
        "read_only",
        "Узел ответил на все команды чтения.",
        params={"node": _NODES},
    ),
    "remote_service_status": _Spec(
        "Служба {service} на узле {node}",
        "Только чтение на узле {node}: состояние службы {service} в systemd, без журнала и "
        "командной строки.",
        "read_only",
        "systemd на узле ответил.",
        params={"node": _NODES, "service": get_args(NodeService)},
    ),
    "remote_disk_cleanup": _Spec(
        "Очистка диска на узле {node}",
        "На узле {node} удалит образы системного Docker без тега, кэш сборки сверх 500 МБ, "
        "системные журналы сверх 100 МБ и кэш пакетов apt. Работающие контейнеры и данные "
        "не затрагиваются.",
        "mutating",
        "Каждый шаг завершился без ошибки; в отчёте свободное место до и после.",
        "Удалённое не вернуть, но кэш и образы соберутся или скачаются заново.",
        {"node": _NODES},
    ),
    "remote_wireguard_status": _Spec(
        "WireGuard на узле {node}",
        "Только чтение на узле {node}: интерфейсы и пиры WireGuard, адрес wg0 и состояние ufw. "
        "Закрытые и общие ключи не выводятся.",
        "read_only",
        "Узел ответил на все команды чтения.",
        params={"node": _NODES},
    ),
    "remote_firewall_preview": _Spec(
        "Правила сети на узле {node}",
        "Только чтение на узле {node}: действующие правила ufw и открытые порты. "
        "Правила не меняются.",
        "read_only",
        "Узел ответил на все команды чтения.",
        params={"node": _NODES},
    ),
    "remote_restart_service": _Spec(
        "Перезапуск {service} на узле {node}",
        "На узле {node} проверит настройки службы {service} и перезапустит её. С ошибкой в "
        "настройках перезапуска не будет. Соединения через неё ненадолго прервутся, а "
        "вместе с docker перезапустятся его контейнеры.",
        "mutating",
        "После перезапуска узел доступен по SSH, служба дважды подряд активна и отвечает.",
        "Настройки не меняются, откатывать нечего. Если служба не поднялась, на узле нужны "
        "systemctl status и journalctl -u {service}; доступ по SSH от неё не зависит.",
        {"node": _NODES, "service": get_args(RestartableNodeService)},
    ),
}


@dataclass(frozen=True, slots=True)
class ServerOp:
    """One validated operation. Build it only with :func:`validate_server_op`."""

    op_id: str
    params: dict[str, str]
    title: str
    preview: str
    risk: OpRisk
    verification_probe: str
    rollback_hint: str


def server_op_in_scope(project_id: str, op_id: str) -> bool:
    """The Vuzol server belongs to its own project; connected nodes serve every project."""
    return project_id == SERVER_OPS_PROJECT_ID or op_id in get_args(RemoteOpId)


def server_op_ids(project_id: str) -> list[str]:
    return [op_id for op_id in _CATALOG if server_op_in_scope(project_id, op_id)]


def can_propose_server_ops(project_id: str, node_ids: Iterable[str]) -> bool:
    """Whether a project has anything to propose, given the nodes connected here."""
    return project_id == SERVER_OPS_PROJECT_ID or not set(_NODES).isdisjoint(node_ids)


def validate_server_op(op_id: object, params: object) -> ServerOp:
    """Match a request against the allowlist exactly; anything else is refused."""

    spec = _CATALOG.get(op_id) if isinstance(op_id, str) else None
    if spec is None:
        raise ServerOpError("server_op_unknown")
    if not isinstance(params, Mapping):
        raise ServerOpError("server_op_params_invalid")
    # The model's strict JSON contract sends every parameter, unused ones as null.
    given = {key: value for key, value in params.items() if value is not None}
    if set(given) != set(spec.params) or any(
        not isinstance(given[key], str) or given[key] not in choices
        for key, choices in spec.params.items()
    ):
        raise ServerOpError("server_op_params_invalid")
    assert isinstance(op_id, str)
    return ServerOp(
        op_id=op_id,
        params={key: given[key] for key in spec.params},
        title=spec.title.format(**given),
        preview=spec.preview.format(**given),
        risk=spec.risk,
        verification_probe=spec.verification_probe.format(**given),
        rollback_hint=spec.rollback_hint.format(**given),
    )


class ApprovedServerOp(BaseModel):
    """What the host runner reads. It checks every field again."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: uuid.UUID
    op_id: ServerOpId
    params: dict[str, str]


def ops_queue_dir(queue_dir: Path | None = None) -> Path:
    if queue_dir is not None:
        return queue_dir
    override = os.environ.get(QUEUE_DIR_ENV)
    return Path(override) if override else DEFAULT_QUEUE_DIR


def enqueue_approved_op(request: ApprovedServerOp, queue_dir: Path | None = None) -> Path:
    """Publish one approved request atomically; writing it again replaces the same file."""

    directory = ops_queue_dir(queue_dir)
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{request.id}.json"
    # mkstemp creates 0600: only the ingress user and the root runner need the file.
    descriptor, temporary = tempfile.mkstemp(dir=directory, prefix=".op-", suffix=".tmp")
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8") as handle:
            handle.write(request.model_dump_json())
        os.replace(temporary, target)
    finally:
        Path(temporary).unlink(missing_ok=True)
    return target
