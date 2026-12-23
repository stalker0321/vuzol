"""Allowlisted server operations the ``vuzol`` lead may propose and only the owner may run.

Nothing here carries a command. A request is an operation id plus at most one allowlisted
name; the commands live in ``deploy/production/vuzol-ops-runner.sh``, which repeats the
allowlist on the host. The approved request reaches it as a file in a directory only the
Telegram ingress container can write.
"""

import os
import tempfile
import uuid
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, get_args

from pydantic import BaseModel, ConfigDict

# Only the system project's lead may propose server operations.
SERVER_OPS_PROJECT_ID = "vuzol"

DEFAULT_QUEUE_DIR = Path("/var/lib/vuzol/ops")
QUEUE_DIR_ENV = "VUZOL_OPS_QUEUE_DIR"

ServerOpId = Literal[
    "disk_status",
    "disk_cleanup",
    "service_status",
    "restart_tunnel",
    "restart_compose_service",
    "node_health",
]
NodeName = Literal["gcp", "vps-ua"]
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


class ServerOpError(ValueError):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True, slots=True)
class _Spec:
    title: str
    summary: str
    param: str | None = None
    choices: tuple[str, ...] = ()


_CATALOG: dict[str, _Spec] = {
    "disk_status": _Spec(
        "Проверка диска",
        "Только чтение: свободное место, объём данных Docker, размер релизов и журналов.",
    ),
    "disk_cleanup": _Spec(
        "Очистка диска",
        "Удалит неиспользуемые образы Docker без тега, кэш сборки сверх 500 МБ, "
        "системные журналы сверх 100 МБ и кэш пакетов apt. Работающие контейнеры, "
        "песочницы исполнителя и данные не затрагиваются.",
    ),
    "service_status": _Spec(
        "Состояние сервисов",
        "Только чтение: службы Vuzol, туннели к узлам и контейнеры.",
    ),
    "restart_tunnel": _Spec(
        "Перезапуск туннеля {value}",
        "Перезапустит SSH-туннель к узлу {value} и проверит связь. "
        "Задачи, которые сейчас выполняются на этом узле, могут прерваться.",
        "node",
        get_args(NodeName),
    ),
    "restart_compose_service": _Spec(
        "Перезапуск сервиса {value}",
        "Перезапустит один контейнер {value} и проверит, что он работает. "
        "Текущая работа контейнера ненадолго прервётся.",
        "service",
        get_args(ComposeService),
    ),
    "node_health": _Spec(
        "Проверка узлов",
        "Только чтение: отвечает ли Docker на узлах gcp и vps-ua.",
    ),
}


@dataclass(frozen=True, slots=True)
class ServerOp:
    """One validated operation. Build it only with :func:`validate_server_op`."""

    op_id: str
    params: dict[str, str]
    title: str
    summary: str


def validate_server_op(op_id: object, params: object) -> ServerOp:
    """Match a request against the allowlist exactly; anything else is refused."""

    spec = _CATALOG.get(op_id) if isinstance(op_id, str) else None
    if spec is None:
        raise ServerOpError("server_op_unknown")
    if not isinstance(params, Mapping):
        raise ServerOpError("server_op_params_invalid")
    # The model's strict JSON contract sends every parameter, unused ones as null.
    given = {key: value for key, value in params.items() if value is not None}
    value = "" if spec.param is None else given.pop(spec.param, None)
    if given or not isinstance(value, str) or (spec.param and value not in spec.choices):
        raise ServerOpError("server_op_params_invalid")
    assert isinstance(op_id, str)
    return ServerOp(
        op_id=op_id,
        params={spec.param: value} if spec.param else {},
        title=spec.title.format(value=value),
        summary=spec.summary.format(value=value),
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
