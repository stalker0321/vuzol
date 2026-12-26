"""Server operations: the allowlist, the lead's proposal and the owner's buttons."""
# ruff: noqa: RUF001

import json
import re
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, get_args
from unittest.mock import AsyncMock, MagicMock

import pytest

from tests.unit.leadership.test_tool_loop import snapshot
from vuzol.config.models import TopicConfig, TopicKind
from vuzol.discussion.domain import DomainError
from vuzol.leadership.actor import Actor, server_agent_principal
from vuzol.leadership.commands import LeadCommandName
from vuzol.leadership.model import LeadModelUnavailable
from vuzol.leadership.persistence import POLICY_REVISION
from vuzol.leadership.policy import PolicyDecision, authorize
from vuzol.leadership.provider_model import _prompt, decision_schema, parse_lead_response
from vuzol.leadership.server_ops import propose_server_op
from vuzol.ops.server_ops import (
    ApprovedServerOp,
    ComposeService,
    NodeName,
    NodeService,
    RemoteOpId,
    RestartableNodeService,
    ServerOpError,
    ServerOpId,
    can_propose_server_ops,
    enqueue_approved_op,
    server_op_in_scope,
    validate_server_op,
)
from vuzol.storage.models import ServerOpRequest
from vuzol.telegram.adapter import _callback_answer, control_update
from vuzol.telegram.controls import TelegramControlService
from vuzol.telegram.domain import ControlUpdate, IngressStatus

REPO = Path(__file__).resolve().parents[3]
INJECTIONS = [
    "gcp; id",
    "$(id)",
    "`id`",
    "gcp\n",
    " gcp",
    "../gcp",
    "--all",
    "GCP",
    "",
    "vuzol-main2",
]


NODE_OPS = (
    "remote_node_status",
    "remote_disk_cleanup",
    "remote_wireguard_status",
    "remote_firewall_preview",
)
NODE_SERVICE_OPS = {
    "remote_service_status": NodeService,
    "remote_restart_service": RestartableNodeService,
}


def _valid_requests() -> list[tuple[str, dict[str, str]]]:
    return [
        *((op, {}) for op in ("disk_status", "disk_cleanup", "service_status", "node_health")),
        *(("restart_tunnel", {"node": node}) for node in get_args(NodeName)),
        *(("restart_compose_service", {"service": name}) for name in get_args(ComposeService)),
        *((op, {"node": node}) for op in NODE_OPS for node in get_args(NodeName)),
        *(
            (op, {"node": node, "service": service})
            for op, services in NODE_SERVICE_OPS.items()
            for node in get_args(NodeName)
            for service in get_args(services)
        ),
    ]


# --- allowlist ----------------------------------------------------------------------


@pytest.mark.parametrize(("op_id", "params"), _valid_requests())
def test_allowlisted_operations_validate(op_id: str, params: dict[str, str]) -> None:
    operation = validate_server_op(op_id, params)
    assert (operation.op_id, operation.params) == (op_id, params)
    # The runner puts the title into HTML as it is.
    texts = (operation.preview, operation.verification_probe, operation.rollback_hint)
    assert all(texts) and not set("<>&{}") & set("".join((operation.title, *texts)))
    assert all(value in operation.title for value in params.values())
    mutating = "restart" in op_id or "cleanup" in op_id
    assert operation.risk == ("mutating" if mutating else "read_only")
    assert ("Только чтение" in operation.preview) is not mutating


def test_every_operation_is_covered() -> None:
    assert {op for op, _params in _valid_requests()} == set(get_args(ServerOpId))


@pytest.mark.parametrize("op_id", ["", "rm", "disk_status; id", "DISK_STATUS", None, 1, ["x"]])
def test_unknown_operations_are_refused(op_id: object) -> None:
    with pytest.raises(ServerOpError, match="server_op_unknown"):
        validate_server_op(op_id, {})


@pytest.mark.parametrize("value", [*INJECTIONS, None, 1, ["gcp"], {"x": 1}])
@pytest.mark.parametrize(
    ("op_id", "key"),
    [
        ("restart_tunnel", "node"),
        ("restart_compose_service", "service"),
        *((op, "node") for op in get_args(RemoteOpId)),
        *((op, "service") for op in NODE_SERVICE_OPS),
    ],
)
def test_unlisted_targets_are_refused(op_id: str, key: str, value: object) -> None:
    good = next(params for op, params in _valid_requests() if op == op_id)
    with pytest.raises(ServerOpError, match="server_op_params_invalid"):
        validate_server_op(op_id, {**good, key: value})


@pytest.mark.parametrize(
    ("op_id", "params"),
    [
        ("disk_status", {"node": "gcp"}),
        ("disk_cleanup", {"cmd": "id"}),
        ("disk_status", None),
        ("disk_status", "gcp"),
        ("restart_tunnel", {}),
        ("restart_tunnel", {"service": "personal"}),
        ("restart_tunnel", {"node": "gcp", "service": "personal"}),
        ("restart_tunnel", {"node": "gcp", "cmd": "id"}),
        ("restart_compose_service", {"service": "postgres"}),
        ("restart_compose_service", {"service": "searxng"}),
        ("remote_node_status", {}),
        ("remote_node_status", {"node": "local"}),
        ("remote_node_status", {"node": "gcp", "service": "docker"}),
        ("remote_restart_service", {"node": "gcp"}),
        ("remote_restart_service", {"service": "docker"}),
        ("remote_restart_service", {"node": "gcp", "service": "docker; id"}),
        ("remote_restart_service", {"node": "gcp", "service": "docker", "cmd": "id"}),
        # They can be looked at, but a restart could cut the node off.
        ("remote_restart_service", {"node": "vps-ua", "service": "tailscaled"}),
        ("remote_restart_service", {"node": "vps-ua", "service": "ufw"}),
        ("remote_service_status", {"node": "vps-ua", "service": "ssh"}),
        # A container of the Vuzol server is not a service of a node.
        ("remote_restart_service", {"node": "vps-ua", "service": "personal"}),
    ],
)
def test_wrong_parameters_are_refused(op_id: str, params: object) -> None:
    with pytest.raises(ServerOpError, match="server_op_params_invalid"):
        validate_server_op(op_id, params)


def test_unused_null_parameters_of_the_strict_schema_are_dropped() -> None:
    operation = validate_server_op("restart_tunnel", {"node": "gcp", "service": None})
    assert operation.params == {"node": "gcp"}


def _compose_services() -> dict[str, str]:
    text = (REPO / "deploy/production/compose.yaml").read_text().split("\nservices:\n", 1)[1]
    parts = re.split(r"^  ([a-z-]+):\n", text.split("\nvolumes:\n", 1)[0], flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2], strict=True))


def test_allowlisted_services_are_compose_services() -> None:
    assert set(get_args(ComposeService)) <= set(_compose_services())


def test_only_ingress_can_write_approved_requests() -> None:
    mounted = {name for name, body in _compose_services().items() if "/var/lib/vuzol/ops" in body}
    assert mounted == {"telegram-ingress"}


def test_approved_request_file_is_private_and_atomic(tmp_path: Path) -> None:
    request = ApprovedServerOp(id=uuid.uuid4(), op_id="restart_tunnel", params={"node": "gcp"})
    path = enqueue_approved_op(request, tmp_path / "ops")
    assert enqueue_approved_op(request, tmp_path / "ops") == path
    assert list(path.parent.iterdir()) == [path]
    assert path.stat().st_mode & 0o777 == 0o600
    assert json.loads(path.read_text()) == {
        "id": str(request.id),
        "op_id": "restart_tunnel",
        "params": {"node": "gcp"},
    }


# --- the lead's command -------------------------------------------------------------


def _authorize(project_id: str, actor: Actor, *, revoked: bool = False) -> PolicyDecision:
    return authorize(
        actor,
        LeadCommandName.PROPOSE_SERVER_OP,
        feature_enabled=True,
        project_id=project_id,
        goal_project_id=project_id,
        goal_owner_user_id=42,
        delegation_project_id=project_id,
        delegation_agent_principal_id=server_agent_principal(project_id),
        delegation_actions=frozenset(),
        delegation_revoked=revoked,
        delegation_expired=False,
        delegation_policy_revision=POLICY_REVISION,
    )


def test_only_remote_operations_leave_the_system_project() -> None:
    for op_id in get_args(ServerOpId):
        assert server_op_in_scope("vuzol", op_id)
        for project in ("ua-vpn", "vuzol-2", "Vuzol", ""):
            assert server_op_in_scope(project, op_id) is op_id.startswith("remote_")
    assert set(get_args(RemoteOpId)) < set(get_args(ServerOpId))
    assert can_propose_server_ops("vuzol", [])
    assert can_propose_server_ops("ua-vpn", ["local", "vps-ua"])
    assert not can_propose_server_ops("ua-vpn", ["local", "workstation"])


def test_policy_admits_a_lead_with_a_valid_delegation() -> None:
    lead = Actor.agent(server_agent_principal("vuzol"), "worker")
    assert _authorize("vuzol", lead).allowed
    assert _authorize("vuzol", lead, revoked=True).reason == "delegation_revoked"
    # propose_server_op decides which operations another project may ask for.
    other = Actor.agent(server_agent_principal("ua-vpn"), "worker")
    assert _authorize("ua-vpn", other).allowed
    assert _authorize("ua-vpn", lead).reason == "delegation_mismatch"


def _response(payload: dict[str, Any]) -> dict[str, Any]:
    return {
        "reply": "Предлагаю.",
        "commands": [{"name": "propose_server_op", "reason": "", "payload": payload}],
    }


def test_lead_response_carries_only_allowlisted_operations() -> None:
    good = {"op_id": "restart_tunnel", "params": {"node": "gcp"}, "reason": "Туннель упал"}
    (command,) = parse_lead_response(_response(good)).commands
    assert command.payload["params"] == {"node": "gcp", "service": None}
    validate_server_op(command.payload["op_id"], command.payload["params"])
    for bad in (
        {**good, "op_id": "shell"},
        {**good, "params": {"node": "gcp; id"}},
        {**good, "params": {"node": "gcp", "cmd": "id"}},
        {**good, "op_id": "remote_restart_service", "params": {"node": "gcp", "service": "ssh"}},
        {**good, "command": "id"},
        {**good, "reason": ""},
    ):
        with pytest.raises(LeadModelUnavailable):
            parse_lead_response(_response(bad))


def test_strict_schema_lets_the_model_name_a_target() -> None:
    params = decision_schema(tools_allowed=False)["$defs"]["_ServerOpParams"]
    assert params["required"] == ["node", "service"]


def test_the_prompt_offers_each_project_its_own_operations() -> None:
    assert "propose_server_op" not in _prompt(replace(snapshot(), project_id="other"))
    prompt = _prompt(replace(snapshot(), project_id="vuzol"))
    assert all(op in prompt for op in get_args(ServerOpId))

    nodes = {"node_inventory": [{"id": "local"}, {"id": "vps-ua", "remote_ops": True}]}
    prompt = _prompt(replace(snapshot(), project_id="ua-vpn", result_context=nodes))
    assert "propose_server_op" in prompt and "Never ask the owner for an SSH login" in prompt
    assert all(op in prompt for op in get_args(RemoteOpId))
    assert not any(op in prompt for op in ("restart_compose_service", "restart_tunnel"))


class _Uow:
    def __init__(self, row: ServerOpRequest | None = None, *, open_rows: tuple[Any, ...] = ()):
        self.inbox = MagicMock()
        self.inbox.receive_once = AsyncMock(return_value=(uuid.uuid4(), True))
        self.inbox.mark_processed = AsyncMock()
        self.outbox = MagicMock()
        self.outbox.enqueue = AsyncMock()
        self.session = MagicMock()
        self.session.get = AsyncMock(return_value=row)
        self.session.scalars = AsyncMock(return_value=open_rows)
        self.session.flush = AsyncMock()

    async def __aenter__(self) -> "_Uow":
        return self

    async def __aexit__(self, *_args: object) -> None:
        return None

    def card(self) -> dict[str, Any]:
        payload: dict[str, Any] = self.outbox.enqueue.await_args.kwargs["payload"]
        return payload


def _goal(project_id: str = "vuzol") -> Any:
    return SimpleNamespace(
        id=uuid.uuid4(),
        project_id=project_id,
        owner_user_id=42,
        source_chat_id=-100,
        source_thread_id=5,
    )


_PROPOSAL = {
    "op_id": "restart_compose_service",
    "params": {"service": "personal", "node": None},
    "reason": "Не отвечает <b>бот</b>",
}


@pytest.mark.anyio
async def test_proposal_is_stored_and_shown_with_buttons() -> None:
    uow = _Uow()
    row = await propose_server_op(uow, _goal(), _PROPOSAL)  # type: ignore[arg-type]

    uow.session.add.assert_called_once_with(row)
    assert (row.state, row.params, row.owner_user_id) == ("proposed", {"service": "personal"}, 42)
    card = uow.card()
    assert (card["chat_id"], card["message_thread_id"], card["message_id"]) == (-100, 5, None)
    assert "Перезапуск сервиса personal" in card["html"]
    assert "Перезапустит один контейнер personal" in card["html"]
    assert "Не отвечает &lt;b&gt;бот&lt;/b&gt;" in card["html"]
    assert "меняет состояние сервера" in card["html"]
    assert "<b>Проверка:</b> Контейнер работает" in card["html"]
    assert "<b>Откат:</b> Образ и настройки не меняются" in card["html"]
    assert card["callback_buttons"] == (
        (
            ("✅ Выполнить", f"v3:so:go:{row.id.hex}"),
            ("❌ Отмена", f"v3:so:no:{row.id.hex}"),
        ),
    )
    assert all(len(data.encode()) <= 64 for _label, data in card["callback_buttons"][0])


_REMOTE_PROPOSAL = {
    "op_id": "remote_restart_service",
    "params": {"service": "wg-quick@wg0", "node": "vps-ua"},
    "reason": "Клиенты не подключаются",
}


@pytest.mark.anyio
async def test_another_project_proposes_an_operation_on_a_node() -> None:
    uow = _Uow()
    row = await propose_server_op(uow, _goal("ua-vpn"), _REMOTE_PROPOSAL)  # type: ignore[arg-type]
    assert (row.project_id, row.state) == ("ua-vpn", "proposed")
    assert row.params == {"node": "vps-ua", "service": "wg-quick@wg0"}
    html = uow.card()["html"]
    assert "Перезапуск wg-quick@wg0 на узле vps-ua" in html
    assert "journalctl -u wg-quick@wg0" in html
    assert [label for label, _data in uow.card()["callback_buttons"][0]] == [
        "✅ Выполнить",
        "❌ Отмена",
    ]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("op_id", "params"), [item for item in _valid_requests() if "remote" not in item[0]]
)
async def test_another_project_cannot_propose_any_host_operation(
    op_id: str, params: dict[str, str]
) -> None:
    uow = _Uow()
    proposal = {"op_id": op_id, "params": params, "reason": "Нужно"}
    with pytest.raises(DomainError) as error:
        await propose_server_op(uow, _goal("ua-vpn"), proposal)  # type: ignore[arg-type]
    assert error.value.code == "system_project_only"
    uow.session.add.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("project", "change", "code"),
    [
        ("other", {}, "system_project_only"),
        ("other", {"op_id": "remote_shell"}, "server_op_unknown"),
        ("vuzol", {"op_id": "shell"}, "server_op_unknown"),
        ("vuzol", {"params": {"service": "personal; id"}}, "server_op_params_invalid"),
        ("vuzol", {"command": "id"}, "server_op_params_invalid"),
        ("vuzol", {"reason": "  "}, "server_op_reason_required"),
        ("vuzol", {"reason": "x" * 501}, "server_op_reason_required"),
    ],
)
async def test_bad_proposals_store_nothing(project: str, change: dict[str, Any], code: str) -> None:
    uow = _Uow()
    with pytest.raises(DomainError) as error:
        await propose_server_op(uow, _goal(project), {**_PROPOSAL, **change})  # type: ignore[arg-type]
    assert error.value.code == code
    uow.session.add.assert_not_called()
    uow.outbox.enqueue.assert_not_awaited()


@pytest.mark.anyio
async def test_repeated_proposal_replaces_the_open_card_but_not_a_running_operation() -> None:
    old = SimpleNamespace(state="proposed", params={"service": "personal"})
    other = SimpleNamespace(state="running", params={"service": "worker"})
    await propose_server_op(_Uow(open_rows=(old, other)), _goal(), _PROPOSAL)  # type: ignore[arg-type]
    assert (old.state, other.state) == ("cancelled", "running")

    for state in ("approved", "running"):
        busy = SimpleNamespace(state=state, params={"service": "personal"})
        with pytest.raises(DomainError) as error:
            await propose_server_op(_Uow(open_rows=(busy,)), _goal(), _PROPOSAL)  # type: ignore[arg-type]
        assert error.value.code == "server_op_pending"


# --- the owner's buttons ------------------------------------------------------------


def _row(**changes: Any) -> ServerOpRequest:
    return ServerOpRequest(
        **{
            "id": uuid.uuid4(),
            "project_id": "vuzol",
            "goal_id": uuid.uuid4(),
            "owner_user_id": 42,
            "chat_id": -100,
            "thread_id": 5,
            "op_id": "restart_tunnel",
            "params": {"node": "gcp"},
            "title": "Перезапуск туннеля gcp",
            "reason": "Туннель упал",
            "state": "proposed",
            "created_at": datetime.now(UTC),
            **changes,
        }
    )


def _press(row: ServerOpRequest, action: str = "server_op_go", **changes: Any) -> ControlUpdate:
    return ControlUpdate(
        **{
            "bot_id": "main",
            "update_id": 13,
            "callback_query_id": "cb",
            "chat_id": -100,
            "user_id": 42,
            "message_thread_id": 5,
            "message_id": 77,
            "action_kind": action,
            "server_op_id": row.id,
            **changes,
        }
    )


def _service(kind: TopicKind = TopicKind.PROJECT, project: str | None = "vuzol") -> Any:
    runtime = MagicMock()
    runtime.settings.allowed_chat_ids = {-100}
    runtime.settings.allowed_user_ids = {42, 43}
    runtime.registries.topics.resolve.return_value = TopicConfig(
        chat_id=-100,
        message_thread_id=5,
        kind=kind,
        project_id=project,
        default_workflow="simple_model_task",
    )
    return TelegramControlService(runtime, MagicMock())


@pytest.fixture
def queue(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    directory = tmp_path / "ops"
    monkeypatch.setenv("VUZOL_OPS_QUEUE_DIR", str(directory))
    return directory


def _queued(queue: Path) -> list[dict[str, Any]]:
    paths = sorted(queue.glob("*")) if queue.is_dir() else []
    return [json.loads(path.read_text()) for path in paths]


def _clear(queue: Path) -> None:
    for path in queue.iterdir():
        path.unlink()


def _use(monkeypatch: pytest.MonkeyPatch, row: ServerOpRequest | None) -> _Uow:
    uow = _Uow(row)
    monkeypatch.setattr("vuzol.telegram.server_ops.UnitOfWork", lambda _factory: uow)
    return uow


def test_callbacks_are_parsed() -> None:
    def parse(data: str) -> object:
        message = SimpleNamespace(chat=SimpleNamespace(id=-100), message_thread_id=5, message_id=77)
        update = SimpleNamespace(
            update_id=1,
            callback_query=SimpleNamespace(id="cb", data=data, message=message),
            effective_user=SimpleNamespace(id=42),
        )
        return control_update(update, "main")  # type: ignore[arg-type]

    key = uuid.uuid4()
    for word, action in (("go", "server_op_go"), ("no", "server_op_cancel")):
        parsed = parse(f"v3:so:{word}:{key.hex}")
        assert isinstance(parsed, ControlUpdate)
        assert (parsed.action_kind, parsed.server_op_id) == (action, key)
        assert (parsed.message_id, parsed.user_id) == (77, 42)
    for data in (
        "v3:so",
        "v3:so:go",
        "v3:so:go:x",
        f"v3:so:run:{key.hex}",
        f"v3:so:go:x:{key.hex}",
    ):
        assert parse(data) is None


@pytest.mark.anyio
async def test_confirm_queues_once_and_a_second_press_changes_nothing(
    queue: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = _row()
    uow = _use(monkeypatch, row)

    result = await _service().accept(_press(row))
    assert (result.status, result.reason) == (IngressStatus.HANDLED, "server_op_queued")
    assert _callback_answer(result) == ("⏳ Выполняю...", False)
    assert (row.state, row.decided_by_user_id, row.card_message_id) == ("approved", 42, 77)
    (request,) = _queued(queue)
    assert (request["id"], request["params"]) == (str(row.id), {"node": "gcp"})
    assert uow.card()["message_id"] == 77 and "⏳ Выполняю..." in uow.card()["html"]
    assert uow.card()["callback_buttons"] == ()

    _clear(queue)
    uow.outbox.enqueue.reset_mock()
    for action in ("server_op_go", "server_op_cancel"):
        again = await _service().accept(_press(row, action, update_id=14))
        assert (again.status, again.reason) == (IngressStatus.DUPLICATE, "server_op_decided")
        assert _callback_answer(again)[0] == "По этой операции решение уже принято."
    assert row.state == "approved" and _queued(queue) == []
    uow.outbox.enqueue.assert_not_awaited()


@pytest.mark.anyio
async def test_another_project_confirms_only_its_own_remote_operation(
    queue: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    remote = {
        "op_id": "remote_restart_service",
        "params": {"node": "vps-ua", "service": "docker"},
    }
    row = _row(project_id="ua-vpn", **remote)
    _use(monkeypatch, row)
    refused = await _service(project="pharos").accept(_press(row))
    assert refused.status is IngressStatus.REJECTED and row.state == "proposed"
    result = await _service(project="ua-vpn").accept(_press(row))
    assert (result.reason, row.state) == ("server_op_queued", "approved")
    (request,) = _queued(queue)
    assert request["params"] == remote["params"]

    # A row that should never have existed is not approved either.
    _clear(queue)
    row = _row(project_id="ua-vpn", op_id="disk_cleanup", params={})
    _use(monkeypatch, row)
    refused = await _service(project="ua-vpn").accept(_press(row))
    assert refused.status is IngressStatus.REJECTED
    assert row.state == "proposed" and not _queued(queue)


@pytest.mark.anyio
async def test_cancel_closes_the_card_and_queues_nothing(
    queue: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = _row()
    uow = _use(monkeypatch, row)
    result = await _service().accept(_press(row, "server_op_cancel"))
    assert (result.status, result.reason) == (IngressStatus.HANDLED, "server_op_cancelled")
    assert row.state == "cancelled" and not _queued(queue)
    assert "Операция отменена." in uow.card()["html"] and uow.card()["message_id"] == 77
    assert (await _service().accept(_press(row))).reason == "server_op_decided"
    assert not _queued(queue)


@pytest.mark.anyio
async def test_a_card_older_than_a_day_no_longer_runs_but_can_be_cancelled(
    queue: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    row = _row(created_at=datetime.now(UTC) - timedelta(hours=24, minutes=1))
    uow = _use(monkeypatch, row)
    result = await _service().accept(_press(row))
    assert (result.status, result.reason) == (IngressStatus.REJECTED, "server_op_expired")
    text, alert = _callback_answer(result)
    assert text is not None and "Попроси лида прислать новую" in text and alert
    assert len(text) <= 200
    assert row.state == "proposed" and not _queued(queue)
    uow.outbox.enqueue.assert_not_awaited()

    cancelled = await _service().accept(_press(row, "server_op_cancel"))
    assert (cancelled.reason, row.state) == ("server_op_cancelled", "cancelled")

    fresh = _row(created_at=datetime.now(UTC) - timedelta(hours=23, minutes=59))
    _use(monkeypatch, fresh)
    assert (await _service().accept(_press(fresh))).reason == "server_op_queued"


@pytest.mark.anyio
async def test_redelivered_update_is_ignored(queue: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    row = _row()
    uow = _use(monkeypatch, row)
    uow.inbox.receive_once.return_value = (uuid.uuid4(), False)
    assert (await _service().accept(_press(row))).status is IngressStatus.DUPLICATE
    assert row.state == "proposed" and not _queued(queue)


@pytest.mark.anyio
@pytest.mark.parametrize("action", ["server_op_go", "server_op_cancel"])
@pytest.mark.parametrize(
    "case",
    ["stranger", "other_allowed_user", "other_chat", "other_thread", "system", "other", "no_row"],
)
async def test_presses_out_of_scope_are_refused(
    queue: Path, monkeypatch: pytest.MonkeyPatch, case: str, action: str
) -> None:
    row = _row(**({"thread_id": 6} if case == "other_thread" else {}))
    uow = _use(monkeypatch, None if case == "no_row" else row)
    changes = {
        "stranger": {"user_id": 7},
        "other_allowed_user": {"user_id": 43},
        "other_chat": {"chat_id": -200},
    }.get(case, {})
    service = {
        "system": lambda: _service(TopicKind.SYSTEM, None),
        "other": lambda: _service(project="other"),
    }.get(case, _service)()

    result = await service.accept(_press(row, action, **changes))

    assert result.status is IngressStatus.REJECTED
    assert row.state == "proposed" and not _queued(queue)
    uow.outbox.enqueue.assert_not_awaited()


@pytest.mark.anyio
@pytest.mark.parametrize("case", ["unwritable", "no_longer_allowed"])
async def test_approval_that_cannot_be_queued_stays_open(
    queue: Path, monkeypatch: pytest.MonkeyPatch, case: str
) -> None:
    row = _row(**({"params": {"node": "retired"}} if case == "no_longer_allowed" else {}))
    if case == "unwritable":
        monkeypatch.setenv("VUZOL_OPS_QUEUE_DIR", "/dev/null/ops")
    _use(monkeypatch, row)
    result = await _service().accept(_press(row))
    assert (result.status, result.reason) == (IngressStatus.REJECTED, "server_op_unavailable")
    assert row.state == "proposed"


def test_host_allowlist_matches_the_catalog() -> None:
    script = (REPO / "deploy/production/vuzol-ops-runner.sh").read_text()
    body = script.split("run_op() {", 1)[1].split("\n}", 1)[0]
    expected = {
        f"{op} " + " ".join(f"{key}={value}" for key, value in sorted(params.items()))
        for op, params in _valid_requests()
    }
    assert set(re.findall(r'^    "([^"]+)"\) ', body, re.MULTILINE)) == expected
