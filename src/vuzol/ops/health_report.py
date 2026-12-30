"""Daily health summary for the owner: what needs attention, in one Telegram message.

Problems used to pile up silently (a disk at 91%, runs blocked for weeks) until someone
went digging. Host facts (disk, systemd units, containers, the OpenCode usage export) and
database facts are gathered separately so each part can be tested without the other.
"""

from __future__ import annotations

import html
import json
import os
import re
import subprocess
from collections import Counter
from collections.abc import Collection, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Literal

from sqlalchemy import and_, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from vuzol.leadership.persistence import LeadJob, ManagedGoal
from vuzol.ops.deploy_queue import deploy_queued_since
from vuzol.providers.subscription_limits import short_unavailable_detail
from vuzol.storage.models import (
    Event,
    ModelCall,
    Run,
    ServerOpRequest,
    Step,
    SubscriptionLimitSnapshotRow,
    Task,
    TransactionalOutbox,
)
from vuzol.storage.types import DeliveryStatus, RunStatus, StepStatus, TaskStatus
from vuzol.telegram.attention import ATTENTION_REASONS

DISK_WARN_PERCENT = 85.0
DISK_FAIL_PERCENT = 92.0
BACKUP_MAX_AGE = timedelta(hours=26)
# Longest silence of a timer, by unit name without the suffix, and how the owner reads it.
TIMER_MAX_AGE = {
    "vuzol-retention": (timedelta(hours=26), "26 ч"),
    "vuzol-ops-runner": (timedelta(minutes=5), "5 мин"),
    "vuzol-deploy-runner": (timedelta(minutes=5), "5 мин"),
}
TUNNEL_PATTERNS = ("vuzol-node-tunnel@*.service", "vuzol-browser-tunnel@*.service")
OUTBOX_OVERDUE_AGE = timedelta(minutes=10)
DEPLOY_QUEUE_MAX_AGE = timedelta(minutes=30)
SERVER_OP_MAX_WAIT = timedelta(minutes=5)
# Above this a retention run that removes nothing is worth a look.
RETENTION_IDLE_DISK_PERCENT = 80.0
USAGE_EXPORT_MAX_AGE = timedelta(minutes=15)
QUOTA_WARN_PERCENT = 80.0
STUCK_LEASE_GRACE = timedelta(minutes=10)
STUCK_QUEUE_AGE = timedelta(hours=1)
WINDOW = timedelta(hours=24)
# The collector runs every few minutes; older rows belong to retired accounts.
ACCOUNT_SNAPSHOT_MAX_AGE = timedelta(hours=2)
# Details that say nothing about the account itself.
_NO_ACCOUNT_NEWS = frozenset({"collector_not_supported", "limits_not_collected"})
# Owner-chosen pauses are not problems.
_QUIET_WAITING_REASONS = frozenset({"owner_pause"})
# The next move is the owner's, so nothing in the task is stuck.
_OWNER_TASK_STATUSES = frozenset(
    {TaskStatus.WAITING_APPROVAL, TaskStatus.AWAITING_USER, TaskStatus.PAUSED}
)

Level = Literal["ok", "warn", "fail"]


@dataclass(frozen=True, slots=True)
class Finding:
    level: Level
    text: str


@dataclass(frozen=True, slots=True)
class UnitState:
    active: str
    restarts: int = 0
    result: str = "success"
    last_exit: datetime | None = None
    installed: bool = True
    # Timers only. Unlike last_exit it survives a reboot when the timer is persistent.
    last_trigger: datetime | None = None


@dataclass(frozen=True, slots=True)
class TimerState:
    timer: UnitState
    service: UnitState


@dataclass(frozen=True, slots=True)
class HostFacts:
    disk_used_percent: float
    services: dict[str, UnitState] = field(default_factory=dict)
    backup: UnitState | None = None
    # Keys of TIMER_MAX_AGE, only those installed on this host.
    timers: dict[str, TimerState] = field(default_factory=dict)
    tunnels: dict[str, UnitState] = field(default_factory=dict)
    expected_containers: tuple[str, ...] = ()
    # Compose service -> "running" or what is wrong; None when Docker could not be asked.
    containers: dict[str, str] | None = None
    deploy_queued_since: datetime | None = None
    # Owner 2026-11-25: every OpenCode account's usage snapshot, by account id.
    usage_snapshots: dict[str, dict[str, object]] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class DatabaseFacts:
    blocked_runs: int = 0
    oldest_blocked: datetime | None = None
    stuck_steps: int = 0
    waiting_goals: tuple[tuple[str, str], ...] = ()
    failed_jobs: dict[str, int] = field(default_factory=dict)
    failed_model_calls: dict[str, int] = field(default_factory=dict)
    undelivered: dict[str, int] = field(default_factory=dict)
    # Destinations whose messages nobody picks up.
    overdue_outbox: tuple[str, ...] = ()
    # Titles of approved server operations the host runner has not started.
    waiting_server_ops: tuple[str, ...] = ()
    # What the last nightly sweep removed; None without a recent sweep.
    retention_cleaned: int | None = None
    # (profile id, collector detail code or "exhausted")
    accounts: tuple[tuple[str, str], ...] = ()


def evaluate(host: HostFacts, db: DatabaseFacts, *, now: datetime) -> list[Finding]:
    findings: list[Finding] = []
    disk = host.disk_used_percent
    if disk >= DISK_WARN_PERCENT:
        level: Level = "fail" if disk >= DISK_FAIL_PERCENT else "warn"
        findings.append(Finding(level, f"Диск занят на {disk:.0f}%"))
    for name, unit in sorted(host.services.items()):
        if unit.active != "active":
            findings.append(Finding("fail", f"{name}: {unit.active}"))
        elif unit.restarts:
            findings.append(Finding("warn", f"{name}: перезапусков {unit.restarts}"))
    if host.backup is None or host.backup.last_exit is None:
        findings.append(Finding("fail", "Бэкап ещё ни разу не завершился"))
    elif host.backup.result != "success":
        findings.append(Finding("fail", f"Последний бэкап упал: {host.backup.result}"))
    elif now - host.backup.last_exit > BACKUP_MAX_AGE:
        findings.append(Finding("fail", f"Бэкапа не было {_age(now - host.backup.last_exit)}"))
    findings.extend(_timers(host.timers, now=now))
    for name, unit in sorted(host.tunnels.items()):
        if unit.active != "active":
            findings.append(Finding("fail", f"{name}: {unit.active}"))
    findings.extend(_containers(host))
    # The texts below hold no ages or counts: a changed text would alert again.
    if host.deploy_queued_since and now - host.deploy_queued_since > DEPLOY_QUEUE_MAX_AGE:
        findings.append(
            Finding(
                "fail",
                "Выкатка не завершается дольше 30 мин, новые задачи придержаны: проверь вручную",
            )
        )
    for title in db.waiting_server_ops:
        findings.append(
            Finding("fail", f"Операция «{title}» не запускается дольше 5 мин: проверь вручную")
        )
    if db.overdue_outbox:
        names = ", ".join(db.overdue_outbox)
        findings.append(Finding("fail", f"Сообщения не отправляются дольше 10 мин: {names}"))
    findings.extend(_idle_retention(host, db))
    for account, snapshot in sorted(host.usage_snapshots.items()):
        findings.extend(_usage(account, snapshot, now=now))
    if db.blocked_runs:
        oldest = f", старейший {_age(now - db.oldest_blocked)}" if db.oldest_blocked else ""
        findings.append(Finding("warn", f"Задач ждут решения: {db.blocked_runs}{oldest}"))
    if db.stuck_steps:
        findings.append(Finding("fail", f"Зависших шагов: {db.stuck_steps}"))
    for project, reason in db.waiting_goals:
        label = ATTENTION_REASONS[reason][1] if reason in ATTENTION_REASONS else reason
        findings.append(Finding("warn", f"Цель в {project}: {label}"))
    for title, counts in (
        ("Исследования упали", db.failed_jobs),
        ("Вызовы моделей упали", db.failed_model_calls),
        ("Сообщения не доставлены", db.undelivered),
    ):
        if counts:
            detail = ", ".join(f"{key}: {count}" for key, count in sorted(counts.items()))
            findings.append(Finding("warn", f"{title} за сутки: {detail}"))
    for profile_id, detail in db.accounts:
        # Live 2026-11-23: OpenCode C lost its Go subscription and lead turns failed
        # for hours before anyone looked.
        text = "лимит исчерпан" if detail == "exhausted" else short_unavailable_detail(detail)
        level = "fail" if detail == "go_entitlement_missing" else "warn"
        findings.append(Finding(level, f"Аккаунт {profile_id}: {text}"))
    return findings


def _timers(timers: dict[str, TimerState], *, now: datetime) -> list[Finding]:
    findings = []
    for name, state in sorted(timers.items()):
        max_age, label = TIMER_MAX_AGE[name]
        timer, service = state.timer, state.service
        # A deploy finished a moment ago started long ago, so its end counts too.
        seen = max(filter(None, (timer.last_trigger, service.last_exit)), default=None)
        if timer.active != "active":
            findings.append(Finding("fail", f"{name}.timer: {timer.active}"))
        elif service.active == "activating":
            continue  # Running now; systemd limits how long.
        elif service.result != "success":
            findings.append(Finding("fail", f"{name}: последний запуск упал: {service.result}"))
        elif seen is None or now - seen > max_age:
            findings.append(Finding("fail", f"{name}: не запускался дольше {label}"))
    return findings


def _containers(host: HostFacts) -> list[Finding]:
    if not host.expected_containers:
        return []
    if host.containers is None:
        return [Finding("warn", "Состояние контейнеров неизвестно: Docker недоступен")]
    states = {name: host.containers.get(name, "не найден") for name in host.expected_containers}
    return [
        Finding("fail", f"Контейнер {name}: {state}")
        for name, state in states.items()
        if state != "running"
    ]


def _idle_retention(host: HostFacts, db: DatabaseFacts) -> list[Finding]:
    if db.retention_cleaned != 0 or host.disk_used_percent <= RETENTION_IDLE_DISK_PERCENT:
        return []
    return [Finding("warn", "Очистка ничего не удалила, хотя диск занят больше чем на 80%")]


def render(findings: list[Finding]) -> str:
    if not findings:
        return "🟢 <b>Vuzol: всё в порядке</b>"
    worst = "fail" if any(f.level == "fail" for f in findings) else "warn"
    icon = {"fail": "🔴", "warn": "🟡"}
    lines = [f"{icon[worst]} <b>Vuzol: требует внимания ({len(findings)})</b>"]
    ordered = sorted(findings, key=lambda f: f.level != "fail")
    lines.extend(f"{icon[f.level]} {html.escape(f.text)}" for f in ordered)
    return "\n".join(lines)


ALERT_RESTART_THRESHOLD = 2


def evaluate_alerts(host: HostFacts, db: DatabaseFacts, *, now: datetime) -> list[Finding]:
    """Return urgent operational findings suitable for near-real-time alerting."""

    urgent: list[Finding] = [f for f in evaluate(host, db, now=now) if f.level == "fail"]
    for name, unit in sorted(host.services.items()):
        if unit.active == "active" and unit.restarts >= ALERT_RESTART_THRESHOLD:
            urgent.append(Finding("warn", f"{name}: перезапусков {unit.restarts}"))
    if db.undelivered:
        detail = ", ".join(f"{key}: {count}" for key, count in sorted(db.undelivered.items()))
        urgent.append(Finding("warn", f"Сообщения не доставлены за сутки: {detail}"))
    urgent.extend(_idle_retention(host, db))
    return urgent


_RESTARTS_RE = re.compile(r"^(.+: перезапусков) \d+$")
_UNDELIVERED_RE = re.compile(r"^Сообщения не доставлены за сутки: (.+)$")
_UNDELIVERED_ITEM_COUNT_RE = re.compile(r":\s*\d+$")
_STUCK_STEPS_RE = re.compile(r"^Зависших шагов: \d+$")
_DISK_USED_RE = re.compile(r"^Диск занят на \d+%$")
_BACKUP_MISSING_RE = re.compile(r"^Бэкапа не было .+$")


def alert_fingerprint(text: str) -> str:
    """Normalize volatile counters/ages so ongoing incidents do not re-alert."""

    if match := _RESTARTS_RE.match(text):
        return match.group(1)
    if match := _UNDELIVERED_RE.match(text):
        items = [
            _UNDELIVERED_ITEM_COUNT_RE.sub("", item.strip()) for item in match.group(1).split(",")
        ]
        return f"Сообщения не доставлены за сутки: {', '.join(items)}"
    if _STUCK_STEPS_RE.match(text):
        return "Зависших шагов"
    if _DISK_USED_RE.match(text):
        return "Диск занят"
    if _BACKUP_MISSING_RE.match(text):
        return "Бэкапа не было"
    return text


def plan_alert_message(
    alerts: Sequence[Finding], previous_active: Sequence[str]
) -> tuple[str | None, list[str]]:
    """Decide whether to emit an alert or recovery message without repeating noise."""

    current = sorted({alert_fingerprint(finding.text) for finding in alerts})
    previous = {alert_fingerprint(item) for item in previous_active}
    new_findings = [
        finding for finding in alerts if alert_fingerprint(finding.text) not in previous
    ]
    if new_findings:
        worst = "fail" if any(f.level == "fail" for f in alerts) else "warn"
        icon = {"fail": "🔴", "warn": "🟡"}
        lines = [f"🚨 <b>Vuzol: оперативный алерт ({len(alerts)})</b>"]
        ordered = sorted(alerts, key=lambda f: f.level != "fail")
        lines.extend(f"{icon[f.level]} {html.escape(f.text)}" for f in ordered)
        # Keep worst evaluated so callers/readers know severity ordering is intentional.
        assert worst in icon
        return "\n".join(lines), current
    if not current and previous:
        return "🟢 <b>Vuzol: оперативные алерты сняты</b>", []
    return None, current


def load_alert_state(path: Path) -> list[str]:
    """Load previously active alert texts; missing or malformed files reset cleanly."""

    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    active = raw.get("active") if isinstance(raw, dict) else None
    if not isinstance(active, list):
        return []
    return [item for item in active if isinstance(item, str)]


def save_alert_state(path: Path, active: Sequence[str]) -> None:
    """Atomically persist active alert fingerprints for the next poll."""

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(f"{path.suffix}.tmp.{os.getpid()}")
    tmp.write_text(json.dumps({"active": list(active)}, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def _usage(account: str, snapshot: dict[str, object], *, now: datetime) -> list[Finding]:
    generated = _parse_time(snapshot.get("generated_at"))
    if generated is None or now - generated > USAGE_EXPORT_MAX_AGE:
        return [Finding("warn", f"Учёт лимитов OpenCode {account} не обновляется")]
    findings = []
    windows = snapshot.get("windows")
    for window in windows if isinstance(windows, list) else []:
        if not isinstance(window, dict):
            continue
        used = window.get("used_percent")
        if isinstance(used, int | float) and used >= QUOTA_WARN_PERCENT:
            findings.append(
                Finding("warn", f"OpenCode {account}, окно {window.get('id')}: {used:.0f}%")
            )
    return findings


async def database_facts(
    session: AsyncSession,
    *,
    now: datetime,
    active_profile_ids: Collection[str] | None = None,
) -> DatabaseFacts:
    since = now - WINDOW
    blocked = (
        await session.execute(
            select(func.count(), func.min(Run.updated_at)).where(Run.status == RunStatus.BLOCKED)
        )
    ).one()
    expired = await session.scalar(
        select(func.count())
        .select_from(Step)
        .where(
            Step.status.in_((StepStatus.LEASED, StepStatus.RUNNING)),
            Step.lease_expires_at < now - STUCK_LEASE_GRACE,
        )
    )
    earlier = aliased(Step)
    waits_for_earlier_step = (
        select(earlier.id)
        .where(
            earlier.run_id == Step.run_id,
            earlier.ordinal < Step.ordinal,
            earlier.status != StepStatus.COMPLETED,
        )
        .exists()
    )
    starved = await session.scalar(
        select(func.count())
        .select_from(Step)
        .join(Run, Run.id == Step.run_id)
        .join(Task, Task.id == Run.task_id)
        .where(
            Run.status == RunStatus.RUNNING,
            Task.status.not_in(tuple(_OWNER_TASK_STATUSES)),
            or_(
                Step.status == StepStatus.QUEUED,
                and_(Step.status == StepStatus.PENDING, ~waits_for_earlier_step),
            ),
            Step.available_at < now - STUCK_QUEUE_AGE,
            # Queueing a step keeps the available_at of its creation, hours ago in a long run.
            Step.updated_at < now - STUCK_QUEUE_AGE,
        )
    )
    waiting = (
        await session.execute(
            select(ManagedGoal.project_id, ManagedGoal.waiting_reason)
            .where(
                ManagedGoal.lifecycle == "waiting",
                ManagedGoal.waiting_reason.is_not(None),
                ManagedGoal.waiting_reason.not_in(_QUIET_WAITING_REASONS),
            )
            .order_by(ManagedGoal.project_id)
        )
    ).all()
    jobs = await session.execute(
        select(LeadJob.failure_reason).where(
            LeadJob.state == "failed", LeadJob.finished_at >= since
        )
    )
    calls = await session.execute(
        select(ModelCall.error).where(ModelCall.state == "failed", ModelCall.updated_at >= since)
    )
    outbox = await session.execute(
        select(TransactionalOutbox.destination).where(
            TransactionalOutbox.status.in_((DeliveryStatus.DEAD_LETTER, DeliveryStatus.AMBIGUOUS)),
            TransactionalOutbox.updated_at >= since,
        )
    )
    overdue = await session.scalars(
        select(TransactionalOutbox.destination)
        .where(
            TransactionalOutbox.status == DeliveryStatus.PENDING,
            TransactionalOutbox.available_at < now - OUTBOX_OVERDUE_AGE,
        )
        .distinct()
        .order_by(TransactionalOutbox.destination)
    )
    waiting_ops = await session.scalars(
        select(ServerOpRequest.title)
        .where(
            ServerOpRequest.state == "approved",
            ServerOpRequest.decided_at < now - SERVER_OP_MAX_WAIT,
        )
        .order_by(ServerOpRequest.decided_at)
    )
    retention_cleaned = await session.scalar(
        select(Event.payload["cleaned_count"].as_integer())
        .where(
            Event.event_type == "ops.retention.sweep_completed",
            Event.created_at >= now - TIMER_MAX_AGE["vuzol-retention"][0],
        )
        .order_by(Event.created_at.desc())
        .limit(1)
    )
    snapshot_query = (
        select(
            SubscriptionLimitSnapshotRow.profile_id,
            SubscriptionLimitSnapshotRow.ok,
            SubscriptionLimitSnapshotRow.detail,
            SubscriptionLimitSnapshotRow.five_hour_remaining_percent,
            SubscriptionLimitSnapshotRow.weekly_remaining_percent,
        )
        .where(SubscriptionLimitSnapshotRow.observed_at >= now - ACCOUNT_SNAPSHOT_MAX_AGE)
        .order_by(SubscriptionLimitSnapshotRow.profile_id)
    )
    if active_profile_ids is not None:
        snapshot_query = snapshot_query.where(
            SubscriptionLimitSnapshotRow.profile_id.in_(tuple(active_profile_ids))
        )
    snapshots = await session.execute(snapshot_query)
    accounts = []
    for profile_id, ok, detail, five_hour, weekly in snapshots:
        if ok and 0 in (five_hour, weekly):
            accounts.append((profile_id, "exhausted"))
        elif not ok and detail not in _NO_ACCOUNT_NEWS:
            accounts.append((profile_id, str(detail or "unknown")))
    return DatabaseFacts(
        accounts=tuple(accounts),
        blocked_runs=int(blocked[0] or 0),
        oldest_blocked=blocked[1],
        stuck_steps=int(expired or 0) + int(starved or 0),
        waiting_goals=tuple((str(project), str(reason)) for project, reason in waiting),
        failed_jobs=dict(Counter(str(reason or "unknown") for (reason,) in jobs)),
        failed_model_calls=dict(Counter(str(error or "unknown") for (error,) in calls)),
        undelivered=dict(Counter(str(destination) for (destination,) in outbox)),
        overdue_outbox=tuple(overdue),
        waiting_server_ops=tuple(waiting_ops),
        retention_cleaned=retention_cleaned,
    )


def host_facts(
    *,
    services: tuple[str, ...],
    backup_unit: str,
    usage_dir: Path | None,
    active_account_ids: Collection[str] | None = None,
    timers: Collection[str] = (),
    tunnel_patterns: tuple[str, ...] = (),
    expected_containers: tuple[str, ...] = (),
    containers_file: Path | None = None,
) -> HostFacts:
    usage = os.statvfs("/")
    total = usage.f_blocks * usage.f_frsize
    free = usage.f_bavail * usage.f_frsize
    snapshots: dict[str, dict[str, object]] = {}
    for usage_file in sorted(usage_dir.glob("*/usage.json")) if usage_dir is not None else []:
        if active_account_ids is not None and usage_file.parent.name not in active_account_ids:
            continue
        try:
            loaded = json.loads(usage_file.read_text())
        except (OSError, ValueError):
            loaded = {}
        snapshots[usage_file.parent.name] = loaded if isinstance(loaded, dict) else {}
    return HostFacts(
        disk_used_percent=100.0 * (total - free) / total if total else 0.0,
        services={name: _unit(name) for name in services},
        backup=_unit(backup_unit),
        usage_snapshots=snapshots,
        timers={name: state for name in timers if (state := _timer(name)) is not None},
        tunnels={name: _unit(name) for name in _loaded_units(tunnel_patterns)},
        expected_containers=expected_containers,
        containers=_container_states(containers_file) if expected_containers else None,
        deploy_queued_since=deploy_queued_since(),
    )


def _timer(name: str) -> TimerState | None:
    """A timer and its service, or ``None`` on a host where it is not installed."""

    timer = _unit(f"{name}.timer")
    return TimerState(timer, _unit(f"{name}.service")) if timer.installed else None


def _loaded_units(patterns: tuple[str, ...]) -> list[str]:
    """Instances systemd knows: enabled, running or failed ones, not those switched off."""

    if not patterns:
        return []
    listed = subprocess.run(  # noqa: S603 - fixed binary, constant patterns
        ["/usr/bin/systemctl", "list-units", "--all", "--plain", "--no-legend", *patterns],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    return [line.split()[0] for line in listed.stdout.splitlines() if line.strip()]


def _container_states(path: Path | None) -> dict[str, str] | None:
    """Read what vuzol-container-states.sh wrote, or ask Docker when run by hand."""

    try:
        if path is not None:
            output = path.read_text(encoding="utf-8")
        else:
            # The executor's environment may point at its own rootless daemon.
            shown = subprocess.run(
                [
                    "/usr/bin/docker",
                    "--host=unix:///var/run/docker.sock",
                    "ps",
                    "--all",
                    "--filter=label=com.docker.compose.project=repo",
                    "--filter=label=com.docker.compose.oneoff=False",
                    '--format={{.Label "com.docker.compose.service"}}\t{{.State}}\t{{.Status}}',
                ],
                capture_output=True,
                text=True,
                timeout=20,
                check=True,
            )
            output = shown.stdout
    except (OSError, subprocess.SubprocessError):
        return None
    states = {}
    for line in output.splitlines():
        service, state, status = line.split("\t", 2)
        states[service] = "unhealthy" if "(unhealthy)" in status else state
    return states


def _unit(name: str) -> UnitState:
    shown = subprocess.run(  # noqa: S603 - fixed binary, unit names from configuration
        [
            "/usr/bin/systemctl",
            "show",
            name,
            "--property=LoadState,ActiveState,NRestarts,Result,ExecMainExitTimestamp,"
            "LastTriggerUSec",
        ],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    values = dict(line.split("=", 1) for line in shown.stdout.splitlines() if "=" in line)
    exited = values.get("ExecMainExitTimestamp", "")
    return UnitState(
        active=values.get("ActiveState", "unknown"),
        restarts=int(values.get("NRestarts") or 0),
        result=values.get("Result", "unknown"),
        last_exit=_systemd_time(exited),
        installed=values.get("LoadState") != "not-found",
        last_trigger=_systemd_time(values.get("LastTriggerUSec", "")),
    )


def _systemd_time(value: str) -> datetime | None:
    # systemd prints e.g. "Mon 2026-11-09 03:32:07 CET"; the weekday and zone name vary.
    parts = value.split()
    if len(parts) < 3:
        return None
    try:
        local = datetime.strptime(f"{parts[1]} {parts[2]}", "%Y-%m-%d %H:%M:%S")
    except ValueError:
        return None
    return local.astimezone(UTC)


def _parse_time(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _age(delta: timedelta) -> str:
    hours = int(delta.total_seconds() // 3600)
    return f"{hours // 24} д" if hours >= 48 else f"{hours} ч"
