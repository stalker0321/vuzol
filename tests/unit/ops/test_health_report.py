import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from vuzol.ops import health_report
from vuzol.ops.health_report import (
    DatabaseFacts,
    Finding,
    HostFacts,
    TimerState,
    UnitState,
    evaluate,
    render,
)

NOW = datetime(2026, 11, 9, 8, 0, tzinfo=UTC)
BACKED_UP = UnitState("inactive", last_exit=NOW - timedelta(hours=5))
FRESH_USAGE = {
    "generated_at": "2026-11-09T07:59:00Z",
    "windows": [{"id": "weekly", "used_percent": 10.0}],
}


def healthy_host(**changes: object) -> HostFacts:
    values: dict[str, object] = {
        "disk_used_percent": 60.0,
        "services": {"vuzol-executor.service": UnitState("active")},
        "backup": BACKED_UP,
        "usage_snapshots": {"opencode-go-a": FRESH_USAGE},
    }
    values.update(changes)
    return HostFacts(**values)  # type: ignore[arg-type]


def test_a_healthy_system_says_so_in_one_quiet_line() -> None:
    findings = evaluate(healthy_host(), DatabaseFacts(), now=NOW)
    assert findings == []
    assert render(findings) == "🟢 <b>Vuzol: всё в порядке</b>"


@pytest.mark.parametrize(
    ("host", "expected"),
    [
        (healthy_host(disk_used_percent=86.0), Finding("warn", "Диск занят на 86%")),
        (healthy_host(disk_used_percent=95.0), Finding("fail", "Диск занят на 95%")),
        (
            healthy_host(services={"vuzol-executor.service": UnitState("failed")}),
            Finding("fail", "vuzol-executor.service: failed"),
        ),
        (
            healthy_host(services={"vuzol-executor.service": UnitState("active", restarts=3)}),
            Finding("warn", "vuzol-executor.service: перезапусков 3"),
        ),
        (healthy_host(backup=None), Finding("fail", "Бэкап ещё ни разу не завершился")),
        (
            healthy_host(backup=UnitState("inactive", result="exit-code", last_exit=NOW)),
            Finding("fail", "Последний бэкап упал: exit-code"),
        ),
        (
            healthy_host(backup=UnitState("inactive", last_exit=NOW - timedelta(days=3))),
            Finding("fail", "Бэкапа не было 3 д"),
        ),
        (
            healthy_host(
                usage_snapshots={"opencode-go-a": {"generated_at": "2026-11-09T06:00:00Z"}}
            ),
            Finding("warn", "Учёт лимитов OpenCode opencode-go-a не обновляется"),
        ),
        (
            healthy_host(
                usage_snapshots={
                    "opencode-go-c": {
                        **FRESH_USAGE,
                        "windows": [{"id": "monthly", "used_percent": 91}],
                    }
                }
            ),
            Finding("warn", "OpenCode opencode-go-c, окно monthly: 91%"),
        ),
    ],
)
def test_each_host_problem_is_named(host: HostFacts, expected: Finding) -> None:
    assert evaluate(host, DatabaseFacts(), now=NOW) == [expected]


def test_database_problems_are_named_and_owner_pauses_are_not() -> None:
    db = DatabaseFacts(
        blocked_runs=7,
        oldest_blocked=NOW - timedelta(days=28),
        stuck_steps=2,
        waiting_goals=(("diplom", "plan_approval"), ("vuzol", "evidence_not_recorded")),
        failed_jobs={"provider_busy": 2},
        failed_model_calls={},
        undelivered={"telegram": 1},
    )
    texts = [f.text for f in evaluate(healthy_host(), db, now=NOW)]
    assert texts == [
        "Задач ждут решения: 7, старейший 28 д",
        "Зависших шагов: 2",
        "Цель в diplom: Нужно одобрить план работы.",
        "Цель в vuzol: Нет подтверждения, что цель выполнена.",
        "Исследования упали за сутки: provider_busy: 2",
        "Сообщения не доставлены за сутки: telegram: 1",
    ]


def test_account_problems_are_named_and_a_missing_subscription_fails() -> None:
    # Live 2026-11-23: OpenCode C lost its Go subscription and every lead turn failed
    # for hours; the daily report said nothing.
    db = DatabaseFacts(
        accounts=(
            ("pi-opencode-go-c-muse", "go_entitlement_missing"),
            ("codex-b", "auth.json unreadable"),
            ("codex-a", "exhausted"),
            ("x", "brand-new-code"),
        )
    )
    assert evaluate(healthy_host(), db, now=NOW) == [
        Finding("fail", "Аккаунт pi-opencode-go-c-muse: подписка Go не подтверждена"),
        Finding("warn", "Аккаунт codex-b: нет доступа к логину"),
        Finding("warn", "Аккаунт codex-a: лимит исчерпан"),
        Finding("warn", "Аккаунт x: нет данных лимитов"),
    ]


def test_failures_lead_the_message_and_text_is_escaped() -> None:
    text = render([Finding("warn", "a <b>"), Finding("fail", "disk")])
    assert text.splitlines() == [
        "🔴 <b>Vuzol: требует внимания (2)</b>",
        "🔴 disk",
        "🟡 a &lt;b&gt;",
    ]


def test_host_facts_read_systemd_and_the_usage_file(monkeypatch, tmp_path) -> None:
    monkeypatch.setattr(
        "vuzol.ops.health_report.os.statvfs",
        lambda _path: SimpleNamespace(f_blocks=100, f_bavail=25, f_frsize=1),
    )

    def show(command, **_kwargs):
        unit = command[2]
        output = (
            "ActiveState=inactive\nNRestarts=0\nResult=success\n"
            "ExecMainExitTimestamp=Mon 2026-11-09 03:32:07 UTC"
            if unit == "backup"
            else "ActiveState=active\nNRestarts=1\nResult=success\nExecMainExitTimestamp="
        )
        return SimpleNamespace(stdout=output)

    monkeypatch.setattr("vuzol.ops.health_report.subprocess.run", show)
    for account, text in (
        ("opencode-go-a", '{"generated_at": "2026-11-09T07:59:00Z"}'),
        ("opencode-go-c", "{"),
    ):
        (tmp_path / account).mkdir()
        (tmp_path / account / "usage.json").write_text(text)
    facts = health_report.host_facts(services=("svc",), backup_unit="backup", usage_dir=tmp_path)
    assert facts.disk_used_percent == 75.0
    assert facts.services == {"svc": UnitState("active", restarts=1)}
    assert facts.backup is not None and facts.backup.last_exit is not None
    assert facts.usage_snapshots == {
        "opencode-go-a": {"generated_at": "2026-11-09T07:59:00Z"},
        "opencode-go-c": {},
    }
    assert (
        health_report.host_facts(services=(), backup_unit="b", usage_dir=None).usage_snapshots == {}
    )


def test_evaluate_alerts_selects_only_urgent_operational_issues() -> None:
    host = healthy_host(
        disk_used_percent=87.0,  # warn only -> excluded from urgent alerts
        services={
            "vuzol-executor.service": UnitState("active", restarts=1),  # below threshold
            "vuzol-applier.service": UnitState("active", restarts=3),  # urgent
            "vuzol-project-setup.service": UnitState("failed"),  # fail -> urgent
        },
    )
    db = DatabaseFacts(
        blocked_runs=4,  # owner action, not urgent alert
        stuck_steps=2,  # fail -> urgent
        undelivered={"telegram": 1},  # dead-letter / ambiguous -> urgent
    )
    alerts = health_report.evaluate_alerts(host, db, now=NOW)
    assert alerts == [
        Finding("fail", "vuzol-project-setup.service: failed"),
        Finding("fail", "Зависших шагов: 2"),
        Finding("warn", "vuzol-applier.service: перезапусков 3"),
        Finding("warn", "Сообщения не доставлены за сутки: telegram: 1"),
    ]


def test_plan_alert_message_deduplicates_and_announces_recovery() -> None:
    fail = Finding("fail", "Зависших шагов: 2")
    warn = Finding("warn", "vuzol-applier.service: перезапусков 3")

    msg, active = health_report.plan_alert_message([warn, fail], [])
    assert msg is not None
    assert msg.startswith("🚨")
    assert "🔴 Зависших шагов: 2" in msg
    assert "🟡 vuzol-applier.service: перезапусков 3" in msg
    assert active == ["vuzol-applier.service: перезапусков", "Зависших шагов"]

    # Unchanged active set emits nothing.
    msg2, active2 = health_report.plan_alert_message([fail, warn], active)
    assert msg2 is None
    assert active2 == active

    # Partial recovery stays silent but shrinks tracked active set.
    msg3, active3 = health_report.plan_alert_message([warn], active)
    assert msg3 is None
    assert active3 == ["vuzol-applier.service: перезапусков"]

    # Full recovery emits quiet green notice.
    msg4, active4 = health_report.plan_alert_message([], active3)
    assert msg4 == "🟢 <b>Vuzol: оперативные алерты сняты</b>"
    assert active4 == []

    # Persistently healthy emits nothing.
    msg5, active5 = health_report.plan_alert_message([], [])
    assert msg5 is None
    assert active5 == []


def test_plan_alert_message_ignores_changing_counts_and_legacy_state() -> None:
    legacy = [
        "vuzol-executor.service: перезапусков 687",
        "Сообщения не доставлены за сутки: telegram: 1, work_package_projection: 1",
        "Зависших шагов: 2",
        "Диск занят на 92%",
        "Бэкапа не было 27 ч",
    ]
    updated = [
        Finding("warn", "vuzol-executor.service: перезапусков 689"),
        Finding(
            "warn",
            "Сообщения не доставлены за сутки: telegram: 5, work_package_projection: 3",
        ),
        Finding("fail", "Зависших шагов: 7"),
        Finding("fail", "Диск занят на 95%"),
        Finding("fail", "Бэкапа не было 31 ч"),
    ]

    msg, active = health_report.plan_alert_message(updated, legacy)
    assert msg is None
    assert active == [
        "vuzol-executor.service: перезапусков",
        "Бэкапа не было",
        "Диск занят",
        "Зависших шагов",
        "Сообщения не доставлены за сутки: telegram, work_package_projection",
    ]

    # A new destination in undelivered or a new failing service alerts again.
    msg_new_dest, active_new_dest = health_report.plan_alert_message(
        [
            Finding(
                "warn",
                "Сообщения не доставлены за сутки: "
                "telegram: 5, work_package_projection: 3, email: 1",
            )
        ],
        active,
    )
    assert msg_new_dest is not None
    assert "email: 1" in msg_new_dest
    assert active_new_dest == [
        "Сообщения не доставлены за сутки: telegram, work_package_projection, email"
    ]

    msg_new_svc, active_new_svc = health_report.plan_alert_message(
        [
            Finding("warn", "vuzol-executor.service: перезапусков 690"),
            Finding("warn", "vuzol-applier.service: перезапусков 2"),
        ],
        active,
    )
    assert msg_new_svc is not None
    assert "vuzol-applier.service: перезапусков 2" in msg_new_svc
    assert active_new_svc == [
        "vuzol-applier.service: перезапусков",
        "vuzol-executor.service: перезапусков",
    ]

    msg_ok, active_ok = health_report.plan_alert_message([], active_new_svc)
    assert msg_ok == "🟢 <b>Vuzol: оперативные алерты сняты</b>"
    assert active_ok == []


def test_run_alerts_mirrors_only_new_fail_alerts_to_attention_topic(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from vuzol.cli import health_report as cli_hr

    sent: list[tuple[str, int | None]] = []

    async def fake_send(text: str, *, thread_id: int | None = None) -> None:
        sent.append((text, thread_id))

    async def fake_collect(**_kwargs: object) -> tuple[HostFacts, DatabaseFacts, datetime]:
        return host, db, NOW

    monkeypatch.setenv("VUZOL_HEALTH_ATTENTION_THREAD_ID", "7")
    monkeypatch.setattr(cli_hr, "_send", fake_send)
    monkeypatch.setattr(cli_hr, "_collect", fake_collect)
    state_file = tmp_path / "alert-state.json"

    # Warn-only alert stays in System topic only.
    host = healthy_host(services={"vuzol-executor.service": UnitState("active", restarts=3)})
    db = DatabaseFacts()
    cli_hr._run_alerts(
        services=("vuzol-executor.service",),
        backup_unit="vuzol-backup.service",
        usage_dir=None,
        containers_file=None,
        state_file=state_file,
        dry_run=False,
    )
    assert len(sent) == 1
    assert sent[0][1] is None

    # New red (fail) alert mirrors to attention thread 7.
    sent.clear()
    host = healthy_host(services={"vuzol-executor.service": UnitState("failed")})
    cli_hr._run_alerts(
        services=("vuzol-executor.service",),
        backup_unit="vuzol-backup.service",
        usage_dir=None,
        containers_file=None,
        state_file=state_file,
        dry_run=False,
    )
    assert [thread for _, thread in sent] == [None, 7]
    assert "🔴" in sent[1][0]


def test_alert_state_roundtrip_and_corrupt_recovery(tmp_path) -> None:
    state_file = tmp_path / "nested" / "state.json"
    assert health_report.load_alert_state(state_file) == []

    health_report.save_alert_state(state_file, ["a", "b"])
    assert health_report.load_alert_state(state_file) == ["a", "b"]

    state_file.write_text("{broken", encoding="utf-8")
    assert health_report.load_alert_state(state_file) == []

    state_file.write_text('{"active": "not-a-list"}', encoding="utf-8")
    assert health_report.load_alert_state(state_file) == []


RAN = UnitState("inactive", last_exit=NOW - timedelta(minutes=1))


def _timer(age: timedelta | None, service: UnitState = RAN, active: str = "active") -> TimerState:
    return TimerState(UnitState(active, last_trigger=None if age is None else NOW - age), service)


@pytest.mark.parametrize(
    ("name", "state", "expected"),
    [
        ("vuzol-ops-runner", _timer(timedelta(seconds=15)), None),
        # A reboot forgets when the service ended; the persistent timer remembers.
        ("vuzol-retention", _timer(timedelta(hours=25), UnitState("inactive")), None),
        (
            "vuzol-retention",
            _timer(timedelta(hours=27), UnitState("inactive")),
            "vuzol-retention: не запускался дольше 26 ч",
        ),
        (
            "vuzol-ops-runner",
            _timer(None, UnitState("inactive")),
            "vuzol-ops-runner: не запускался дольше 5 мин",
        ),
        # A deploy runs for longer than the limit, or has only just finished.
        (
            "vuzol-deploy-runner",
            _timer(timedelta(minutes=40), UnitState("activating")),
            None,
        ),
        ("vuzol-deploy-runner", _timer(timedelta(minutes=40)), None),
        (
            "vuzol-deploy-runner",
            _timer(timedelta(seconds=5), active="inactive"),
            "vuzol-deploy-runner.timer: inactive",
        ),
        (
            "vuzol-retention",
            _timer(timedelta(hours=1), UnitState("failed", result="exit-code")),
            "vuzol-retention: последний запуск упал: exit-code",
        ),
    ],
)
def test_silent_and_failed_timers(name: str, state: TimerState, expected: str | None) -> None:
    findings = evaluate(healthy_host(timers={name: state}), DatabaseFacts(), now=NOW)
    assert findings == ([] if expected is None else [Finding("fail", expected)])


def test_tunnels_and_containers_that_do_not_work_are_named() -> None:
    host = healthy_host(
        tunnels={
            "vuzol-node-tunnel@gcp.service": UnitState("active", restarts=7),
            "vuzol-node-tunnel@vps-ua.service": UnitState("activating"),
        },
        expected_containers=("worker", "mcp", "personal", "postgres"),
        containers={"worker": "running", "mcp": "restarting", "postgres": "unhealthy"},
    )
    expected = [
        Finding("fail", "vuzol-node-tunnel@vps-ua.service: activating"),
        Finding("fail", "Контейнер mcp: restarting"),
        Finding("fail", "Контейнер personal: не найден"),
        Finding("fail", "Контейнер postgres: unhealthy"),
    ]
    assert evaluate(host, DatabaseFacts(), now=NOW) == expected
    assert health_report.evaluate_alerts(host, DatabaseFacts(), now=NOW) == expected


def test_unknown_containers_are_a_warning() -> None:
    host = healthy_host(expected_containers=("worker",), containers=None)
    assert evaluate(host, DatabaseFacts(), now=NOW) == [
        Finding("warn", "Состояние контейнеров неизвестно: Docker недоступен")
    ]


def test_stale_queues_alert_with_a_text_that_does_not_change() -> None:
    db = DatabaseFacts(
        overdue_outbox=("project_lead", "telegram"), waiting_server_ops=("Проверка диска",)
    )
    queued = healthy_host(deploy_queued_since=NOW - timedelta(minutes=31))
    alerts = health_report.evaluate_alerts(queued, db, now=NOW)
    assert [finding.level for finding in alerts] == ["fail"] * 3
    assert "Выкатка" in alerts[0].text and "проверь вручную" in alerts[0].text
    assert "«Проверка диска»" in alerts[1].text and "проверь вручную" in alerts[1].text
    assert alerts[2].text.endswith("project_lead, telegram")
    later = health_report.evaluate_alerts(queued, db, now=NOW + timedelta(hours=3))
    assert later == alerts
    fresh = healthy_host(deploy_queued_since=NOW - timedelta(minutes=29))
    assert evaluate(fresh, DatabaseFacts(), now=NOW) == []


@pytest.mark.parametrize(
    ("disk", "cleaned", "alerts"), [(81.0, 0, 1), (80.0, 0, 0), (81.0, 3, 0), (81.0, None, 0)]
)
def test_an_idle_sweep_matters_only_on_a_full_disk(
    disk: float, cleaned: int | None, alerts: int
) -> None:
    host, db = healthy_host(disk_used_percent=disk), DatabaseFacts(retention_cleaned=cleaned)
    assert len(evaluate(host, db, now=NOW)) == alerts
    assert len(health_report.evaluate_alerts(host, db, now=NOW)) == alerts


def test_host_facts_skip_what_is_not_installed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("VUZOL_DEPLOY_QUEUE_DIR", str(tmp_path / "queue"))

    def systemctl(command: list[str], **_kwargs: object) -> SimpleNamespace:
        if command[1] == "list-units":
            assert command[-1] == "vuzol-node-tunnel@*.service"
            return SimpleNamespace(
                stdout="vuzol-node-tunnel@gcp.service loaded failed failed Node\n"
            )
        if command[2].startswith("absent"):
            return SimpleNamespace(stdout="LoadState=not-found\nActiveState=inactive\n")
        state = "failed" if "tunnel" in command[2] else "active"
        return SimpleNamespace(
            stdout=f"LoadState=loaded\nActiveState={state}\n"
            "LastTriggerUSec=Mon 2026-11-09 03:32:07 UTC\n"
        )

    monkeypatch.setattr("vuzol.ops.health_report.subprocess.run", systemctl)
    states = tmp_path / "states.tsv"
    states.write_text(
        "worker\trunning\tUp 2 minutes\n"
        "postgres\trunning\tUp 2 weeks (unhealthy)\n"
        "mcp\texited\tExited (1) 3 minutes ago\n"
    )
    facts = health_report.host_facts(
        services=(),
        backup_unit="backup",
        usage_dir=None,
        timers=("absent", "vuzol-retention"),
        tunnel_patterns=("vuzol-node-tunnel@*.service",),
        expected_containers=("worker",),
        containers_file=states,
    )
    assert set(facts.timers) == {"vuzol-retention"}
    assert facts.timers["vuzol-retention"].timer.last_trigger is not None
    assert {name: unit.active for name, unit in facts.tunnels.items()} == {
        "vuzol-node-tunnel@gcp.service": "failed"
    }
    assert facts.containers == {"worker": "running", "postgres": "unhealthy", "mcp": "exited"}
    assert facts.deploy_queued_since is None


@pytest.mark.parametrize(
    "error",
    [
        FileNotFoundError("docker"),
        subprocess.CalledProcessError(1, "docker"),
        subprocess.TimeoutExpired("docker", 20),
    ],
)
def test_docker_that_cannot_be_asked_is_unknown(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, error: Exception
) -> None:
    def fail(*_args: object, **_kwargs: object) -> None:
        raise error

    monkeypatch.setattr("vuzol.ops.health_report.subprocess.run", fail)
    assert health_report._container_states(None) is None
    assert health_report._container_states(tmp_path / "missing") is None


def test_docker_is_asked_directly_without_a_file(monkeypatch: pytest.MonkeyPatch) -> None:
    def docker(command: list[str], **_kwargs: object) -> SimpleNamespace:
        assert command[1] == "--host=unix:///var/run/docker.sock"
        return SimpleNamespace(stdout="worker\trestarting\tRestarting (1) 5 seconds ago\n")

    monkeypatch.setattr("vuzol.ops.health_report.subprocess.run", docker)
    assert health_report._container_states(None) == {"worker": "restarting"}
