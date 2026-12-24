from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from vuzol.ops import health_report
from vuzol.ops.health_report import (
    DatabaseFacts,
    Finding,
    HostFacts,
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
    assert active == sorted([fail.text, warn.text])

    # Unchanged active set emits nothing.
    msg2, active2 = health_report.plan_alert_message([fail, warn], active)
    assert msg2 is None
    assert active2 == active

    # Partial recovery stays silent but shrinks tracked active set.
    msg3, active3 = health_report.plan_alert_message([warn], active)
    assert msg3 is None
    assert active3 == [warn.text]

    # Full recovery emits quiet green notice.
    msg4, active4 = health_report.plan_alert_message([], active3)
    assert msg4 == "🟢 <b>Vuzol: оперативные алерты сняты</b>"
    assert active4 == []

    # Persistently healthy emits nothing.
    msg5, active5 = health_report.plan_alert_message([], [])
    assert msg5 is None
    assert active5 == []


def test_alert_state_roundtrip_and_corrupt_recovery(tmp_path) -> None:
    state_file = tmp_path / "nested" / "state.json"
    assert health_report.load_alert_state(state_file) == []

    health_report.save_alert_state(state_file, ["a", "b"])
    assert health_report.load_alert_state(state_file) == ["a", "b"]

    state_file.write_text("{broken", encoding="utf-8")
    assert health_report.load_alert_state(state_file) == []

    state_file.write_text('{"active": "not-a-list"}', encoding="utf-8")
    assert health_report.load_alert_state(state_file) == []
