import pytest

from vuzol.cli import health_report as cli


def test_dry_run_prints_and_never_sends(monkeypatch, capsys) -> None:
    async def report(**kwargs):
        assert kwargs["services"] == cli.SERVICES
        return "🟢 ok"

    async def send(_text):
        raise AssertionError("dry run must not send")

    monkeypatch.setattr(cli, "_report", report)
    monkeypatch.setattr(cli, "_send", send)
    cli.main(["--dry-run"])
    assert capsys.readouterr().out == "🟢 ok\n"


@pytest.mark.parametrize("status", [200, 400])
def test_send_posts_to_the_system_topic_and_hides_the_token(monkeypatch, status) -> None:
    import httpx

    sent = []

    def respond(request: httpx.Request) -> httpx.Response:
        sent.append(request)
        return httpx.Response(status, json={"ok": status == 200})

    real_client = httpx.AsyncClient
    monkeypatch.setattr(
        "vuzol.cli.health_report.httpx.AsyncClient",
        lambda **kwargs: real_client(transport=httpx.MockTransport(respond), **kwargs),
    )
    monkeypatch.setenv("VUZOL_TELEGRAM_BOT_TOKEN", "secret-token")
    monkeypatch.setenv("VUZOL_HEALTH_CHAT_ID", "-100")
    monkeypatch.setenv("VUZOL_HEALTH_THREAD_ID", "9")

    async def report(**_kwargs):
        return "🔴 disk"

    monkeypatch.setattr(cli, "_report", report)
    if status == 200:
        cli.main(["--service", "x.service"])
    else:
        with pytest.raises(SystemExit) as raised:
            cli.main([])
        assert "secret-token" not in str(raised.value)
    body = sent[0].read().decode()
    assert '"message_thread_id":9' in body.replace(" ", "")
    assert '"disable_notification":false' in body.replace(" ", "")


def test_alerts_only_deduplicates_persists_state_and_supports_dry_run(
    monkeypatch, tmp_path, capsys
) -> None:
    from datetime import UTC, datetime, timedelta

    from vuzol.ops.health_report import DatabaseFacts, HostFacts, UnitState

    now = datetime(2026, 11, 9, 8, 0, tzinfo=UTC)
    backup = UnitState("inactive", last_exit=now - timedelta(hours=2))
    state_file = tmp_path / "state.json"
    sent: list[str] = []

    current_db = DatabaseFacts(stuck_steps=1)

    async def fake_collect(**_kwargs):
        return (
            HostFacts(disk_used_percent=50.0, services={}, backup=backup),
            current_db,
            now,
        )

    async def fake_send(text: str) -> None:
        sent.append(text)

    monkeypatch.setattr(cli, "_collect", fake_collect)
    monkeypatch.setattr(cli, "_send", fake_send)

    # Dry-run prints alert without sending or touching state file.
    cli.main(["--alerts-only", "--dry-run", "--state-file", str(state_file)])
    assert "Зависших шагов: 1" in capsys.readouterr().out
    assert sent == []
    assert not state_file.exists()

    # Real run sends once and persists state.
    cli.main(["--alerts-only", "--state-file", str(state_file)])
    assert len(sent) == 1
    assert state_file.exists()

    # Repeat run with identical problem stays silent.
    cli.main(["--alerts-only", "--state-file", str(state_file)])
    assert len(sent) == 1

    # Partial shrink updates state silently.
    current_db = DatabaseFacts(stuck_steps=1, undelivered={"telegram": 2})
    cli.main(["--alerts-only", "--state-file", str(state_file)])
    assert len(sent) == 2
    current_db = DatabaseFacts(stuck_steps=1)
    cli.main(["--alerts-only", "--state-file", str(state_file)])
    assert len(sent) == 2

    # Full recovery emits recovery message and clears state.
    current_db = DatabaseFacts()
    cli.main(["--alerts-only", "--state-file", str(state_file)])
    assert len(sent) == 3
    assert sent[-1].startswith("🟢")
