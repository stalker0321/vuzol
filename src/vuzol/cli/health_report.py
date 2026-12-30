"""Send the daily health summary to the owner's system topic (``--dry-run`` prints it)."""

from __future__ import annotations

import argparse
import asyncio
import os
from datetime import UTC, datetime
from pathlib import Path

import httpx

from vuzol.config import get_runtime_configuration
from vuzol.ops.health_report import (
    TIMER_MAX_AGE,
    TUNNEL_PATTERNS,
    DatabaseFacts,
    HostFacts,
    alert_fingerprint,
    database_facts,
    evaluate,
    evaluate_alerts,
    host_facts,
    load_alert_state,
    plan_alert_message,
    render,
    save_alert_state,
)
from vuzol.providers.subscription_limits import subscription_profiles
from vuzol.storage import create_engine, create_session_factory, resolve_database_dsn

SERVICES = (
    "vuzol-executor.service",
    "vuzol-applier.service",
    "vuzol-static-publisher-worker.service",
    "vuzol-project-setup.service",
)
# Every service of deploy/production/compose.yaml.
CONTAINERS = (
    "postgres",
    "telegram-ingress",
    "telegram-delivery",
    "interpreter",
    "personal",
    "searxng",
    "memory-writer",
    "worker",
    "mcp",
)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="print instead of sending")
    parser.add_argument(
        "--alerts-only",
        action="store_true",
        help="emit only new urgent operational alerts or recovery notices",
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        help="JSON state file used to deduplicate --alerts-only notifications",
    )
    parser.add_argument("--service", action="append", help="systemd unit to check (repeatable)")
    parser.add_argument("--backup-unit", default="vuzol-backup.service")
    parser.add_argument("--usage-dir", type=Path, help="<dir>/<account>/usage.json")
    parser.add_argument(
        "--containers-file",
        type=Path,
        help="output of vuzol-container-states.sh; without it Docker is asked directly",
    )
    args = parser.parse_args(argv)
    services = tuple(args.service or SERVICES)
    if args.alerts_only:
        _run_alerts(
            services=services,
            backup_unit=args.backup_unit,
            usage_dir=args.usage_dir,
            containers_file=args.containers_file,
            state_file=args.state_file,
            dry_run=args.dry_run,
        )
        return
    text = asyncio.run(
        _report(
            services=services,
            backup_unit=args.backup_unit,
            usage_dir=args.usage_dir,
            containers_file=args.containers_file,
        )
    )
    if args.dry_run:
        print(text)
        return
    asyncio.run(_send(text))


def _run_alerts(
    *,
    services: tuple[str, ...],
    backup_unit: str,
    usage_dir: Path | None,
    containers_file: Path | None,
    state_file: Path | None,
    dry_run: bool,
) -> None:
    host, db, now = asyncio.run(
        _collect(
            services=services,
            backup_unit=backup_unit,
            usage_dir=usage_dir,
            containers_file=containers_file,
        )
    )
    previous = load_alert_state(state_file) if state_file is not None else []
    alerts = evaluate_alerts(host, db, now=now)
    message, next_active = plan_alert_message(alerts, previous)
    if message is None:
        if state_file is not None and not dry_run and next_active != previous:
            save_alert_state(state_file, next_active)
        return
    if dry_run:
        print(message)
        return
    asyncio.run(_send(message))
    attention_thread = os.environ.get("VUZOL_HEALTH_ATTENTION_THREAD_ID", "").strip()
    previous_fps = {alert_fingerprint(item) for item in previous}
    if (
        attention_thread
        and message.startswith("🚨")
        and any(
            finding.level == "fail" and alert_fingerprint(finding.text) not in previous_fps
            for finding in alerts
        )
    ):
        asyncio.run(_send(message, thread_id=int(attention_thread)))
    if state_file is not None:
        save_alert_state(state_file, next_active)


async def _collect(
    *,
    services: tuple[str, ...],
    backup_unit: str,
    usage_dir: Path | None,
    containers_file: Path | None,
) -> tuple[HostFacts, DatabaseFacts, datetime]:
    runtime = get_runtime_configuration(validate_profile_credentials=False)
    settings = runtime.settings
    visible_profiles = subscription_profiles(runtime.registries.profiles.items())
    active_profile_ids = {p.id for p in visible_profiles}
    active_account_ids = {p.account_id or p.id for p in visible_profiles}
    engine = create_engine(settings, resolve_database_dsn(settings))
    now = datetime.now(UTC)
    try:
        async with create_session_factory(engine)() as session:
            db = await database_facts(session, now=now, active_profile_ids=active_profile_ids)
    finally:
        await engine.dispose()
    host = host_facts(
        services=services,
        backup_unit=backup_unit,
        usage_dir=usage_dir,
        active_account_ids=active_account_ids,
        timers=tuple(TIMER_MAX_AGE),
        tunnel_patterns=TUNNEL_PATTERNS,
        expected_containers=CONTAINERS,
        containers_file=containers_file,
    )
    return host, db, now


async def _report(
    *,
    services: tuple[str, ...],
    backup_unit: str,
    usage_dir: Path | None,
    containers_file: Path | None,
) -> str:
    host, db, now = await _collect(
        services=services,
        backup_unit=backup_unit,
        usage_dir=usage_dir,
        containers_file=containers_file,
    )
    return render(evaluate(host, db, now=now))


async def _send(text: str, *, thread_id: int | None = None) -> None:
    token = os.environ["VUZOL_TELEGRAM_BOT_TOKEN"]
    target_thread = (
        thread_id if thread_id is not None else int(os.environ["VUZOL_HEALTH_THREAD_ID"])
    )
    async with httpx.AsyncClient(timeout=20) as client:
        response = await client.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={
                "chat_id": int(os.environ["VUZOL_HEALTH_CHAT_ID"]),
                "message_thread_id": target_thread,
                "text": text,
                "parse_mode": "HTML",
                "disable_notification": text.startswith("🟢"),
            },
        )
    # Never echo the request: its URL carries the bot token.
    if response.status_code != 200:
        raise SystemExit(f"Telegram refused the health report: HTTP {response.status_code}")


if __name__ == "__main__":
    main()
