"""Tests for deployment unit invariants (systemd user service layout for rootless Docker).

These are static text checks on the checked-in unit files. They enforce the
repository-side decisions from the Step 08 rootless user-service migration:

- The production daemon unit is a real systemd USER unit.
- No hard-coded numeric UIDs in portable files.
- No reference to the rootful Docker socket.
- Executor unit does not depend on a system-level daemon unit.
- Readiness logic resolves identity dynamically.
"""

import re
from pathlib import Path

from vuzol.cli.health_report import CONTAINERS

REPO_ROOT = Path(__file__).resolve().parents[2]
UNITS = REPO_ROOT / "deploy/production/systemd"
USER_DAEMON_UNIT = UNITS / "user/vuzol-rootless-docker.service"
EXECUTOR_UNIT = UNITS / "vuzol-executor.service"
APPLIER_UNIT = UNITS / "vuzol-applier.service"
STATIC_PUBLISHER_WORKER = UNITS / "vuzol-static-publisher-worker.service"
STATIC_SITE_CADDY = REPO_ROOT / "deploy/caddy/vuzol-site.caddy"


def test_static_publisher_worker_is_unprivileged_and_path_fenced() -> None:
    service = _read(STATIC_PUBLISHER_WORKER)
    assert "User=vuzol-publisher" in service
    assert "NoNewPrivileges=true" in service
    assert "ProtectSystem=strict" in service
    assert "ReadWritePaths=/srv/vuzol/sites\n" in service
    assert "ReadOnlyPaths=/srv/vuzol/repositories " in service
    assert "Restart=on-failure" in service


def test_static_site_caddy_route_is_project_generic() -> None:
    config = STATIC_SITE_CADDY.read_text()

    assert "path_regexp project" in config
    assert "/srv/vuzol/sites/{$VUZOL_SITE_DOMAIN}/{re.project.1}/current" in config
    assert "bill-buddy" not in config


def test_split_host_origin_is_private_and_host_scoped() -> None:
    config = (REPO_ROOT / "deploy/caddy/vuzol-private-origin.caddy").read_text()
    assert "http://:8092" in config
    assert "bind 10.0.0.3" in config
    assert "0.0.0.0" not in config  # noqa: S104 - explicitly forbid wildcard binding
    assert "@preview host {$VUZOL_PREVIEW_DOMAIN}" in config
    assert "reverse_proxy 127.0.0.1:8091" in config
    assert "@production host {$VUZOL_SITE_DOMAIN} www.{$VUZOL_SITE_DOMAIN}" in config
    assert "/srv/vuzol/sites/{$VUZOL_SITE_DOMAIN}/{re.originProject.1}/current" in config
    assert 'respond "Unknown publication host" 404' in config


def test_split_host_edge_keeps_local_sites_and_proxies_unknown_projects() -> None:
    config = (REPO_ROOT / "deploy/caddy/vuzol-edge-routes.caddy").read_text()
    assert "@localProject file" in config
    assert "try_files /index.html" in config
    assert "handle @localProject" in config
    assert config.index("handle @localProject") < config.index("reverse_proxy 10.0.0.3:8092")
    assert "root * /var/www/{$VUZOL_SITE_DOMAIN}" in config
    preview = config.split("(vuzol_edge_preview)", 1)[1]
    assert "reverse_proxy 10.0.0.3:8092" in preview
    assert "127.0.0.1:8091" not in preview
    assert "flush_interval -1" in preview
    assert "books-rating" not in config


def _read(p: Path) -> str:
    return p.read_text(encoding="utf-8")


def test_user_daemon_unit_exists_and_is_user_service() -> None:
    text = _read(USER_DAEMON_UNIT)
    lines = text.splitlines()

    # Must be a real USER unit: no active User= or Group= directives
    # (comments may mention them, so we only reject non-comment active lines)
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("#") or not stripped:
            continue
        assert not stripped.startswith("User="), f"Found active User= directive: {stripped}"
        assert not stripped.startswith("Group="), f"Found active Group= directive: {stripped}"

    # Uses user-runtime specifier for socket (portable, no numeric UID)
    assert "%t/docker.sock" in text
    assert "unix://%t/docker.sock" in text

    # Does not reference the rootful socket
    assert "/var/run/docker.sock" not in text
    assert '"/var/run/docker.sock"' not in text

    # Uses the expected dockerd-rootless.sh invocation
    assert "dockerd-rootless.sh" in text

    # Bounded restart + readiness probe present
    assert "Restart=always" in text
    assert "ExecStartPost=" in text
    assert "docker --host" in text and "info >" in text

    # Clear indication this is the user unit
    assert "USER UNIT" in text or "user unit" in text.lower() or "linger" in text.lower()


def test_user_daemon_unit_does_not_hardcode_uid() -> None:
    text = _read(USER_DAEMON_UNIT)
    # Absolutely no /run/user/NNN/ paths
    assert "/run/user/994" not in text
    assert "/run/user/1000" not in text
    # No bare numeric UIDs in paths
    assert any(f"/run/user/{n}" in text for n in range(100, 2000)) is False


def test_executor_unit_no_longer_depends_on_system_daemon_unit() -> None:
    text = _read(EXECUTOR_UNIT)
    lines = text.splitlines()
    # Must not reference the old system daemon unit in After= / Wants= / Requires=
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("#") or not stripped:
            continue
        dep_directives = ("After=", "Wants=", "Requires=")
        if stripped.startswith(dep_directives):
            assert "vuzol-rootless-docker.service" not in stripped, (
                f"Found old daemon dep in: {stripped}"
            )
    assert "ExecStartPre" in text


def test_executor_readiness_resolves_identity_dynamically() -> None:
    text = _read(EXECUTOR_UNIT)
    # Uses id -u (dynamic, as the User= context)
    assert "id -u" in text
    # Prefers the env var (populated at deploy time without hard-coded UID in repo)
    assert "VUZOL_EXECUTION__ROOTLESS_DOCKER_SOCKET" in text
    # Waits for a socket (-S)
    assert "-S " in text or '[ -S "$SOCKET" ]' in text or "-S" in text
    # No numeric UID literal in the readiness logic
    assert "/run/user/994" not in text
    assert "ProtectHome=read-only" in text


def test_executor_readiness_uses_systemd_literal_dollar_escaping() -> None:
    text = _read(EXECUTOR_UNIT)
    readiness = text.split("ExecStartPre=", 1)[1].split("\n\nExecStart=", 1)[0]
    # systemd uses $$ to pass one literal dollar to /bin/sh. Backslash-dollar
    # is an unknown systemd escape and previously made the deployed preflight
    # exit with status 2 before it could inspect the socket.
    assert "\\$" not in readiness
    assert "$${VUZOL_EXECUTION__ROOTLESS_DOCKER_SOCKET:-}" in readiness
    assert "$$(id -u)" in readiness
    assert "$$(seq 1 150)" in readiness
    assert "$$SOCKET" in readiness


def test_user_daemon_readiness_uses_systemd_literal_dollar_escaping() -> None:
    text = _read(USER_DAEMON_UNIT)
    readiness = text.split("ExecStartPost=", 1)[1].split("\nRestart=", 1)[0]
    assert "\\$" not in readiness
    assert "$$(seq 1 150)" in readiness


def test_no_rootful_socket_anywhere_in_units() -> None:
    for unit in (USER_DAEMON_UNIT, EXECUTOR_UNIT, APPLIER_UNIT, STATIC_PUBLISHER_WORKER):
        text = _read(unit)
        assert "/var/run/docker.sock" not in text
        assert '"/var/run/docker.sock"' not in text


def test_user_daemon_unit_has_delegate_yes_in_service_section() -> None:
    text = _read(USER_DAEMON_UNIT)
    lines = text.splitlines()

    in_service = False
    delegate_line = None
    for line in lines:
        stripped = line.strip()
        if stripped == "[Service]":
            in_service = True
            continue
        if stripped.startswith("[") and stripped != "[Service]":
            in_service = False
            continue
        if in_service and stripped == "Delegate=yes":
            delegate_line = stripped
            break

    assert delegate_line is not None, (
        "Delegate=yes must be present as active directive in [Service]"
    )

    # Also re-assert no User/Group in production user unit (from repair requirements)
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("#") or not stripped:
            continue
        assert not stripped.startswith("User="), f"Found active User= in user unit: {stripped}"
        assert not stripped.startswith("Group="), f"Found active Group= in user unit: {stripped}"

    # No hard-coded numeric UID path
    assert "/run/user/994" not in text
    assert any(f"/run/user/{n}/" in text for n in range(100, 2000)) is False

    # No rootful
    assert "/var/run/docker.sock" not in text


def test_readiness_loops_are_bounded_and_fail_closed() -> None:
    for unit_path, name in [
        (USER_DAEMON_UNIT, "user-daemon"),
        (EXECUTOR_UNIT, "executor"),
    ]:
        text = _read(unit_path)
        # Must contain a bounded loop (seq or for i + limit) instead of bare infinite until
        has_bound = ("seq 1" in text) or ("for i in" in text and ("150" in text or "seq" in text))
        has_timeout_sec = "TimeoutStartSec" in text
        assert has_bound or has_timeout_sec, (
            f"{name} readiness must be bounded (loop or TimeoutStartSec)"
        )

        # The until must not be the old infinite form without guard
        if "until " in text and "do sleep 0.2; done" in text:
            assert "for i in" in text or "seq" in text, (
                f"{name} must not have unguarded infinite until"
            )

        # Must fail closed on timeout (exit 1 on fail)
        assert "exit 1" in text or "exit 1" in text.replace(" ", ""), (
            f"{name} must fail closed on timeout"
        )


def test_applier_has_only_the_managed_repository_write_boundary() -> None:
    text = _read(APPLIER_UNIT)
    assert "ExecStart=/opt/vuzol/current/.venv/bin/python -m vuzol.cli.applier" in text
    assert "ReadWritePaths=/srv/vuzol/repositories /srv/vuzol/artifacts " in text
    assert "ReadOnlyPaths=/srv/vuzol/worktrees /etc/vuzol " in text
    assert "ReadOnlyPaths=/srv/vuzol/repositories" not in text
    assert "/var/lib/vuzol-provider-state" not in text
    assert "docker.sock" not in text
    assert "NoNewPrivileges=true" in text
    assert "ProtectSystem=strict" in text


def test_deploy_bounds_retained_releases_and_build_cache() -> None:
    script = (REPO_ROOT / "deploy/production/deploy.sh").read_text()
    assert "\nKEEP=2\n" in script
    assert "docker builder prune -f --max-used-space 500mb " in script


def test_ops_runner_is_installed_like_the_deploy_runner() -> None:
    script = (REPO_ROOT / "deploy/production/deploy.sh").read_text()
    runner = _read(REPO_ROOT / "deploy/production/vuzol-ops-runner.sh")
    service = _read(UNITS / "vuzol-ops-runner.service")
    timer = _read(UNITS / "vuzol-ops-runner.timer")
    assert "ExecStart=/usr/local/bin/vuzol-ops-runner.sh" in service
    assert "Type=oneshot" in service and "NoNewPrivileges=true" in service
    assert "OnUnitActiveSec=15s" in timer and "WantedBy=timers.target" in timer
    assert "/usr/local/bin/vuzol-ops-runner.sh\n" in script
    assert 'TIMERS="$TIMERS vuzol-ops-runner.timer"' in script
    # The queue is closed to every other account, the executor's included.
    assert "install -d -o 1000 -g root -m 0700 /var/lib/vuzol/ops\n" in script
    # So is the key that runs commands on the nodes; only root reads it.
    assert "install -d -o root -g root -m 0700 /etc/vuzol/node-ops\n" in script
    assert "/etc/vuzol/node-ops" in runner
    compose = (REPO_ROOT / "deploy/production/compose.yaml").read_text()
    assert "node-ops" not in compose
    assert not any("node-ops" in unit.read_text() for unit in UNITS.glob("*.service"))
    # One lock: an operation never overlaps a deploy.
    assert "/run/vuzol-deploy.lock" in script and "/run/vuzol-deploy.lock" in runner


def _compose_services() -> dict[str, str]:
    """Each production container with its part of compose.yaml."""
    text = (REPO_ROOT / "deploy/production/compose.yaml").read_text()
    services = re.split(r"^\S", text.split("\nservices:\n", 1)[1], maxsplit=1, flags=re.M)[0]
    parts = re.split(r"^  ([a-z-]+):\n", services, flags=re.M)[1:]
    return dict(zip(parts[::2], parts[1::2], strict=True))


def test_only_ingress_can_write_the_deploy_queue() -> None:
    users = {name for name, text in _compose_services().items() if "/var/lib/vuzol/deploy" in text}
    assert users == {"telegram-ingress"}


def test_health_report_expects_every_compose_service() -> None:
    assert set(CONTAINERS) == set(_compose_services())


def test_deploy_runner_is_bounded() -> None:
    assert "\nTimeoutStartSec=45min\n" in _read(UNITS / "vuzol-deploy-runner.service")


def test_retention_may_write_the_runtime_journal() -> None:
    paths = _read(UNITS / "vuzol-retention.service").split("ReadWritePaths=", 1)[1].split("\n")[0]
    assert "/srv/vuzol/runtime-journal" in paths.split()


def test_health_units_get_container_states_without_docker_access() -> None:
    for name in ("report", "alert"):
        text = _read(UNITS / f"vuzol-health-{name}.service")
        states = f"/run/vuzol-health/{name}.tsv"
        script = "/opt/vuzol/current/deploy/production/vuzol-container-states.sh"
        assert f"\nExecStartPre=-+{script} {states}\n" in text
        assert f"--containers-file {states}" in text
        assert "User=vuzol-executor" in text
        assert "docker.sock" not in text and "SupplementaryGroups" not in text
