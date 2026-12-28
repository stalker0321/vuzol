"""The host runner of approved server operations, run for real against stub commands."""
# ruff: noqa: RUF001

import json
import os
import subprocess
import time
import uuid
from pathlib import Path

import pytest

RUNNER = Path(__file__).resolve().parents[3] / "deploy/production/vuzol-ops-runner.sh"

# Logs every call. "docker exec" is the database: it answers the claim from a file and
# keeps the arguments of the finishing statement.
_STUB = r"""#!/bin/sh
name=$(basename "$0")
if [ "$name" = docker ] && [ "$1" = exec ]; then
  query=$(cat)
  case "$query" in
    *"SET state = 'running'"*)
      [ -f "$STUBS/db-down" ] && exit 2
      cat "$STUBS/claim"
      ;;
    *)
      [ -f "$STUBS/finish-down" ] && exit 2
      for arg in "$@"; do printf '%s\0' "$arg"; done >"$STUBS/finished"
      ;;
  esac
  exit 0
fi
printf '%s\n' "$name $*" >>"$STUBS/calls"
if [ "$name" = sudo ]; then shift; exec "$@"; fi
if [ "$name" = ssh ]; then
  # The node: runs the command string the way sshd does, against the same stubs.
  for command in "$@"; do :; done
  [ -f "$STUBS/no-route" ] && { echo "connect: No route to host" >&2; exit 255; }
  exec sh -c "$command"
fi
[ -f "$STUBS/fail-$name" ] && { echo "$name broke <&> badly"; exit 3; }
case "$name $*" in
  "docker inspect"*) cat "$STUBS/inspect" 2>/dev/null || echo "running 0" ;;
  *" version "*) echo 29.3.0 ;;
  "vuzol-compose ps -a -q"*) echo abc123 ;;
  "wg show"*) cat "$STUBS/wg-output" 2>/dev/null || echo "interface: wg0" ;;
  "systemctl show"*LoadState" --value") cat "$STUBS/load" 2>/dev/null || echo loaded ;;
  "systemctl show"*NRestarts" --value")
    [ -f "$STUBS/crash-loop" ] && { wc -l <"$STUBS/calls"; exit 0; }
    echo 0
    ;;
  "systemctl is-active"*) echo active ;;
  "systemctl list-units"*) echo "vuzol-node-tunnel@gcp.service loaded active running Tunnel" ;;
  *) echo "$name output" ;;
esac
"""


_COMMANDS = (
    *("docker", "systemctl", "journalctl", "apt-get", "df", "du", "vuzol-compose"),
    *("ssh", "sudo", "wg", "wg-quick", "ufw", "ss", "ip", "uptime", "free"),
)


class Host:
    def __init__(self, root: Path) -> None:
        self.stubs = root / "stubs"
        self.queue = root / "ops"
        self.root = root
        nodes = root / "nodes"
        for directory in (self.stubs, self.queue, nodes, root / "releases"):
            directory.mkdir()
        for name in _COMMANDS:
            stub = self.stubs / name
            stub.write_text(_STUB)
            stub.chmod(0o755)
        for node in ("gcp", "vps-ua", "vuzol-main"):
            (nodes / f"{node}.env").write_text(
                f"VUZOL_NODE_SSH=tunnel@{node}.test\n"
                f"VUZOL_NODE_LOCAL_SOCKET=/sock/{node}.sock\n"
                f"VUZOL_NODE_OPS_SSH=ops@{node}.test\n"
            )
        (root / "node-ops").mkdir()
        (root / "node-ops/id_ed25519").write_text("key\n")
        self.claim("claimed")

    def claim(self, answer: str) -> None:
        (self.stubs / "claim").write_text(answer + "\n")

    def mark(self, name: str) -> None:
        (self.stubs / name).touch()

    def request(self, op_id: object, params: object = None, **extra: object) -> Path:
        key = str(uuid.uuid4())
        path = self.queue / f"{key}.json"
        path.write_text(json.dumps({"id": key, "op_id": op_id, "params": params or {}, **extra}))
        return path

    def run(self) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["sh", str(RUNNER)],
            env={
                "PATH": f"{self.stubs}:{os.environ['PATH']}",
                "STUBS": str(self.stubs),
                "DOCKER_HOST": "unix:///rootless.sock",
                "VUZOL_OPS_QUEUE_DIR": str(self.queue),
                "VUZOL_DEPLOY_LOCK": str(self.root / "lock"),
                "VUZOL_NODES_DIR": str(self.root / "nodes"),
                "VUZOL_NODE_OPS_DIR": str(self.root / "node-ops"),
                "VUZOL_RELEASES_DIR": str(self.root / "releases"),
                "VUZOL_COMPOSE": str(self.stubs / "vuzol-compose"),
                "VUZOL_OPS_SETTLE_SECONDS": "0",
            },
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )

    @property
    def calls(self) -> list[str]:
        path = self.stubs / "calls"
        return path.read_text().splitlines() if path.exists() else []

    @property
    def finished(self) -> dict[str, str] | None:
        path = self.stubs / "finished"
        if not path.exists():
            return None
        args = path.read_text().split("\0")
        return dict(arg.split("=", 1) for arg in args if "=" in arg)


@pytest.fixture
def host(tmp_path: Path) -> Host:
    return Host(tmp_path)


@pytest.mark.parametrize(
    ("op_id", "params", "expected"),
    [
        ("disk_status", {}, ["docker system df", "journalctl --disk-usage"]),
        (
            "disk_cleanup",
            {},
            [
                "docker image prune -f",
                "docker builder prune -f --max-used-space 500mb",
                "journalctl --vacuum-size=100M",
                "apt-get clean",
            ],
        ),
        ("service_status", {}, ["vuzol-compose ps --all"]),
        (
            "node_health",
            {},
            [
                "docker -H unix:///sock/gcp.sock version",
                "docker -H unix:///sock/vps-ua.sock version",
                "docker -H unix:///sock/vuzol-main.sock version",
            ],
        ),
        (
            "restart_tunnel",
            {"node": "vps-ua"},
            ["systemctl restart vuzol-node-tunnel@vps-ua.service"],
        ),
        ("restart_compose_service", {"service": "personal"}, ["vuzol-compose restart personal"]),
        (
            "remote_node_status",
            {"node": "gcp"},
            ["ssh ", "uptime", "free -h", "df -h -l", "docker ps"],
        ),
        (
            "remote_node_status",
            {"node": "vuzol-main"},
            ["ssh ", "uptime", "free -h", "df -h -l", "docker ps"],
        ),
        (
            "remote_service_status",
            {"node": "vps-ua", "service": "tailscaled"},
            ["ssh ", "systemctl show tailscaled "],
        ),
        (
            "remote_disk_cleanup",
            {"node": "vps-ua"},
            [
                "ssh ",
                "docker image prune -f",
                "docker builder prune -f --max-used-space 500mb",
                "journalctl --vacuum-size=100M",
                "apt-get clean",
            ],
        ),
        (
            "remote_wireguard_status",
            {"node": "vps-ua"},
            ["ssh ", "wg show", "ip -4 addr show wg0", "ufw status"],
        ),
        (
            "remote_firewall_preview",
            {"node": "gcp"},
            ["ssh ", "ss -H -tulnp", "ufw status verbose"],
        ),
        (
            "remote_restart_service",
            {"node": "vps-ua", "service": "wg-quick@wg0"},
            ["wg-quick strip wg0", "systemctl restart wg-quick@wg0"],
        ),
    ],
)
def test_approved_operation_runs_once_and_reports(
    host: Host, op_id: str, params: dict[str, str], expected: list[str]
) -> None:
    path = host.request(op_id, params)
    result = host.run()
    assert result.returncode == 0, result.stderr
    for call in expected:
        assert sum(line.startswith(call) for line in host.calls) == 1, host.calls
    assert host.finished is not None
    assert (host.finished["id"], host.finished["state"]) == (path.stem, "succeeded")
    assert "<pre>" in host.finished["html"]
    assert not path.exists()

    (host.stubs / "calls").unlink()
    assert host.run().returncode == 0
    assert host.calls == []


def test_restart_touches_only_the_named_target(host: Host) -> None:
    host.request("restart_compose_service", {"service": "worker"})
    host.run()
    restarts = [line for line in host.calls if "restart" in line]
    assert restarts == ["vuzol-compose restart worker"]


@pytest.mark.parametrize(
    ("op_id", "params"),
    [
        ("shell", {}),
        ("disk_status", {"node": "gcp"}),
        ("restart_tunnel", {}),
        ("restart_tunnel", {"node": "vuzol-main2"}),
        ("restart_tunnel", {"service": "personal"}),
        ("restart_compose_service", {"service": "postgres"}),
        ("restart_tunnel", {"node": "gcp", "service": "personal"}),
        ("remote_node_status", {}),
        ("remote_node_status", {"node": "local"}),
        ("remote_restart_service", {"node": "gcp"}),
        ("remote_restart_service", {"node": "vps-ua", "service": "tailscaled"}),
        ("remote_restart_service", {"node": "vps-ua", "service": "ssh"}),
        ("remote_service_status", {"node": "vps-ua", "service": "postgres"}),
    ],
)
def test_host_refuses_what_its_own_allowlist_lacks(
    host: Host, op_id: str, params: dict[str, str]
) -> None:
    host.request(op_id, params)
    host.run()
    assert host.calls == []
    assert host.finished is not None and host.finished["state"] == "failed"


@pytest.mark.parametrize(
    ("op_id", "params"),
    [
        ("disk_status; touch pwned", {}),
        ("restart_tunnel", {"node": "gcp; touch pwned"}),
        ("restart_tunnel", {"node": "$(touch pwned)"}),
        ("restart_tunnel", {"node": "gcp\n"}),
        ("remote_restart_service", {"node": "gcp", "service": "docker", "x": "y"}),
        ("remote_restart_service", {"node": "gcp", "service": "docker; touch pwned"}),
        ("remote_restart_service", {"node": "gcp", "service": "docker node=vps-ua"}),
        ("remote_node_status", {"node": "-oProxyCommand=touch pwned"}),
        ("restart_tunnel", {"node": ["gcp"]}),
        ("restart_tunnel", ["gcp"]),
        (["disk_status"], {}),
    ],
)
def test_malformed_requests_are_removed_unread(host: Host, op_id: object, params: object) -> None:
    path = host.request(op_id, params)
    result = host.run()
    assert result.returncode == 0
    assert not path.exists() and host.calls == [] and host.finished is None
    assert not list(host.root.rglob("pwned"))


def test_foreign_files_are_not_followed_or_run(host: Host) -> None:
    secret = host.root / "secret.json"
    key = str(uuid.uuid4())
    secret.write_text(json.dumps({"id": key, "op_id": "disk_status", "params": {}}))
    link = host.queue / f"{key}.json"
    link.symlink_to(secret)
    renamed = host.request("disk_status")
    renamed.rename(host.queue / f"{uuid.uuid4()}.json")
    host.request("disk_status", command="id")
    os.mkfifo(host.queue / f"{uuid.uuid4()}.json")
    (host.queue / "$(id).json").write_text("{}")
    (host.queue / f"{uuid.uuid4()}.json").write_text("[" * 5000)

    assert host.run().returncode == 0
    assert host.calls == [] and host.finished is None
    assert secret.exists() and not link.exists()
    assert [entry.name for entry in host.queue.iterdir()] == ["$(id).json"]


@pytest.mark.parametrize("state", ["cancelled", "succeeded", "failed", "approved", "missing"])
def test_request_the_database_does_not_approve_is_dropped(host: Host, state: str) -> None:
    host.claim(state)
    path = host.request("disk_cleanup")
    host.run()
    assert host.calls == [] and host.finished is None and not path.exists()


def test_uncommitted_approval_waits_and_then_expires(host: Host) -> None:
    host.claim("proposed")
    path = host.request("disk_cleanup")
    host.run()
    assert path.exists() and host.calls == []
    os.utime(path, (0, 0))
    host.run()
    assert not path.exists() and host.calls == []


def test_interrupted_operation_is_reported_and_not_repeated(host: Host) -> None:
    host.claim("running")
    path = host.request("restart_tunnel", {"node": "gcp"})
    host.run()
    assert host.calls == [] and not path.exists()
    assert host.finished is not None and host.finished["state"] == "failed"
    assert "прервалось" in host.finished["output"]


def test_database_outage_keeps_the_request(host: Host) -> None:
    host.mark("db-down")
    path = host.request("disk_cleanup")
    assert host.run().returncode == 0
    assert path.exists() and host.calls == []


def test_lost_result_keeps_the_request_for_the_next_run(host: Host) -> None:
    host.mark("finish-down")
    path = host.request("disk_status")
    assert host.run().returncode == 0
    assert path.exists() and host.finished is None


def test_failing_command_is_reported_escaped(host: Host) -> None:
    host.mark("fail-apt-get")
    host.request("disk_cleanup")
    host.run()
    assert host.finished is not None and host.finished["state"] == "failed"
    assert "broke <&> badly" in host.finished["output"]
    assert "broke &lt;&amp;&gt; badly" in host.finished["html"]
    # One failed step does not hide the rest of the report.
    assert any(line.startswith("df -h --output=avail") for line in host.calls)


def test_crash_looping_container_is_a_failure(host: Host) -> None:
    (host.stubs / "inspect").write_text("restarting 4\n")
    host.request("restart_compose_service", {"service": "mcp"})
    host.run()
    assert host.finished is not None and host.finished["state"] == "failed"


def test_output_is_bounded_for_telegram(host: Host) -> None:
    (host.stubs / "df").write_text("#!/bin/sh\nyes '<&>' | head -c 300000\n")
    host.request("disk_status")
    host.run()
    assert host.finished is not None
    assert len(host.finished["output"]) <= 3010
    assert len(host.finished["html"]) < 3600


def test_waits_while_a_deploy_holds_the_lock(host: Host) -> None:
    path = host.request("disk_cleanup")
    with subprocess.Popen(
        ["flock", str(host.root / "lock"), "sh", "-c", "echo held; read _"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as deploy:
        assert deploy.stdout is not None and deploy.stdin is not None
        deploy.stdout.readline()
        assert host.run().returncode == 0
        assert path.exists() and host.calls == []
        deploy.stdin.close()
    host.run()
    assert not path.exists()


def test_script_never_evaluates_request_text() -> None:
    script = RUNNER.read_text()
    code = [line for line in script.splitlines() if not line.lstrip().startswith("#")]
    assert not any("eval " in line or "sh -c" in line for line in code)
    assert "docker system prune" not in script and "volume" not in script


# --- operations on a node -------------------------------------------------------------


def test_node_commands_go_only_to_the_named_node_with_the_operations_key(host: Host) -> None:
    host.request("remote_restart_service", {"node": "vps-ua", "service": "docker"})
    host.run()
    assert host.finished is not None and host.finished["state"] == "succeeded"
    sessions = [line for line in host.calls if line.startswith("ssh ")]
    # The restart, then two equal probes over connections of their own.
    assert [line.rpartition("-- ")[2] for line in sessions] == [
        "restart docker",
        "probe docker",
        "probe docker",
    ]
    for line in sessions:
        assert " ops@vps-ua.test sudo -n sh -s -- " in line
        assert f"-i {host.root}/node-ops/id_ed25519 " in line
        assert "-F /dev/null " in line and "StrictHostKeyChecking=yes" in line
    assert [line for line in host.calls if line.startswith("systemctl restart")] == [
        "systemctl restart docker"
    ]


def test_root_login_needs_no_sudo(host: Host) -> None:
    (host.root / "nodes/gcp.env").write_text("VUZOL_NODE_OPS_SSH=root@gcp.test\n")
    host.request("remote_node_status", {"node": "gcp"})
    host.run()
    assert host.finished is not None and host.finished["state"] == "succeeded"
    assert not any(line.startswith("sudo") for line in host.calls)


@pytest.mark.parametrize(
    "case", ["no_target", "no_key", "-oProxyCommand=id@gcp", "ops@gcp.test;id", "ops@-x"]
)
def test_node_without_usable_access_is_never_contacted(host: Host, case: str) -> None:
    if case == "no_key":
        (host.root / "node-ops/id_ed25519").unlink()
    else:
        # The tunnel's own login only forwards a socket and is no substitute.
        line = "VUZOL_NODE_SSH=t@gcp\n" if case == "no_target" else f"VUZOL_NODE_OPS_SSH={case}\n"
        (host.root / "nodes/gcp.env").write_text(line)
    host.request("remote_node_status", {"node": "gcp"})
    host.run()
    assert host.calls == []
    assert host.finished is not None and host.finished["state"] == "failed"
    assert (
        "VUZOL_NODE_OPS_SSH" in host.finished["output"] or "не настроен" in host.finished["output"]
    )


def test_unreachable_node_is_a_failure(host: Host) -> None:
    host.mark("no-route")
    host.request("remote_restart_service", {"node": "gcp", "service": "docker"})
    host.run()
    assert host.finished is not None and host.finished["state"] == "failed"
    assert "Нет связи с узлом gcp" in host.finished["output"]
    assert not any(line.startswith("systemctl") for line in host.calls)


def test_broken_or_missing_service_is_not_restarted(host: Host) -> None:
    host.mark("fail-wg-quick")
    host.request("remote_restart_service", {"node": "vps-ua", "service": "wg-quick@wg0"})
    host.run()
    assert host.finished is not None and host.finished["state"] == "failed"
    assert "не прошли проверку" in host.finished["output"]
    # What the check printed may hold the private key.
    assert "broke" not in host.finished["output"]

    (host.stubs / "load").write_text("not-found\n")
    host.request("remote_restart_service", {"node": "gcp", "service": "microsocks-tailscale"})
    host.run()
    assert host.finished["state"] == "failed"
    assert not any("systemctl restart" in line for line in host.calls)


def test_node_service_that_restarts_in_circles_is_a_failure(host: Host) -> None:
    host.mark("crash-loop")
    host.request("remote_restart_service", {"node": "gcp", "service": "microsocks-tailscale"})
    host.run()
    assert host.finished is not None and host.finished["state"] == "failed"
    assert "не работает устойчиво" in host.finished["output"]


def test_cleanup_goes_on_where_the_node_has_no_system_docker(host: Host) -> None:
    host.mark("fail-docker")
    host.request("remote_disk_cleanup", {"node": "vps-ua"})
    host.run()
    assert host.finished is not None and host.finished["state"] == "succeeded"
    assert "шаг пропущен" in host.finished["output"]
    assert "apt-get clean" in host.calls and "docker image prune -f" not in host.calls


def test_keys_and_tokens_never_leave_the_runner(host: Host) -> None:
    public, private, shared, stray = (letter * 42 + "A=" for letter in "PKSX")
    secrets = {
        private,
        shared,
        stray,
        "hunter2hunter2",
        "ghp_" + "a" * 36,
        "123456789:" + "b" * 35,
        "MIIEsecretbody",
    }
    (host.stubs / "wg-output").write_text(
        f"interface: wg0\n  public key: {public}\n  private key: {private}\n\n"
        f"peer: {public}\n  preshared key: {shared}\n  PrivateKey = {private}\n"
        f"  allowed ips: 10.8.0.2/32\n{stray}\npassword=hunter2hunter2\n"
        f"ghp_{'a' * 36}\n"
        "https://user:hunter2hunter2@host/\n"  # pragma: allowlist secret
        f"123456789:{'b' * 35}\n"
        "-----BEGIN OPENSSH PRIVATE KEY-----\n"  # pragma: allowlist secret
        "MIIEsecretbody\n-----END OPENSSH PRIVATE KEY-----\n"
    )
    host.request("remote_wireguard_status", {"node": "vps-ua"})
    host.run()
    assert host.finished is not None and host.finished["state"] == "succeeded"
    for field in ("output", "html"):
        assert not [secret for secret in secrets if secret in host.finished[field]]
        # Peers stay distinguishable, and the rest stays readable.
        assert f"peer: {'P' * 8}…" in host.finished[field] and public not in host.finished[field]
        assert "allowed ips: 10.8.0.2/32" in host.finished[field]


def test_a_secret_cut_by_the_size_limit_does_not_lose_its_label(host: Host) -> None:
    # The 64 KiB tail begins inside the password. The filler is control characters, which
    # the runner drops: without the guard, the cut password would be in the kept output.
    tail = "\x01" * 63000 + "\nend\n"
    head = "password=" + "Z" * 4000
    (host.stubs / "wg-output").write_text(f"{head}\n{tail}")
    host.request("remote_wireguard_status", {"node": "vps-ua"})
    host.run()
    assert host.finished is not None and host.finished["state"] == "succeeded"
    assert "end" in host.finished["output"] and "ZZZZ" not in host.finished["output"]


def test_blank_lines_are_rendered_in_linear_time(host: Host) -> None:
    function = RUNNER.read_text().partition("\nrender() {\n")[2]
    render = function.partition("<<'PY'\n")[2].partition("\nPY\n")[0]
    assert "def redact" in render
    (host.root / "raw").write_bytes(b"\n" * 65536)
    started = time.perf_counter()
    subprocess.run(
        ["python3", "-I", "-", str(host.root)], input=render, text=True, timeout=20, check=True
    )
    assert time.perf_counter() - started < 1.0
    assert (host.root / "plain").read_text() == ""


def test_other_projects_reach_only_remote_operations_in_the_claim() -> None:
    script = RUNNER.read_text()
    assert "AND (project_id = 'vuzol' OR starts_with(op_id, 'remote_'))" in script
