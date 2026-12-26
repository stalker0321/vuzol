"""The host runner of queued deploys, run for real against stub commands."""

import json
import os
import subprocess
import time
import uuid
from pathlib import Path

import pytest

DEPLOY = Path(__file__).resolve().parents[3] / "deploy/production"
SHA = "a" * 40
OLD_SHA = "b" * 40

# "docker exec" is the database: files hold the row's state and the finishing arguments.
_DOCKER = r"""#!/bin/sh
[ "$1" = exec ] || { cat "$STUBS/sandboxes" 2>/dev/null; exit 0; }
query=$(cat)
[ -f "$STUBS/db-down" ] && exit 2
case "$query" in
  *"SET state = 'running'"*)
    if [ "$(cat "$STUBS/state")" = approved ] && [ ! -f "$STUBS/cancel-late" ]; then
      echo running >"$STUBS/state"
      echo claimed
    else
      echo refused
    fi
    ;;
  *"UPDATE deploy_requests"*)
    [ -f "$STUBS/finish-down" ] && exit 2
    for arg in "$@"; do printf '%s\0' "$arg"; done >"$STUBS/finished"
    ;;
  *) cat "$STUBS/state" ;;
esac
"""
_GIT = r"""#!/bin/sh
case "$*" in *rev-parse*) [ ! -f "$STUBS/unknown-commit" ] ;; esac
"""
_DEPLOY = r"""#!/bin/sh
echo "$1 lock=$VUZOL_DEPLOY_LOCK_HELD" >>"$STUBS/deploys"
[ ! -f "$STUBS/fail-$1" ]
"""


class Host:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.stubs = root / "stubs"
        self.pending = root / "queue/pending.json"
        script = root / "repo/deploy/production/deploy.sh"
        for directory in (self.stubs, self.pending.parent, script.parent):
            directory.mkdir(parents=True)
        for path, text in (
            (self.stubs / "docker", _DOCKER),
            (self.stubs / "git", _GIT),
            (self.stubs / "runuser", "#!/bin/sh\n"),
            (script, _DEPLOY),
        ):
            path.write_text(text)
            path.chmod(0o755)
        (root / "installed").write_text(OLD_SHA + "\n")
        self.state("approved")

    def state(self, value: str) -> None:
        (self.stubs / "state").write_text(value + "\n")

    def mark(self, name: str) -> None:
        (self.stubs / name).touch()

    def queue(self, **changes: object) -> str:
        key = str(uuid.uuid4())
        self.pending.write_text(json.dumps({"id": key, "commit_sha": SHA, "chat_id": 1, **changes}))
        return key

    def run(self) -> int:
        return subprocess.run(
            ["sh", str(DEPLOY / "vuzol-deploy-runner.sh")],
            env={
                "PATH": f"{self.stubs}:{os.environ['PATH']}",
                "STUBS": str(self.stubs),
                "VUZOL_SOURCE_REPO": str(self.root / "repo"),
                "VUZOL_MANAGED_REPO": str(self.root / "managed"),
                "VUZOL_DEPLOY_QUEUE_DIR": str(self.pending.parent),
                "VUZOL_DEPLOY_LOCK": str(self.root / "lock"),
                "VUZOL_INSTALLED_FILE": str(self.root / "installed"),
                "VUZOL_EXECUTOR_RUNTIME_DIR": str(self.root / "runtime"),
                "VUZOL_DEPLOY_SETTLE_SECONDS": "0",
            },
            capture_output=True,
            timeout=30,
            check=False,
        ).returncode

    @property
    def deploys(self) -> list[str]:
        path = self.stubs / "deploys"
        return path.read_text().splitlines() if path.exists() else []

    @property
    def finished(self) -> dict[str, str]:
        path = self.stubs / "finished"
        args = path.read_text().split("\0") if path.exists() else []
        return dict(arg.split("=", 1) for arg in args if "=" in arg)


@pytest.fixture
def host(tmp_path: Path) -> Host:
    return Host(tmp_path)


def test_an_approved_commit_is_deployed_once(host: Host) -> None:
    key = host.queue()
    assert host.run() == 0
    assert host.deploys == [f"{SHA} lock=1"]
    assert (host.finished["id"], host.finished["state"]) == (key, "succeeded")
    assert not host.pending.exists()
    assert host.run() == 0
    assert len(host.deploys) == 1


@pytest.mark.parametrize("state", ["cancelled", "succeeded", "failed", "mismatch"])
def test_a_file_without_a_matching_approval_is_removed(host: Host, state: str) -> None:
    host.queue()
    host.state(state)
    assert host.run() == 0
    assert host.deploys == [] and host.finished == {}
    assert not host.pending.exists()


def test_a_missing_row_gets_time_to_be_committed(host: Host) -> None:
    host.queue()
    host.state("missing")
    assert host.run() == 0
    assert host.pending.exists()
    old = time.time() - 600
    os.utime(host.pending, (old, old))
    assert host.run() == 0
    assert not host.pending.exists() and host.deploys == []


def test_an_interrupted_deploy_is_reported_and_not_repeated(host: Host) -> None:
    host.queue()
    host.state("running")
    assert host.run() == 1
    assert host.deploys == []
    assert host.finished["state"] == "failed" and "ручная проверка" in host.finished["message"]
    assert not host.pending.exists()


@pytest.mark.parametrize("trouble", ["db-down", "cancel-late"])
def test_nothing_is_deployed_without_a_claim(host: Host, trouble: str) -> None:
    host.queue()
    host.mark(trouble)
    assert host.run() == 0
    assert host.deploys == [] and host.pending.exists()


def test_an_unstored_result_keeps_the_file_for_the_next_run(host: Host) -> None:
    host.queue()
    host.mark("finish-down")
    assert host.run() == 0
    assert len(host.deploys) == 1 and host.pending.exists()
    (host.stubs / "finish-down").unlink()
    assert host.run() == 1
    assert len(host.deploys) == 1 and "прервалась" in host.finished["message"]


@pytest.mark.parametrize(
    "changes",
    [
        {"commit_sha": "main"},
        {"commit_sha": "A" * 40},
        {"commit_sha": SHA + "\n"},
        {"commit_sha": SHA[:12]},
        {"commit_sha": 5},
        {"id": "x"},
        {"id": None},
        {"padding": "x" * 5000},
    ],
)
def test_a_malformed_request_is_removed(host: Host, changes: dict[str, object]) -> None:
    host.queue(**changes)
    assert host.run() == 1
    assert host.deploys == [] and not host.pending.exists()


def test_a_failed_deploy_rolls_back(host: Host) -> None:
    host.queue()
    host.mark(f"fail-{SHA}")
    assert host.run() == 1
    assert [line.split()[0] for line in host.deploys] == [SHA, OLD_SHA]
    assert host.finished["state"] == "failed" and "откат" in host.finished["message"]


def test_an_unknown_commit_is_reported(host: Host) -> None:
    host.queue()
    host.mark("unknown-commit")
    assert host.run() == 1
    assert host.deploys == [] and "не найден" in host.finished["message"]


def test_container_states_are_written_whole_or_not_at_all(tmp_path: Path) -> None:
    docker = tmp_path / "bin/docker"
    docker.parent.mkdir()
    out = tmp_path / "run/states.tsv"

    def run(body: str) -> int:
        docker.write_text(f"#!/bin/sh\n{body}\n")
        docker.chmod(0o755)
        return subprocess.run(
            ["sh", str(DEPLOY / "vuzol-container-states.sh"), str(out)],
            env={"PATH": f"{docker.parent}:{os.environ['PATH']}", "DOCKER_HOST": "unix:///other"},
            capture_output=True,
            check=False,
        ).returncode

    assert run('echo "worker${DOCKER_HOST:-}"') == 0
    assert out.read_text() == "worker\n" and out.stat().st_mode & 0o777 == 0o644
    # A failing Docker leaves neither the old answer nor a partial one.
    assert run("echo half; exit 1") != 0
    assert list(out.parent.iterdir()) == []
