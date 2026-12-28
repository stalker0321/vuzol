"""Rules of a detached run: progress, pace, milestones, stall, limits and its Docker side."""
# ruff: noqa: RUF001

import hashlib
import json
import subprocess
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from vuzol.execution import detached_containers
from vuzol.execution.batch_bridge import BatchBridgeSpec
from vuzol.execution.detached_bridge import DetachedBridge, parse_usage, proxy_name
from vuzol.execution.detached_containers import (
    DetachedContainers,
    create_arguments,
    run_environment,
    run_labels,
)
from vuzol.execution.detached_runs import (
    BatchUsage,
    DetachedRunPoller,
    LaunchRefused,
    Observation,
    Progress,
    container_name,
    eta_seconds,
    milestone,
    observe,
    parse_progress,
    progress_path,
    record_progress,
    resumable,
)
from vuzol.execution.domain import MountMode, SandboxMount, SandboxSpec
from vuzol.execution.sandbox import RootlessDockerRuntime, SandboxError
from vuzol.storage.models import DetachedRun

START = datetime(2026, 12, 24, 10, tzinfo=UTC)
REPO = Path(__file__).resolve().parents[3]
SECCOMP = REPO / "deploy/seccomp/vuzol-sandbox.json"
IMAGE = "sandbox@sha256:" + "a" * 64


def make_run(**changes: Any) -> DetachedRun:
    run_id = uuid.uuid4()
    return DetachedRun(
        **{
            "id": run_id,
            "project_id": "demo",
            "goal_id": uuid.uuid4(),
            "owner_user_id": 42,
            "chat_id": -100,
            "thread_id": 5,
            "title": "Разбор архива",
            "command": ["python", "job.py", "--all"],
            "node": "local",
            "container_name": container_name(run_id),
            "container_id": "c" * 64,
            "progress_path": progress_path(run_id),
            "code_commit": "b" * 40,
            "state": "running",
            "stall_timeout_seconds": 600,
            "max_duration_seconds": 7200,
            "done_count": 0,
            "base_count": 0,
            "error_count": 0,
            "error_base_done": 0,
            "error_base_count": 0,
            "last_milestone_percent": 0,
            "card_revision": 0,
            "started_at": START,
            "last_progress_at": START,
            "last_seen_at": START,
            **changes,
        }
    )


def report(done: int, total: int | None = 100, **fields: Any) -> Progress:
    progress = parse_progress(json.dumps({"done": done, "total": total, **fields}).encode())
    assert progress is not None
    return progress


def running(progress: Progress | None = None) -> Observation:
    return Observation("running", progress=progress)


# --- progress file ---


def test_progress_file_is_read() -> None:
    progress = report(1200, 5000, errors=3, checkpoint="state/ck.json", note="  part\n 2 ")
    assert (progress.done, progress.total, progress.errors) == (1200, 5000, 3)
    assert progress.checkpoint == "/data/outputs/state/ck.json"
    assert progress.note == "part 2"


@pytest.mark.parametrize(
    "raw",
    [
        None,
        b"",
        b'{"done": 12',
        b"[1]",
        b"\xff\xfe",
        b'{"total": 5}',
        b'{"done": -1}',
        b'{"done": true}',
        b'{"done": 1.5}',
        b'{"done": 1e999}',
        b'{"done": 99999999999999999999}',
        b"[" * 60_000,
        b'{"done": 1, "note": "' + b"x" * 70_000 + b'"}',
    ],
)
def test_broken_progress_is_ignored(raw: bytes | None) -> None:
    assert parse_progress(raw) is None


@pytest.mark.parametrize(
    "path", ["../x", "/etc/passwd", "/data/outputs", "", 5, "a/../../../b", "x" * 600, "a\0b"]
)
def test_checkpoint_outside_the_outputs_is_dropped(path: object) -> None:
    assert report(1, checkpoint=path).checkpoint is None


def test_optional_fields_degrade_to_unknown() -> None:
    progress = report(1, 0, errors="many", note=7)
    assert (progress.total, progress.errors, progress.note) == (None, 0, None)


# --- pace and milestones ---


def test_eta_follows_this_runs_own_pace() -> None:
    now = START + timedelta(seconds=100)
    run = make_run(done_count=25, total_count=100, last_progress_at=now)
    assert eta_seconds(run, now) == 300
    assert eta_seconds(run, now + timedelta(seconds=50)) == 250
    # A continuation: 20 of the 25 were done by its predecessor.
    run.base_count = 20
    assert eta_seconds(run, now) == 1500
    run.base_count = 25
    assert eta_seconds(run, now) is None
    assert eta_seconds(make_run(done_count=5, last_progress_at=now), now) is None


@pytest.mark.parametrize(
    ("done", "expected"), [(0, 0), (24, 0), (25, 25), (74, 50), (99, 75), (100, 75), (140, 75)]
)
def test_milestones_are_quarters_without_the_end(done: int, expected: int) -> None:
    assert milestone(done, 100) == expected
    assert milestone(done, None) == 0


def test_only_milestones_are_events_and_each_one_once() -> None:
    run = make_run()
    seen = [
        observe(run, running(report(done)), START + timedelta(minutes=done))
        for done in range(1, 101)
    ]
    assert [(done, event) for done, event in enumerate(seen, 1) if event] == [
        (25, "milestone"),
        (50, "milestone"),
        (75, "milestone"),
    ]


def test_a_jump_over_several_milestones_is_one_event() -> None:
    run = make_run()
    assert observe(run, running(report(80)), START) == "milestone"
    assert run.last_milestone_percent == 75
    assert observe(run, running(report(90)), START) is None


def test_unchanged_file_is_not_progress() -> None:
    run = make_run()
    observe(run, running(report(10)), START + timedelta(minutes=1))
    observe(run, running(report(10)), START + timedelta(minutes=5))
    assert run.last_progress_at == START + timedelta(minutes=1)
    # A new note at the same count is: the program is alive between two items.
    observe(run, running(report(10, note="retrying")), START + timedelta(minutes=6))
    assert run.last_progress_at == START + timedelta(minutes=6)


def test_restarted_counter_starts_pace_and_milestones_over() -> None:
    run = make_run(done_count=60, last_milestone_percent=50, error_count=4, error_base_count=4)
    assert observe(run, running(report(0)), START) is None
    assert (run.done_count, run.base_count, run.last_milestone_percent) == (0, 0, 0)
    assert observe(run, running(report(30)), START) == "milestone"


def test_error_spike_needs_count_and_share() -> None:
    assert record_progress(make_run(), report(15, errors=19), START) is None
    assert record_progress(make_run(), report(200, 1000, errors=20), START) is None
    assert record_progress(make_run(), report(100, 1000, errors=20), START) == "error_spike"
    # Failures alone, with nothing done, are a spike too.
    assert record_progress(make_run(), report(0, errors=20), START) == "error_spike"


def test_old_errors_do_not_count_after_a_milestone() -> None:
    run = make_run()
    assert record_progress(run, report(250, 1000, errors=25), START) == "milestone"
    assert record_progress(run, report(300, 1000, errors=40), START) is None
    assert record_progress(run, report(320, 1000, errors=46), START) == "error_spike"


# --- how a run ends ---


def test_stall_and_total_limit_are_separate() -> None:
    run = make_run()
    observe(run, running(), START + timedelta(seconds=599))
    assert not run.outcome
    run = make_run()
    observe(run, running(), START + timedelta(seconds=600))
    assert (run.outcome, run.error_summary) == ("stalled", "Нет прогресса дольше 10 мин")

    # Steady progress never stalls, but the total limit still ends it.
    steady = make_run()
    for minute in range(5, 120, 5):
        observe(steady, running(report(minute, 1000)), START + timedelta(minutes=minute))
        assert steady.outcome is None
    observe(steady, running(report(121, 1000)), START + timedelta(hours=2))
    assert (steady.outcome, steady.error_summary) == ("failed", "Превышен предельный срок: 2 ч")


@pytest.mark.parametrize(
    ("seen", "outcome", "reason"),
    [
        (Observation("exited", 0), "completed", None),
        (Observation("exited", 3), "failed", "Программа завершилась с кодом 3"),
        (Observation("exited", 137, True), "failed", "Программе не хватило памяти"),
        (Observation("missing"), "failed", "Контейнер пропал с узла до окончания работы"),
    ],
)
def test_the_programs_own_end_wins_over_limits_missed_while_away(
    seen: Observation, outcome: str, reason: str | None
) -> None:
    run = make_run()
    assert observe(run, seen, START + timedelta(days=3)) is None
    assert (run.outcome, run.error_summary) == (outcome, reason)


def test_progress_found_after_an_outage_is_not_a_stall() -> None:
    run = make_run()
    observe(run, running(report(40)), START + timedelta(hours=1))
    assert run.outcome is None


def test_first_outcome_stands() -> None:
    run = make_run(outcome="cancelled")
    observe(run, Observation("exited", 0), START)
    assert run.outcome == "cancelled"


def test_only_an_ended_run_with_its_data_home_can_be_resumed() -> None:
    ready = {
        "state": "stalled",
        "checkpoint_path": "/data/outputs/c",
        "outputs_collected_at": START,
    }
    assert resumable(make_run(**ready))
    for change in (
        {"state": "running"},
        {"state": "completed"},
        {"checkpoint_path": None},
        {"outputs_collected_at": None},
    ):
        assert not resumable(make_run(**{**ready, **change}))


# --- poller ---


@pytest.mark.anyio
async def test_lane_survives_a_database_failure() -> None:
    def broken() -> Any:
        raise RuntimeError("database is away")

    poller = DetachedRunPoller(broken, AsyncMock(), owner="t")  # type: ignore[arg-type]
    assert await poller.process_one() is False
    await poller.aclose()


def test_log_tail_hides_secrets_and_is_bounded() -> None:
    poller = DetachedRunPoller(
        AsyncMock(), AsyncMock(), owner="t", redaction_patterns=(r"sk-[a-z]+",)
    )
    assert poller._redacted("start\nkey sk-abc\0\nend") == "start\n[скрыто]\nend"
    assert len(poller._redacted("x" * 9000)) == 1500


# --- Docker side ---


def _spec(run: DetachedRun, profile: Path, *mounts: SandboxMount) -> SandboxSpec:
    return SandboxSpec(
        image=IMAGE,
        uid=1000,
        gid=1000,
        seccomp_profile=profile,
        seccomp_profile_sha256=hashlib.sha256(profile.read_bytes()).hexdigest(),
        working_directory=Path("/workspace"),
        mounts=mounts,
        cpu_count=1,
        memory_bytes=2**28,
        pids_limit=64,
        tmpfs_bytes=2**20,
        open_files_limit=256,
        output_bytes=1000,
        timeout_seconds=60,
        stop_grace_seconds=5,
        environment=run_environment(run, {}),
    )


def test_container_is_hardened_kept_and_offline(tmp_path: Path) -> None:
    run = make_run()
    profile = tmp_path / "seccomp.json"
    profile.write_text("{}")
    profile.chmod(0o600)
    code = SandboxMount(
        source=Path("/src"), target=Path("/workspace"), mode=MountMode.READ_ONLY, purpose="code"
    )
    data = SandboxMount(
        source=tmp_path, target=Path("/data/outputs"), mode=MountMode.READ_WRITE, purpose="o"
    )
    argv = create_arguments(run, _spec(run, profile, code, data), {0: ("vol", None)})
    text = " ".join(argv)
    assert argv[:3] == ("create", "--name", run.container_name)
    assert argv[-4:] == (IMAGE, "python", "job.py", "--all")
    for option in (
        "--network none",
        "--read-only",
        "--cap-drop ALL",
        "no-new-privileges:true",
        f"--memory {2**28}",
        "--pids-limit 64",
        "--log-opt max-size=10m",
        f"--label vuzol.detached_run_id={run.id}",
        f"VUZOL_PROGRESS_FILE={run.progress_path}",
    ):
        assert option in text
    assert "--rm" not in argv
    assert "type=volume,src=vol,dst=/workspace" in text
    assert f"type=bind,src={tmp_path},dst=/data/outputs" in text


def test_checkpoint_is_passed_only_to_a_continuation() -> None:
    first = make_run(checkpoint_path="/data/outputs/ck")
    assert "VUZOL_CHECKPOINT" not in run_environment(first, {})
    again = make_run(checkpoint_path="/data/outputs/ck", resumed_from_id=uuid.uuid4())
    assert run_environment(again, {})["VUZOL_CHECKPOINT"] == "/data/outputs/ck"
    # Dependencies may not redirect where progress is read from.
    assert run_environment(again, {"VUZOL_PROGRESS_FILE": "/x"})["VUZOL_PROGRESS_FILE"] == (
        again.progress_path
    )


class FakeDocker:
    """Answers the docker commands DetachedContainers issues for one container."""

    def __init__(self, run: DetachedRun) -> None:
        self.run = run
        self.state: dict[str, Any] | None = None
        self.labels = run_labels(run)
        self.fail: set[str] = set()
        self.calls: list[tuple[str, ...]] = []

    async def __call__(self, _socket: Path, *args: str, **_kwargs: Any) -> str:
        self.calls.append(args)
        if args[0] in self.fail:
            raise SandboxError(f"failed: {args[0]}")
        if args[0] == "ps":
            return "c0ffee\n" if self.state is not None else ""
        if args[:2] == ("container", "inspect"):
            return json.dumps(
                [{"Id": "c0ffee", "State": self.state, "Config": {"Labels": self.labels}}]
            )
        if args[0] == "start":
            assert self.state is not None
            self.state["Status"] = "running"
        if args[0] == "rm":
            self.state = None
        return ""

    def named(self, name: str) -> list[tuple[str, ...]]:
        return [call for call in self.calls if call[0] == name]


@pytest.fixture
def docker(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> tuple[Any, FakeDocker]:
    run = make_run(container_id=None)
    fake = FakeDocker(run)
    monkeypatch.setattr(detached_containers, "_docker", fake)
    monkeypatch.setattr("vuzol.execution.node._docker", fake)
    monkeypatch.setattr(
        RootlessDockerRuntime,
        "_copy_container_regular_file",
        AsyncMock(return_value=b'{"done": 7}'),
    )
    settings = SimpleNamespace(
        worktree_root=tmp_path,
        execution=SimpleNamespace(
            rootless_docker_socket=tmp_path / "docker.sock",
            nodes=(),
            data_root=tmp_path / "data",
            sandbox_seccomp_profile=SECCOMP,
            sandbox_seccomp_profile_sha256="0" * 64,
            proxy_image=None,
            volume_helper_image=None,
        ),
    )
    registries = SimpleNamespace(
        projects=SimpleNamespace(
            get=lambda _id: SimpleNamespace(enabled=True, sandbox_profile="s", repository_path=REPO)
        ),
        sandboxes=SimpleNamespace(get=lambda _id: SimpleNamespace(enabled=True, image=IMAGE)),
    )
    return DetachedContainers(settings, registries, AsyncMock()), fake  # type: ignore[arg-type]


@pytest.mark.anyio
async def test_launch_adopts_the_container_a_killed_executor_left(docker: Any) -> None:
    containers, fake = docker
    fake.state = {"Status": "running", "ExitCode": 0}
    assert await containers.launch(fake.run) == "c0ffee"
    assert not fake.named("create") and not fake.named("start")
    fake.state = {"Status": "created", "ExitCode": 0}
    assert await containers.launch(fake.run) == "c0ffee"
    assert not fake.named("create") and len(fake.named("start")) == 1


@pytest.mark.anyio
async def test_unrunnable_command_and_missing_image_are_final(docker: Any) -> None:
    containers, fake = docker
    fake.state, fake.fail = {"Status": "created", "ExitCode": 127}, {"start"}
    with pytest.raises(LaunchRefused, match="python"):
        await containers.launch(fake.run)
    fake.state, fake.fail = None, {"image"}
    with pytest.raises(LaunchRefused, match="образа"):
        await containers.launch(fake.run)
    # An unreachable daemon is not: the launch is tried again.
    fake.fail = {"version"}
    with pytest.raises(SandboxError):
        await containers.launch(fake.run)


@pytest.mark.anyio
async def test_unreachable_node_is_not_a_missing_container(docker: Any) -> None:
    containers, fake = docker
    assert (await containers.observe(fake.run)).status == "missing"
    fake.fail = {"ps"}
    with pytest.raises(SandboxError):
        await containers.observe(fake.run)


@pytest.mark.anyio
async def test_observation_reads_state_and_progress(docker: Any) -> None:
    containers, fake = docker
    fake.state = {"Status": "running", "ExitCode": 0, "OOMKilled": False}
    seen = await containers.observe(fake.run)
    assert (seen.status, seen.exit_code, seen.progress.done) == ("running", None, 7)
    fake.state = {"Status": "exited", "ExitCode": 137, "OOMKilled": True}
    seen = await containers.observe(fake.run)
    assert (seen.status, seen.exit_code, seen.oom_killed) == ("exited", 137, True)


@pytest.mark.anyio
async def test_foreign_container_is_never_touched(docker: Any) -> None:
    containers, fake = docker
    fake.state, fake.labels = {"Status": "running"}, {"vuzol.managed": "true"}
    for call in (containers.stop, containers.cleanup, containers.launch):
        with pytest.raises(SandboxError, match="foreign"):
            await call(fake.run)
    assert not fake.named("stop") and not fake.named("rm")


@pytest.mark.anyio
async def test_stop_and_cleanup_can_be_repeated(docker: Any) -> None:
    containers, fake = docker
    fake.state = {"Status": "running", "ExitCode": 0}
    assert await containers.stop(fake.run) is True
    assert len(fake.named("stop")) == 1
    fake.state = {"Status": "exited", "ExitCode": 143}
    assert await containers.stop(fake.run) is True
    assert len(fake.named("stop")) == 1
    await containers.cleanup(fake.run)
    await containers.cleanup(fake.run)
    assert len(fake.named("rm")) == 1
    assert await containers.stop(fake.run) is False


# --- the run's LLM proxy ---


def batch_run(**changes: Any) -> DetachedRun:
    return make_run(
        **{
            "batch_profile": "pi-opencode-go-a",
            "max_requests": 10_000,
            "batch_requests": 0,
            "batch_input_tokens": 0,
            "batch_output_tokens": 0,
            "batch_unmetered": 0,
            **changes,
        }
    )


class BridgeDocker:
    """A daemon with containers, networks and volumes, as the bridge and the run use it."""

    def __init__(self) -> None:
        self.containers: dict[str, str] = {}
        self.networks: set[str] = set()
        self.volumes: set[str] = set()
        self.log = ""
        self.exits_at_start = False
        self.calls: list[tuple[str, ...]] = []

    async def __call__(self, _socket: Path, *args: str, **_kwargs: Any) -> str:
        self.calls.append(args)
        text = " ".join(args)
        match args[0]:
            case "ps":
                name = next(a for a in args if a.startswith("name=")).removeprefix("name=^/?")[:-1]
                if name not in self.containers:
                    return ""
                return self.containers[name] if "{{.State}}" in args else name
            case "create":
                self.containers[args[2]] = "created"
            case "start":
                self.containers[args[1]] = "exited" if self.exits_at_start else "running"
            case "stop":
                self.containers[args[-1]] = "exited"
            case "rm":
                del self.containers[args[-1]]
            case "exec" if self.containers[args[1]] != "running":
                raise SandboxError("failed: exec")
            case "logs":
                return self.log
            case "container":
                return json.dumps(
                    [
                        {
                            "Id": args[2],
                            "State": {"Status": self.containers[args[2]], "ExitCode": 0},
                            "Config": {"Labels": self.labels},
                        }
                    ]
                )
            case "network" if args[1] == "create":
                self.networks.add(args[-1])
            case "network" if args[1] == "ls":
                assert all(f"label={key}={value}" in text for key, value in self.labels.items())
                return "\n".join(self.networks)
            case "network" if args[1] == "rm":
                self.networks.remove(args[2])
            case "volume" if args[1] == "create":
                self.volumes.add(args[-1])
            case "volume" if args[1] == "ls":
                return "\n".join(self.volumes)
            case "volume" if args[1] == "rm":
                self.volumes.remove(args[-1])
        return ""

    labels: dict[str, str]


@pytest.fixture
def bridged(docker: Any, monkeypatch: pytest.MonkeyPatch) -> tuple[Any, BridgeDocker, DetachedRun]:
    containers, _single = docker
    run, fake = batch_run(container_id=None), BridgeDocker()
    fake.labels = run_labels(run)
    for module in ("detached_containers", "detached_bridge", "node"):
        monkeypatch.setattr(f"vuzol.execution.{module}._docker", fake)
    spec = BatchBridgeSpec(
        proxy_config={
            "upstream_api_key": "sk-real",  # pragma: allowlist secret
            "token": "ephemeral",
        },
        sandbox_env={"VUZOL_BATCH_API_KEY": "ephemeral"},  # pragma: allowlist secret
        allowed_hosts=("opencode.ai",),
    )
    monkeypatch.setattr(DetachedBridge, "_spec", lambda _self, _run: spec)
    monkeypatch.setattr(containers._bridge, "_image", "sha256:" + "b" * 64)
    return containers, fake, run


@pytest.mark.anyio
async def test_the_key_goes_to_the_proxy_and_only_there(bridged: Any, tmp_path: Path) -> None:
    containers, fake, run = bridged
    volumes = containers._volumes(run)
    written = AsyncMock()
    volumes.write = written
    spec = await containers._bridge.create(run, Path("/s"), volumes, IMAGE, run_labels(run))
    policy = written.await_args_list[0].args[2]
    assert b"sk-real" in policy and json.loads(policy)["targets"] == []
    assert "sk-real" not in str(fake.calls)

    name = proxy_name(run)
    assert fake.containers == {name: "running"} and fake.volumes == {f"{name}-policy"}
    inside, outside = f"{run.container_name}-internal", f"{run.container_name}-egress"
    creates = {call[-1]: call for call in fake.calls if call[:2] == ("network", "create")}
    assert "--internal" in creates[inside] and "--internal" not in creates[outside]
    assert ("network", "connect", "--alias", "vuzol-proxy", inside, name) in fake.calls
    proxy = " ".join(next(call for call in fake.calls if call[0] == "create"))
    assert f"--network {outside}" in proxy and "--restart" not in proxy
    assert "--read-only" in proxy and "--cap-drop ALL" in proxy

    # The program joins the internal network alone, with nothing but the ephemeral token.
    environment = run_environment(run, {}, spec.sandbox_env)
    profile = tmp_path / "seccomp.json"
    profile.write_text("{}")
    profile.chmod(0o600)
    sandbox = _spec(run, profile).model_copy(
        update={
            "network_disabled": False,
            "proxy_network": inside,
            "https_proxy_url": "http://vuzol-proxy:8888",
            "environment": environment,
        }
    )
    program = " ".join(create_arguments(run, sandbox, {}))
    assert f"--network {inside}" in program and outside not in program
    assert "VUZOL_BATCH_API_KEY=ephemeral" in program and "sk-real" not in program


@pytest.mark.anyio
async def test_a_restarted_executor_finds_the_proxy_and_the_end_removes_it(bridged: Any) -> None:
    containers, fake, run = bridged
    name = proxy_name(run)
    await containers._bridge.create(run, Path("/s"), AsyncMock(), IMAGE, run_labels(run))
    fake.volumes = {f"{name}-policy"}
    fake.containers[run.container_name] = "running"
    fake.log = (
        '{"vuzol_batch_usage":{"requests":7,"input_tokens":9,"output_tokens":3,"unmetered":1}}\n'
    )
    before = len(fake.calls)

    # Nothing about the proxy is in memory: another instance sees the same.
    containers._bridge = DetachedBridge(None, None, None)  # type: ignore[arg-type]
    assert await containers.launch(run) == run.container_name
    seen = await containers.observe(run)
    assert (seen.status, seen.batch) == ("running", BatchUsage(7, 9, 3, 1))
    assert not [call for call in fake.calls[before:] if call[0] in {"create", "start", "rm"}]

    assert await containers.stop(run) is True
    assert set(fake.containers.values()) == {"exited"}
    assert (await containers.observe(run)).batch == BatchUsage(7, 9, 3, 1)
    for _again in range(2):
        await containers.cleanup(run)
        assert (fake.containers, fake.networks, fake.volumes) == ({}, set(), set())


@pytest.mark.anyio
async def test_a_dead_proxy_ends_the_run(bridged: Any) -> None:
    containers, fake, run = bridged
    fake.containers = {run.container_name: "running", proxy_name(run): "exited"}
    seen = await containers.observe(run)
    assert observe(run, seen, START) is None
    assert run.outcome == "failed" and "Посредник модели" in (run.error_summary or "")
    # The program's own end is not blamed on the proxy.
    fake.containers[run.container_name] = "exited"
    assert (await containers.observe(run)).status == "exited"


@pytest.mark.anyio
async def test_a_run_given_up_on_leaves_no_key_behind(bridged: Any) -> None:
    containers, fake, run = bridged
    name = proxy_name(run)
    fake.containers = {run.container_name: "running", name: "running"}
    fake.volumes = {f"{name}-policy", f"{run.container_name}-outputs"}
    run.finished_at = START
    assert await containers.stop(run) is True
    assert fake.containers == {run.container_name: "exited"}
    assert fake.volumes == {f"{run.container_name}-outputs"}


@pytest.mark.anyio
async def test_a_proxy_that_refuses_its_policy_is_final(bridged: Any) -> None:
    containers, fake, run = bridged
    fake.exits_at_start = True
    with pytest.raises(LaunchRefused, match="обнови его образ"):
        await containers._bridge.create(run, Path("/s"), AsyncMock(), IMAGE, run_labels(run))
    containers._bridge._image = None
    with pytest.raises(LaunchRefused, match="посредник"):
        await containers._bridge.create(run, Path("/s"), AsyncMock(), IMAGE, run_labels(run))


def test_usage_totals_only_grow() -> None:
    assert parse_usage("") is None and parse_usage("Traceback\n") is None
    run = batch_run()
    for usage in (BatchUsage(9, 900, 90, 1), None, BatchUsage(2, 200, 20)):
        observe(run, Observation("running", batch=usage), START)
    assert (run.batch_requests, run.batch_input_tokens, run.batch_output_tokens) == (9, 900, 90)
    assert run.batch_unmetered == 1


def test_deployed_runner_does_not_wait_for_detached_runs() -> None:
    script = (REPO / "deploy/production/vuzol-deploy-runner.sh").read_text()
    pattern = script.split("grep -v -E '", 1)[1].split("'", 1)[0]
    names = [
        container_name(uuid.uuid4()),
        proxy_name(make_run()),
        "vuzol-browser",
        "vuzol-browser-2",
        "vuzol-step-1",
    ]
    left = subprocess.run(
        ["grep", "-v", "-E", pattern],
        input="\n".join(names),
        capture_output=True,
        text=True,
        check=True,
    )
    assert left.stdout.split() == ["vuzol-browser-2", "vuzol-step-1"]
