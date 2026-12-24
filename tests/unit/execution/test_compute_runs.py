"""External jobs in the detached-run lane: approval, cap, secrets and results."""
# ruff: noqa: RUF001

import logging
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from tests.fakes.huggingface import CONTROL_TOKEN, JOB_ID, JOB_TOKEN, FakeHub, published
from tests.unit.execution.test_detached_runs import make_run
from vuzol.config.settings import ComputeSettings
from vuzol.execution.compute_runs import HIDDEN, ComputeRuns, RoutedRuns
from vuzol.execution.compute_targets import ComputeTargetError
from vuzol.execution.detached_runs import (
    WAITING_NOTE,
    Collected,
    LaunchRefused,
    Observation,
    observe,
    resumable,
    run_view,
)
from vuzol.leadership.work_kind import run_delivered, run_observation
from vuzol.storage.models import DetachedRun

pytestmark = pytest.mark.anyio

NOW = datetime(2026, 12, 24, 12, tzinfo=UTC)
ENVIRONMENT = {"JOBS": CONTROL_TOKEN, "READ": JOB_TOKEN, "OTHER": "other-secret-value"}


def compute_settings(**changes: Any) -> ComputeSettings:
    return ComputeSettings(
        **{
            "hf_namespace": "me-org",
            "hf_bucket": "me-org/results",
            "hf_token_reference": "env:JOBS",
            "secrets": {"hf_token": "env:READ", "other": "env:OTHER"},
            "accept_unenforced_egress": True,
            **changes,
        }
    )


def make_job(**changes: Any) -> DetachedRun:
    """An approved a10g-small job at $0.016667 a minute, up to $1 or two hours."""
    spec = {
        "image": "python:3.12",
        "hardware_flavor": "a10g-small",
        "resources": {"cpu": 4, "memory_mb": 15360, "gpu_flavor": "a10g"},
        "egress_profile": "huggingface-read",
        "allowed_hosts": ["huggingface.co", "hf.co"],
        "secret_names": ["hf_token"],
        "reason": "Обучить стиль",
    }
    return make_run(
        **{
            "title": "Обучение LoRA",
            "node": "hf-jobs",
            "container_id": None,
            "code_commit": None,
            "compute_target": "hf-jobs",
            "compute_spec": {**spec, **changes.pop("spec", {})},
            "compute_rate_micro_usd": 16_667,
            "max_spend_usd": Decimal("1.00"),
            "approved_by_user_id": 42,
            "approved_at": NOW,
            "max_duration_seconds": 7200,
            "stall_timeout_seconds": 7200,
            "started_at": NOW,
            "last_progress_at": NOW,
            **changes,
        }
    )


def lane(hub: FakeHub, tmp_path: Path, **changes: Any) -> ComputeRuns:
    return ComputeRuns(
        compute_settings(**changes),
        data_root=tmp_path,
        secret_file_root=tmp_path,
        environment=ENVIRONMENT,
        adapter=hub.adapter(),
    )


async def launched(hub: FakeHub, tmp_path: Path, **changes: Any) -> tuple[ComputeRuns, DetachedRun]:
    runs, run = lane(hub, tmp_path), make_job(**changes)
    run.container_id = await runs.launch(run)
    return runs, run


# --- launch ---


async def test_launch_sends_only_the_approved_secret_and_the_paid_time(tmp_path: Path) -> None:
    hub = FakeHub()
    _, run = await launched(hub, tmp_path)
    (body,) = hub.submits
    assert run.container_id == JOB_ID
    assert body["secrets"] == {"HF_TOKEN": JOB_TOKEN}
    assert CONTROL_TOKEN not in str(body) and "other-secret-value" not in str(body)
    # $1 buys 59 whole minutes, less than the two hours asked for.
    assert body["timeoutSeconds"] == 59 * 60
    assert body["environment"]["VUZOL_RUN_ID"] == str(run.id)


async def test_the_shorter_limit_is_the_timeout_and_no_secret_is_the_default(
    tmp_path: Path,
) -> None:
    hub = FakeHub()
    await launched(hub, tmp_path, max_duration_seconds=600, spec={"secret_names": []})
    (body,) = hub.submits
    assert body["timeoutSeconds"] == 600 and body["secrets"] == {}


@pytest.mark.parametrize(
    ("changes", "settings", "words"),
    [
        ({"approved_at": None}, {}, "не одобрен"),
        ({"approved_by_user_id": 43}, {}, "не одобрен"),
        ({}, {"accept_unenforced_egress": False}, "без проверки сети"),
        ({}, {"allowed_hardware": ("t4-small",)}, "больше не разрешено"),
        ({"spec": {"hardware_flavor": "h200x8"}}, {}, "больше не разрешено"),
        ({"max_spend_usd": Decimal("0.01")}, {}, "меньше одной минуты"),
        ({"spec": {"secret_names": ["gone"]}}, {}, "секрет для запуска недоступен"),
        ({}, {"secrets": {"hf_token": "env:ABSENT"}}, "секрет для запуска недоступен"),
        ({"compute_target": "elsewhere"}, {}, "не настроен"),
        ({"compute_rate_micro_usd": 16_000}, {}, "выросла после одобрения"),
    ],
)
async def test_nothing_is_submitted_outside_the_approval(
    tmp_path: Path, changes: dict[str, Any], settings: dict[str, Any], words: str
) -> None:
    hub = FakeHub()
    with pytest.raises(LaunchRefused, match=words) as error:
        await lane(hub, tmp_path, **settings).launch(make_job(**changes))
    assert not hub.submits
    assert "ABSENT" not in str(error.value)


async def test_a_temporary_failure_is_retried_not_refused(tmp_path: Path) -> None:
    hub = FakeHub()
    hub.lose_submit_answer = True
    runs, run = lane(hub, tmp_path), make_job()
    with pytest.raises(ComputeTargetError):
        await runs.launch(run)
    assert await runs.launch(run) == JOB_ID and len(hub.submits) == 1


# --- spend cap ---


async def test_reaching_the_cap_ends_the_run_and_stops_billing(tmp_path: Path) -> None:
    hub = FakeHub()
    runs, run = await launched(hub, tmp_path)
    hub.set("RUNNING", running_minutes=30)
    assert observe(run, await runs.observe(run), NOW + timedelta(minutes=30)) is None
    assert not run.outcome
    assert run.spent_usd is not None and Decimal("0.50") <= run.spent_usd < Decimal("0.53")
    hub.set("RUNNING", running_minutes=59.5)
    observe(run, await runs.observe(run), NOW + timedelta(minutes=59))
    ended = (run.outcome, run.error_summary)
    assert ended == ("failed", "Достигнут предел расходов: $1.00")
    assert await runs.stop(run) is True
    assert hub.jobs[JOB_ID]["status"]["stage"] == "CANCELED"


async def test_the_targets_own_timeout_at_the_cap_is_named_as_the_cap(tmp_path: Path) -> None:
    hub = FakeHub()
    runs, run = await launched(hub, tmp_path)
    hub.set("ERROR", running_minutes=60, message="Job timeout")
    observe(run, await runs.observe(run), NOW + timedelta(minutes=61))
    assert run.error_summary == "Достигнут предел расходов: $1.00"


async def test_work_finished_at_the_cap_is_still_finished(tmp_path: Path) -> None:
    hub = FakeHub()
    runs, run = await launched(hub, tmp_path)
    hub.set("COMPLETED", running_minutes=60)
    observe(run, await runs.observe(run), NOW + timedelta(minutes=61))
    assert run.outcome == "completed"


async def test_waiting_for_hardware_costs_nothing_and_is_no_stall(tmp_path: Path) -> None:
    hub = FakeHub()
    runs, run = await launched(hub, tmp_path, stall_timeout_seconds=600)
    later = NOW + timedelta(hours=5)
    observe(run, await runs.observe(run), later)
    assert (run.outcome, run.started_at, run.progress_note) == (None, later, WAITING_NOTE)
    assert run.spent_usd == 0
    hub.set("RUNNING", running_minutes=0)
    observe(run, await runs.observe(run), later + timedelta(minutes=1))
    assert (run.outcome, run.progress_note) == (None, None)


async def test_spend_never_goes_down() -> None:
    run = make_job(spent_usd=Decimal("0.5"))
    observe(run, Observation("running", spent_usd=Decimal("0.1")), NOW)
    assert run.spent_usd == Decimal("0.5")


async def test_an_unconfirmed_cancel_is_repeated(tmp_path: Path) -> None:
    hub = FakeHub()
    runs, run = await launched(hub, tmp_path)
    hub.set("RUNNING", running_minutes=1)
    hub.cancel_works = False
    with pytest.raises(ComputeTargetError, match="ещё останавливается"):
        await runs.stop(run)
    hub.cancel_works = True
    assert await runs.stop(run) is True


async def test_a_job_whose_id_was_never_recorded_is_found_and_stopped(tmp_path: Path) -> None:
    hub = FakeHub()
    runs, run = await launched(hub, tmp_path)
    run.container_id = None
    assert await runs.stop(run) is True
    assert hub.jobs[JOB_ID]["status"]["stage"] == "CANCELED"
    assert await runs.stop(make_job()) is False


# --- secrets in what the job says ---


async def test_tokens_never_reach_progress_logs_errors_or_views(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG)
    hub = FakeHub()
    runs, run = await launched(hub, tmp_path)
    foreign = "hf_" + "Z" * 30
    hub.log = [
        f"using {JOB_TOKEN}",
        f"control {CONTROL_TOKEN} foreign {foreign}",
        f'VUZOL_PROGRESS {{"done": 5, "total": 10, "note": "token {JOB_TOKEN}"}}',
    ]
    hub.set("ERROR", running_minutes=2, message=f"exit 1 with {JOB_TOKEN}")
    seen = await runs.observe(run)
    observe(run, seen, NOW + timedelta(minutes=2))
    tail = await runs.log_tail(run)
    assert run.progress_note == f"token {HIDDEN}" and run.done_count == 5
    assert run.error_summary == f"Задание завершилось с ошибкой: exit 1 with {HIDDEN}"
    assert tail.count(HIDDEN) == 4
    columns = {c.key: getattr(run, c.key) for c in DetachedRun.__table__.columns}
    shown = " ".join((str(seen), tail, str(run_view(run, NOW)), str(columns), caplog.text))
    for token in (JOB_TOKEN, CONTROL_TOKEN, foreign):
        assert token not in shown


async def test_a_log_that_cannot_be_checked_is_dropped(tmp_path: Path) -> None:
    hub = FakeHub()
    runs, run = await launched(hub, tmp_path)
    hub.log = [f"plain {JOB_TOKEN}"]
    runs._environment = {"JOBS": CONTROL_TOKEN}
    assert await runs.log_tail(run) == ""


async def test_a_lost_log_does_not_hide_the_state(tmp_path: Path) -> None:
    import httpx

    hub = FakeHub()
    runs, run = await launched(hub, tmp_path)
    hub.set("RUNNING", running_minutes=1)
    hub.fail["/logs"] = httpx.Response(500)
    seen = await runs.observe(run)
    assert (seen.status, seen.progress) == ("running", None) and seen.spent_usd


# --- results ---


async def test_results_are_published_beside_the_projects_own_files(tmp_path: Path) -> None:
    hub = FakeHub()
    runs, run = await launched(hub, tmp_path)
    hub.set("COMPLETED", running_minutes=2)
    hub.deliver(**{"metrics__json": b'{"loss": 1}', "lora__safetensors": b"w" * 900})
    outputs = tmp_path / "demo" / "outputs"
    outputs.mkdir(parents=True)
    (outputs / "metrics.json").write_bytes(b"mine")
    folder = f"compute-{run.id.hex[:12]}"
    # A sandbox can write here: a planted link must be replaced, never followed.
    victim = tmp_path / "victim"
    victim.mkdir()
    (outputs / folder).symlink_to(victim)
    for _ in range(2):  # An ending cut short is repeated.
        collected = await runs.collect(run)
    assert list(victim.iterdir()) == []
    assert published(outputs) == {
        "metrics.json": b"mine",
        f"{folder}/metrics.json": b'{"loss": 1}',
        f"{folder}/lora.safetensors": b"w" * 900,
    }
    assert sorted(p.name for p in outputs.parent.iterdir()) == ["outputs"]
    record = collected.artifacts
    assert collected.problem is None and record is not None
    assert (record["directory"], record["total_files"]) == (f"/data/outputs/{folder}", 2)
    assert [f["path"] for f in record["files"]] == ["lora.safetensors", "metrics.json"]

    run.artifacts, run.state = record, "completed"
    run.finished_at = run.outputs_collected_at = NOW
    assert run_delivered(run)
    proof = run_observation(run)
    assert proof["files"][0]["path"] == f"{folder}/lora.safetensors"
    assert len(proof["files"][0]["sha256"]) == 64
    assert run_view(run, NOW)["artifacts"] == record


async def test_files_that_can_never_come_home_are_a_stated_problem(tmp_path: Path) -> None:
    hub = FakeHub()
    runs, run = await launched(hub, tmp_path)
    hub.set("COMPLETED")
    hub.deliver(big=b"x" * 20_000)
    collected = await runs.collect(run)
    assert collected.problem is not None and "больше допустимых" in collected.problem
    assert sorted(p.name for p in (tmp_path / "demo").iterdir()) == ["outputs"]


async def test_an_external_run_is_never_resumable() -> None:
    run = make_job(state="failed", checkpoint_path="/data/outputs/ck", outputs_collected_at=NOW)
    assert not resumable(run)


# --- routing ---


async def test_jobs_and_containers_go_to_their_own_side() -> None:
    docker, compute = AsyncMock(), AsyncMock()
    routed = RoutedRuns(docker, compute)
    await routed.launch(make_run())
    await routed.launch(make_job())
    docker.launch.assert_awaited_once()
    compute.launch.assert_awaited_once()


async def test_a_job_without_configuration_is_refused_and_ends_at_once() -> None:
    docker = AsyncMock()
    docker.collect.return_value = Collected()
    routed = RoutedRuns(docker, None)
    job = make_job()
    with pytest.raises(LaunchRefused, match="Hugging Face Jobs не настроен"):
        await routed.launch(job)
    assert await routed.stop(job) is False
    await routed.cleanup(job)
    # One that may be running is not forgotten.
    with pytest.raises(LaunchRefused):
        await routed.stop(make_job(container_id=JOB_ID, id=uuid.uuid4()))
    docker.stop.assert_not_awaited()
