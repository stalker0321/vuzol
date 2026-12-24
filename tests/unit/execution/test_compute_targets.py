"""The Hugging Face Jobs adapter against a mocked Hub."""

import hashlib
import json
import traceback
import uuid
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from tests.fakes.huggingface import CDN, CONTROL_TOKEN, JOB_ID, JOB_TOKEN, FakeHub, published
from vuzol.execution.compute_targets import (
    HF_HARDWARE,
    ComputeSpec,
    ComputeTargetError,
    ResourceProfile,
    affordable_seconds,
    estimated_spend,
)

pytestmark = pytest.mark.anyio

RUN = uuid.uuid4()


def spec(**changes: Any) -> ComputeSpec:
    return ComputeSpec(
        **{
            "run_id": RUN,
            "image": "python:3.12",
            "command": ("python", "-c", "print(1)"),
            "hardware": HF_HARDWARE["a10g-small"],
            "timeout_seconds": 5400,
            "environment": {"A": "b"},
            "secrets": {"HF_TOKEN": SecretStr(JOB_TOKEN)},
            **changes,
        }
    )


# --- money and machines ---


async def test_every_started_minute_is_counted() -> None:
    assert estimated_spend(10_000, 0) == 0
    assert estimated_spend(10_000, 1) == Decimal("0.01")
    assert estimated_spend(10_000, 60) == Decimal("0.01")
    assert estimated_spend(10_000, 61) == Decimal("0.02")
    assert affordable_seconds(Decimal("0.05"), 10_000) == 300
    assert affordable_seconds(Decimal("0.059"), 10_000) == 300
    assert affordable_seconds(Decimal("0.001"), 10_000) == 0
    for item in HF_HARDWARE.values():
        seconds = affordable_seconds(Decimal(5), item.micro_usd_per_minute)
        assert estimated_spend(item.micro_usd_per_minute, seconds) <= 5


async def test_resource_profile_is_a_minimum() -> None:
    machine = HF_HARDWARE["a10g-large"].resources
    assert (machine.cpu, machine.memory_mb, machine.gpu_flavor) == (12, 46 * 1024, "a10g")
    assert machine.covers(ResourceProfile())
    assert machine.covers(ResourceProfile(cpu=12, memory_mb=40_000, gpu_flavor="a10g"))
    assert not machine.covers(ResourceProfile(cpu=13))
    assert not machine.covers(ResourceProfile(memory_mb=48 * 1024))
    assert not machine.covers(ResourceProfile(gpu_flavor="a100"))
    assert not HF_HARDWARE["cpu-basic"].resources.covers(ResourceProfile(gpu_flavor="t4"))


# --- submit ---


async def test_submit_sends_one_bounded_labelled_job() -> None:
    hub = FakeHub()
    handle = await hub.adapter().submit(spec())
    assert handle.job_id == JOB_ID
    (body,) = hub.submits
    assert body == {
        "dockerImage": "python:3.12",
        "command": ["python", "-c", "print(1)"],
        "arguments": [],
        "environment": {"A": "b"},
        "secrets": {"HF_TOKEN": JOB_TOKEN},
        "flavor": "a10g-small",
        "timeoutSeconds": 5400,
        "schedulingTimeoutSeconds": 21600,
        "attempts": 1,
        "labels": {"vuzol_run": RUN.hex},
        "volumes": [
            {
                "type": "bucket",
                "source": "me-org/results",
                "path": f"vuzol/{RUN.hex}",
                "mountPath": "/data/outputs",
                "readOnly": False,
            }
        ],
    }


async def test_repeated_submit_finds_the_job_whose_answer_was_lost() -> None:
    hub = FakeHub()
    hub.lose_submit_answer = True
    adapter = hub.adapter()
    with pytest.raises(ComputeTargetError) as lost:
        await adapter.submit(spec())
    assert not lost.value.permanent
    assert (await adapter.submit(spec())).job_id == JOB_ID
    assert len(hub.submits) == 1
    assert await adapter.find(uuid.uuid4()) is None


async def test_dearer_or_missing_hardware_is_not_submitted() -> None:
    hub = FakeHub()
    hub.price_factor = 1.1
    with pytest.raises(ComputeTargetError, match="цена a10g-small выросла") as error:
        await hub.adapter().submit(spec())
    assert error.value.permanent and not hub.submits
    hub.price_factor = 0.5
    await hub.adapter().submit(spec())

    other = FakeHub()
    other.fail["/hardware"] = httpx.Response(200, json=[])
    with pytest.raises(ComputeTargetError, match="не предлагается"):
        await other.adapter().submit(spec())
    assert not other.submits


@pytest.mark.parametrize(
    ("code", "permanent", "words"),
    [
        (400, True, "отклонил параметры задания: bad [скрыто] and [скрыто]"),
        (401, True, "не принял токен"),
        (402, True, "не хватает средств"),
        (403, True, "не хватает прав"),
        (429, False, "временно не отвечает"),
        (503, False, "временно не отвечает"),
    ],
)
async def test_refusals_are_classified_and_never_quote_a_secret(
    code: int, permanent: bool, words: str
) -> None:
    hub = FakeHub()
    adapter = hub.adapter()
    answer = httpx.Response(code, json={"error": f"bad {JOB_TOKEN} and {CONTROL_TOKEN}"})
    real = hub.handle

    def refuse_post(request: httpx.Request) -> httpx.Response:
        return answer if request.method == "POST" else real(request)

    adapter._transport = httpx.MockTransport(refuse_post)
    with pytest.raises(ComputeTargetError) as error:
        await adapter.submit(spec())
    assert error.value.permanent is permanent and words in str(error.value)
    shown = "".join(traceback.format_exception(error.value)) + repr(spec())
    assert JOB_TOKEN not in shown and CONTROL_TOKEN not in shown


async def test_transport_errors_are_temporary_and_lose_their_chain() -> None:
    hub = FakeHub()
    hub.fail["/api/jobs"] = httpx.ConnectError(f"boom {CONTROL_TOKEN}")
    with pytest.raises(ComputeTargetError, match="нет связи") as error:
        await hub.adapter().status(JOB_ID)
    assert not error.value.permanent
    assert CONTROL_TOKEN not in "".join(traceback.format_exception(error.value))


@pytest.mark.parametrize("body", ["not json", "[]", '{"status": 1}', '{"status": {}}'])
async def test_malformed_answers_are_errors_not_states(body: str) -> None:
    hub = FakeHub()
    hub.fail["/api/jobs"] = httpx.Response(200, text=body)
    with pytest.raises(ComputeTargetError, match="непонятный ответ"):
        await hub.adapter().status(JOB_ID)


# --- status, logs, cancel ---


@pytest.mark.parametrize(
    ("stage", "state"),
    [
        ("SCHEDULING", "waiting"),
        ("RUNNING", "running"),
        ("SOMETHING_NEW", "running"),
        ("COMPLETED", "completed"),
        ("ERROR", "failed"),
        ("CANCELED", "cancelled"),
        ("DELETED", "cancelled"),
    ],
)
async def test_status_maps_every_stage(stage: str, state: str) -> None:
    hub = FakeHub()
    adapter = hub.adapter()
    await adapter.submit(spec())
    hub.set(stage, running_minutes=3, message="note")
    status = await adapter.status(JOB_ID)
    assert (status.state, status.message) == (state, "note")
    assert 180 <= status.running_seconds <= 182


async def test_running_time_does_not_trust_a_lagging_counter() -> None:
    hub = FakeHub()
    adapter = hub.adapter()
    await adapter.submit(spec())
    assert (await adapter.status(JOB_ID)).running_seconds == 0
    hub.set("RUNNING", running_minutes=10)
    hub.jobs[JOB_ID]["durations"] = {"runningSecs": 5}
    assert (await adapter.status(JOB_ID)).running_seconds >= 600


async def test_unknown_job_and_unsafe_id() -> None:
    hub = FakeHub()
    assert (await hub.adapter().status(JOB_ID)).state == "missing"
    assert await hub.adapter().logs(JOB_ID) == ""
    with pytest.raises(ComputeTargetError):
        await hub.adapter().status("../../whoami-v2")
    assert len(hub.requests) == 2


async def test_logs_are_the_last_lines_of_the_stream() -> None:
    hub = FakeHub()
    adapter = hub.adapter()
    await adapter.submit(spec())
    hub.log = ["===== Job started at 10:00 =====", "one", "two\n", "three"]
    assert await adapter.logs(JOB_ID, tail_lines=2) == "two\nthree"
    assert hub.requests[-1].url.params["tail"] == "2"


async def test_an_open_silent_log_stream_ends_the_read() -> None:
    class Open(httpx.AsyncByteStream):
        async def __aiter__(self) -> Any:
            yield b'data: {"data": "last words"}\n\ndata: {"da'
            raise httpx.ReadTimeout("idle")

    hub = FakeHub()
    adapter = hub.adapter()
    hub.fail["/logs"] = httpx.Response(200, stream=Open())
    assert await adapter.logs(JOB_ID) == "last words"


async def test_cancel_can_be_repeated() -> None:
    hub = FakeHub()
    adapter = hub.adapter()
    await adapter.submit(spec())
    await adapter.cancel(JOB_ID)
    assert (await adapter.status(JOB_ID)).state == "cancelled"
    await adapter.cancel(JOB_ID)
    hub.jobs.clear()
    await adapter.cancel(JOB_ID)


async def test_a_refused_cancel_of_a_running_job_is_an_error() -> None:
    hub = FakeHub()
    adapter = hub.adapter()
    await adapter.submit(spec())
    hub.fail["/cancel"] = httpx.Response(403, json={})
    with pytest.raises(ComputeTargetError, match="не хватает прав"):
        await adapter.cancel(JOB_ID)


# --- artifacts ---


async def ended(hub: FakeHub, **changes: Any) -> Any:
    adapter = hub.adapter(**changes)
    await adapter.submit(spec())
    hub.set("COMPLETED")
    return adapter


async def test_artifacts_come_home_hashed_without_the_token_leaving(tmp_path: Path) -> None:
    hub = FakeHub()
    adapter = await ended(hub)
    hub.deliver(**{"metrics__json": b"{}", "weights/lora__bin": b"w" * 500})
    hub.files["vuzol/" + "0" * 32 + "/other"] = b"another run"
    result = await adapter.fetch_artifacts(JOB_ID, tmp_path)
    assert published(tmp_path) == {"metrics.json": b"{}", "weights/lora.bin": b"w" * 500}
    assert {item.path: item.sha256 for item in result.files} == {
        "metrics.json": hashlib.sha256(b"{}").hexdigest(),
        "weights/lora.bin": hashlib.sha256(b"w" * 500).hexdigest(),
    }
    assert result.total_bytes == 502
    assert any(r.url.host == CDN for r in hub.requests)


async def test_a_redirect_to_an_unapproved_host_is_not_followed(tmp_path: Path) -> None:
    hub = FakeHub()
    adapter = await ended(hub)
    hub.deliver(a=b"x")
    hub.cdn = "evil.example"
    with pytest.raises(ComputeTargetError, match="неразрешённый адрес") as error:
        await adapter.fetch_artifacts(JOB_ID, tmp_path)
    assert error.value.permanent
    assert all(r.url.host == "huggingface.co" for r in hub.requests)


@pytest.mark.parametrize("name", ["../../escape", "a//b", "./a", "/etc/passwd"])
async def test_a_path_outside_the_folder_is_refused(tmp_path: Path, name: str) -> None:
    hub = FakeHub()
    adapter = await ended(hub)
    hub.deliver(**{name: b"x"})
    with pytest.raises(ComputeTargetError, match="недопустимый путь"):
        await adapter.fetch_artifacts(JOB_ID, tmp_path)
    assert published(tmp_path) == {}


async def test_limits_cover_size_and_short_files(tmp_path: Path) -> None:
    hub = FakeHub()
    adapter = await ended(hub, max_artifact_bytes=5)
    hub.deliver(big=b"123456")
    with pytest.raises(ComputeTargetError, match="больше допустимых") as error:
        await adapter.fetch_artifacts(JOB_ID, tmp_path)
    assert error.value.permanent
    folder = next(iter(hub.files)).rsplit("/", 1)[0]
    listing = [{"type": "file", "path": f"{folder}/big", "size": 5}]
    hub.fail["/tree/"] = httpx.Response(200, json=listing)
    with pytest.raises(ComputeTargetError, match="не целиком"):
        await adapter.fetch_artifacts(JOB_ID, tmp_path)


async def test_listing_follows_pages_only_on_the_hub(tmp_path: Path) -> None:
    hub = FakeHub()
    adapter = await ended(hub)
    link = '<https://evil.example/next>; rel="next"'
    hub.fail["/tree/"] = httpx.Response(200, json=[], headers={"link": link})
    with pytest.raises(ComputeTargetError, match="непонятный ответ"):
        await adapter.fetch_artifacts(JOB_ID, tmp_path)
    assert "evil.example" not in {r.url.host for r in hub.requests}


async def test_no_files_is_an_empty_result(tmp_path: Path) -> None:
    hub = FakeHub()
    adapter = await ended(hub)
    assert (await adapter.fetch_artifacts(JOB_ID, tmp_path)).files == ()
    hub.fail["/tree/"] = httpx.Response(404, content=json.dumps({"error": "no path"}).encode())
    assert (await adapter.fetch_artifacts(JOB_ID, tmp_path)).files == ()
