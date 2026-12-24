"""External, billed compute behind five bounded operations; Hugging Face Jobs is the target.

The API is the one the official client uses (``huggingface_hub`` ``run_job``, ``inspect_job``,
``fetch_job_logs``, ``cancel_job``, ``list_bucket_tree``). A job has no artifact endpoint of
its own: it writes to a private Storage Bucket folder mounted at ``/data/outputs``, so the
program needs no token to deliver its results.

Nothing here decides whether a job may run. ``vuzol.execution.compute_runs`` calls it only for
runs the owner approved.
"""
# ruff: noqa: RUF001

from __future__ import annotations

import asyncio
import hashlib
import json
import re
import shutil
import stat
import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO, Literal, Protocol
from urllib.parse import quote, urljoin

import httpx
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from vuzol.config.egress_profiles import egress_profile

HF_JOBS = "hf-jobs"
TARGET_TITLES = {HF_JOBS: "Hugging Face Jobs"}

MICRO = Decimal(1_000_000)
OUTPUTS_MOUNT = "/data/outputs"

HF_ENDPOINT = "https://huggingface.co"
_RUN_LABEL = "vuzol_run"
_STAGES = ("SCHEDULING", "RUNNING", "COMPLETED", "ERROR", "CANCELED", "DELETED")
# Waiting for hardware is free, but a job nobody expects any more must not start.
_SCHEDULING_TIMEOUT_SECONDS = 6 * 3600
_REQUEST_SECONDS = 30.0
_LOG_IDLE_SECONDS = 3.0
_LOG_SECONDS = 15.0
_LOG_BYTES = 1024 * 1024
_JSON_BYTES = 8 * 1024 * 1024
_DOWNLOAD_SECONDS = 3600.0
_CHUNK = 1024 * 1024
_MAX_FILES = 2_000
_MAX_PAGES = 50
_MAX_REDIRECTS = 5
_JOB_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")


# --- resources and money --------------------------------------------------------------------


class ResourceProfile(BaseModel):
    """What a machine has, or what a job needs at least."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    cpu: int = Field(default=1, ge=1, le=256)
    memory_mb: int = Field(default=1024, ge=128, le=4 * 1024 * 1024)
    gpu_flavor: str | None = Field(default=None, pattern=r"^[a-z0-9-]{1,30}$")

    def covers(self, need: ResourceProfile) -> bool:
        return (
            self.cpu >= need.cpu
            and self.memory_mb >= need.memory_mb
            and need.gpu_flavor in {None, self.gpu_flavor}
        )


@dataclass(frozen=True, slots=True)
class Hardware:
    name: str
    resources: ResourceProfile
    # Price per started minute. The live price is compared with it before every submit.
    micro_usd_per_minute: int
    gpu_memory_gb: int = 0

    @property
    def usd_per_hour(self) -> Decimal:
        return (self.micro_usd_per_minute * 60 / MICRO).quantize(Decimal("0.01"))


def _hardware(
    name: str, cpu: int, ram_gb: int, price: int, gpu: str | None = None, vram_gb: int = 0
) -> tuple[str, Hardware]:
    profile = ResourceProfile(cpu=cpu, memory_mb=ram_gb * 1024, gpu_flavor=gpu)
    return name, Hardware(name, profile, price, vram_gb)


# The allowlist. Values from GET /api/jobs/hardware on 2026-12-24; multi-GPU machines are left
# out on purpose.
HF_HARDWARE: dict[str, Hardware] = dict(
    (
        _hardware("cpu-basic", 2, 16, 167),
        _hardware("cpu-upgrade", 8, 32, 500),
        _hardware("t4-small", 4, 15, 6_667, "t4", 16),
        _hardware("t4-medium", 8, 30, 10_000, "t4", 16),
        _hardware("l4x1", 8, 30, 13_333, "l4", 24),
        _hardware("a10g-small", 4, 15, 16_667, "a10g", 24),
        _hardware("a10g-large", 12, 46, 25_000, "a10g", 24),
        _hardware("l40sx1", 8, 62, 30_000, "l40s", 48),
        _hardware("a100-large", 12, 142, 41_667, "a100", 80),
    )
)


def estimated_spend(micro_usd_per_minute: int, running_seconds: float) -> Decimal:
    """What the target has billed by now: every started minute counts in full."""
    minutes = -(-max(0, int(running_seconds)) // 60)
    return minutes * micro_usd_per_minute / MICRO


def affordable_seconds(max_spend_usd: Decimal, micro_usd_per_minute: int) -> int:
    return int(max_spend_usd * MICRO // micro_usd_per_minute) * 60


# --- contract -------------------------------------------------------------------------------


class ComputeTargetError(RuntimeError):
    """A failure in the target's own words, without credentials.

    ``permanent`` means that repeating the same call cannot help.
    """

    def __init__(self, message: str, *, permanent: bool = False) -> None:
        super().__init__(message)
        self.permanent = permanent


@dataclass(frozen=True, slots=True)
class ComputeSpec:
    run_id: uuid.UUID
    image: str
    command: tuple[str, ...]
    hardware: Hardware
    # The target itself ends the job then, even if Vuzol is down.
    timeout_seconds: int
    environment: Mapping[str, str] = field(default_factory=dict)
    # Environment variable name to value; only the submit request ever carries them.
    secrets: Mapping[str, SecretStr] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class ComputeJobHandle:
    job_id: str


@dataclass(frozen=True, slots=True)
class ComputeJobStatus:
    state: Literal["waiting", "running", "completed", "failed", "cancelled", "missing"]
    message: str | None = None
    running_seconds: int = 0

    @property
    def active(self) -> bool:
        return self.state in {"waiting", "running"}


@dataclass(frozen=True, slots=True)
class ComputeArtifact:
    path: str
    size: int
    sha256: str


@dataclass(frozen=True, slots=True)
class ComputeFetchResult:
    files: tuple[ComputeArtifact, ...]

    @property
    def total_bytes(self) -> int:
        return sum(item.size for item in self.files)


class ComputeTargetAdapter(Protocol):
    async def submit(self, spec: ComputeSpec) -> ComputeJobHandle:
        """Start the run's job, or return the one an interrupted submit already started."""
        ...

    async def status(self, job_id: str) -> ComputeJobStatus: ...

    async def logs(self, job_id: str, *, tail_lines: int = 100) -> str: ...

    async def cancel(self, job_id: str) -> None:
        """Ask the target to stop the job; an ended or unknown job is not an error."""
        ...

    async def fetch_artifacts(self, job_id: str, dest_dir: Path) -> ComputeFetchResult:
        """Download everything the job wrote into the existing, empty ``dest_dir``."""
        ...

    async def find(self, run_id: uuid.UUID) -> ComputeJobHandle | None:
        """The run's job when its id was never recorded: a billed job must not be lost."""
        ...


# --- Hugging Face Jobs ----------------------------------------------------------------------


class HuggingFaceJobsAdapter:
    def __init__(
        self,
        *,
        namespace: str,
        bucket: str,
        token: Callable[[], SecretStr],
        max_artifact_bytes: int,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._jobs = f"/api/jobs/{namespace}"
        self._bucket = bucket
        self._token = token
        self._max_artifact_bytes = max_artifact_bytes
        self._transport = transport
        # The adapter's own traffic; unlike the job's, it is checked on every hop.
        self._egress = egress_profile("huggingface-read")

    async def submit(self, spec: ComputeSpec) -> ComputeJobHandle:
        existing = await self.find(spec.run_id)
        if existing is not None:
            return existing
        await self._check_price(spec.hardware)
        body = {
            "dockerImage": spec.image,
            "command": list(spec.command),
            "arguments": [],
            "environment": dict(spec.environment),
            "secrets": {name: value.get_secret_value() for name, value in spec.secrets.items()},
            "flavor": spec.hardware.name,
            "timeoutSeconds": spec.timeout_seconds,
            "schedulingTimeoutSeconds": _SCHEDULING_TIMEOUT_SECONDS,
            # A repeated attempt would be billed again and get the whole timeout again.
            "attempts": 1,
            "labels": {_RUN_LABEL: spec.run_id.hex},
            "volumes": [
                {
                    "type": "bucket",
                    "source": self._bucket,
                    "path": self._folder(spec.run_id.hex),
                    "mountPath": OUTPUTS_MOUNT,
                    "readOnly": False,
                }
            ],
        }
        hidden = tuple(value.get_secret_value() for value in spec.secrets.values())
        return ComputeJobHandle(
            _job_id(await self._json("POST", self._jobs, body=body, hidden=hidden))
        )

    async def find(self, run_id: uuid.UUID) -> ComputeJobHandle | None:
        params = httpx.QueryParams(
            [("label", f"{_RUN_LABEL}={run_id.hex}"), *(("stage", s) for s in _STAGES)]
        )
        jobs = await self._json("GET", self._jobs, params=params)
        if not isinstance(jobs, list):
            raise _malformed()
        for job in jobs:
            if isinstance(job, dict) and _run_key(job) == run_id.hex:
                return ComputeJobHandle(_job_id(job))
        return None

    async def status(self, job_id: str) -> ComputeJobStatus:
        job = await self._job(job_id)
        if job is None:
            return ComputeJobStatus("missing")
        status = job.get("status")
        stage = status.get("stage") if isinstance(status, dict) else None
        if not isinstance(status, dict) or not isinstance(stage, str):
            raise _malformed()
        message = status.get("message")
        return ComputeJobStatus(
            # An unknown stage may be billed, so it counts as running.
            _STATES.get(stage, "running"),
            message=message[:300] if isinstance(message, str) and message else None,
            running_seconds=_running_seconds(job, datetime.now(UTC)),
        )

    async def logs(self, job_id: str, *, tail_lines: int = 100) -> str:
        """The last lines there are now. The stream stays open, so silence is its end."""
        kept = bytearray()
        try:
            async with (
                asyncio.timeout(_LOG_SECONDS),
                self._client(read_seconds=_LOG_IDLE_SECONDS) as client,
                client.stream(
                    "GET",
                    self._job_path(job_id) + "/logs",
                    params={"tail": tail_lines},
                    headers=self._authorization(),
                ) as response,
            ):
                if response.status_code == 404:
                    return ""
                if response.status_code != 200:
                    raise await self._refused(response)
                async for chunk in response.aiter_bytes():
                    kept += chunk
                    del kept[:-_LOG_BYTES]
        except (httpx.ReadTimeout, TimeoutError):
            pass
        except httpx.HTTPError:
            raise _unreachable() from None
        return "\n".join(_log_lines(bytes(kept))[-tail_lines:])

    async def cancel(self, job_id: str) -> None:
        try:
            await self._json("POST", self._job_path(job_id) + "/cancel")
        except ComputeTargetError as error:
            if not error.permanent or (await self.status(job_id)).active:
                raise

    async def fetch_artifacts(self, job_id: str, dest_dir: Path) -> ComputeFetchResult:
        job = await self._job(job_id)
        key = _run_key(job) if job is not None else None
        if key is None:
            raise ComputeTargetError(
                "задание больше не найдено на Hugging Face, его файлы остались в хранилище",
                permanent=True,
            )
        listed = await self._listing(self._folder(key))
        total = sum(size for _, _, size in listed)
        if total > self._max_artifact_bytes:
            limit = self._max_artifact_bytes // 1024**2
            raise ComputeTargetError(
                f"файлы задания больше допустимых {limit} МБ, они остались в хранилище",
                permanent=True,
            )
        if (await asyncio.to_thread(shutil.disk_usage, dest_dir)).free < total * 1.1:
            raise ComputeTargetError(
                "на диске не хватает места, файлы остались в хранилище", permanent=True
            )
        files = []
        try:
            async with (
                asyncio.timeout(_DOWNLOAD_SECONDS),
                self._client(read_seconds=_REQUEST_SECONDS) as client,
            ):
                for remote, local, size in listed:
                    digest = await self._download(client, remote, dest_dir / local, size)
                    files.append(ComputeArtifact(local.as_posix(), size, digest))
        except (httpx.HTTPError, TimeoutError):
            raise _unreachable() from None
        return ComputeFetchResult(tuple(files))

    # --- requests ---------------------------------------------------------------------------

    def _client(self, *, read_seconds: float) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=HF_ENDPOINT,
            timeout=httpx.Timeout(_REQUEST_SECONDS, connect=10.0, read=read_seconds),
            follow_redirects=False,
            transport=self._transport,
        )

    def _authorization(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token().get_secret_value()}"}

    def _job_path(self, job_id: str) -> str:
        if not _JOB_ID.fullmatch(job_id):
            raise ComputeTargetError("неверный номер задания", permanent=True)
        return f"{self._jobs}/{job_id}"

    @staticmethod
    def _folder(run_key: str) -> str:
        return f"vuzol/{run_key}"

    async def _job(self, job_id: str) -> dict[str, Any] | None:
        job = await self._json("GET", self._job_path(job_id), missing_ok=True)
        if job is not None and not isinstance(job, dict):
            raise _malformed()
        return job

    async def _json(
        self,
        method: str,
        url: str,
        *,
        params: httpx.QueryParams | None = None,
        body: dict[str, Any] | None = None,
        missing_ok: bool = False,
        hidden: tuple[str, ...] = (),
    ) -> object:
        async with self._opened(method, url, params=params, body=body) as response:
            if response.status_code == 404 and missing_ok:
                return None
            if not response.is_success:
                raise await self._refused(response, hidden)
            return _decoded(await _bounded(response))

    @asynccontextmanager
    async def _opened(
        self,
        method: str,
        url: str,
        *,
        params: httpx.QueryParams | None = None,
        body: dict[str, Any] | None = None,
    ) -> AsyncIterator[httpx.Response]:
        # Errors of httpx name the URL and never the headers or the body, but the chain is cut
        # anyway: it would end up in a log with everything the request held.
        try:
            async with (
                asyncio.timeout(_REQUEST_SECONDS),
                self._client(read_seconds=_REQUEST_SECONDS) as client,
                client.stream(
                    method, url, params=params, json=body, headers=self._authorization()
                ) as response,
            ):
                yield response
        except (httpx.HTTPError, TimeoutError):
            raise _unreachable() from None

    async def _refused(
        self, response: httpx.Response, hidden: tuple[str, ...] = ()
    ) -> ComputeTargetError:
        code = response.status_code
        if code in {408, 409, 429} or code >= 500:
            return ComputeTargetError(f"Hugging Face временно не отвечает (код {code})")
        text = _REFUSALS.get(code, f"Hugging Face отклонил запрос (код {code})")
        if code in {400, 422}:
            # What is wrong with the parameters helps the lead; it could quote the request.
            detail = _error_text(await _bounded(response))
            for value in (*hidden, self._token().get_secret_value()):
                detail = detail.replace(value, "[скрыто]")
            text = f"{text}: {detail[:200]}" if detail else text
        return ComputeTargetError(text, permanent=True)

    async def _check_price(self, hardware: Hardware) -> None:
        """The owner approved a cap at a known price; a dearer machine needs a new approval."""
        listed = await self._json("GET", "/api/jobs/hardware")
        for item in listed if isinstance(listed, list) else ():
            if isinstance(item, dict) and item.get("name") == hardware.name:
                price = item.get("unitCostMicroUSD")
                if (
                    item.get("unitLabel") == "minute"
                    and isinstance(price, int)
                    and price <= hardware.micro_usd_per_minute
                ):
                    return
                raise ComputeTargetError(
                    f"цена {hardware.name} выросла после одобрения", permanent=True
                )
        raise ComputeTargetError(f"{hardware.name} сейчас не предлагается", permanent=True)

    # --- artifacts --------------------------------------------------------------------------

    async def _listing(self, folder: str) -> list[tuple[str, PurePosixPath, int]]:
        """(path in the bucket, path below the folder, size) of the job's regular files."""
        url = f"/api/buckets/{self._bucket}/tree/{quote(folder, safe='')}?recursive=true"
        files: list[tuple[str, PurePosixPath, int]] = []
        for _ in range(_MAX_PAGES):
            async with self._opened("GET", url) as response:
                if response.status_code == 404:
                    return files
                if not response.is_success:
                    raise await self._refused(response)
                page = _decoded(await _bounded(response))
                following = response.links.get("next", {}).get("url")
            if not isinstance(page, list):
                raise _malformed()
            for item in page:
                if not isinstance(item, dict) or item.get("type") != "file":
                    continue
                mode = item.get("mode")
                if isinstance(mode, int) and stat.S_ISLNK(mode):
                    continue
                files.append(_listed_file(item, folder))
            if len(files) > _MAX_FILES:
                raise ComputeTargetError(
                    f"задание записало больше {_MAX_FILES} файлов, они остались в хранилище",
                    permanent=True,
                )
            if following is None:
                return files
            url = urljoin(HF_ENDPOINT, following)
            if not url.startswith(f"{HF_ENDPOINT}/"):
                raise _malformed()
        raise _malformed()

    async def _download(
        self, client: httpx.AsyncClient, remote: str, target: Path, size: int
    ) -> str:
        url = f"{HF_ENDPOINT}/buckets/{self._bucket}/resolve/{quote(remote, safe='')}"
        for _ in range(_MAX_REDIRECTS):
            if not self._egress.allows(url):
                raise ComputeTargetError(
                    "Hugging Face перенаправил загрузку на неразрешённый адрес", permanent=True
                )
            headers = {"Accept-Encoding": "identity"}
            if url.startswith(f"{HF_ENDPOINT}/"):
                # A storage host gets its signed URL and never the token.
                headers |= self._authorization()
            async with client.stream("GET", url, headers=headers) as response:
                if response.is_redirect:
                    url = urljoin(url, response.headers["location"])
                    continue
                if response.status_code != 200:
                    raise await self._refused(response)
                await asyncio.to_thread(target.parent.mkdir, parents=True, exist_ok=True)
                with target.open("xb") as handle:
                    return await _store(response, handle, size)
        raise ComputeTargetError("слишком много перенаправлений при загрузке", permanent=True)


_STATES: dict[str, Literal["waiting", "running", "completed", "failed", "cancelled", "missing"]] = {
    "SCHEDULING": "waiting",
    "RUNNING": "running",
    "COMPLETED": "completed",
    "ERROR": "failed",
    "CANCELED": "cancelled",
    "DELETED": "cancelled",
}
_REFUSALS = {
    400: "Hugging Face отклонил параметры задания",
    401: "Hugging Face не принял токен",
    402: "на счёте Hugging Face не хватает средств",
    403: "токену Hugging Face не хватает прав",
    422: "Hugging Face отклонил параметры задания",
}


def _unreachable() -> ComputeTargetError:
    return ComputeTargetError("нет связи с Hugging Face")


def _malformed() -> ComputeTargetError:
    return ComputeTargetError("Hugging Face прислал непонятный ответ")


async def _bounded(response: httpx.Response) -> bytes:
    body = bytearray()
    async for chunk in response.aiter_bytes():
        body += chunk
        if len(body) > _JSON_BYTES:
            raise _malformed()
    return bytes(body)


def _decoded(body: bytes) -> object:
    if not body.strip():
        return {}
    try:
        return json.loads(body)
    except (ValueError, RecursionError):
        raise _malformed() from None


def _error_text(body: bytes) -> str:
    try:
        data = json.loads(body)
    except (ValueError, RecursionError):
        return ""
    error = data.get("error") if isinstance(data, dict) else None
    return " ".join(error.split()) if isinstance(error, str) else ""


def _job_id(job: object) -> str:
    value = job.get("id") if isinstance(job, dict) else None
    if not isinstance(value, str) or not _JOB_ID.fullmatch(value):
        raise _malformed()
    return value


def _run_key(job: dict[str, Any]) -> str | None:
    labels = job.get("labels")
    value = labels.get(_RUN_LABEL) if isinstance(labels, dict) else None
    return value if isinstance(value, str) and re.fullmatch(r"[0-9a-f]{32}", value) else None


def _running_seconds(job: dict[str, Any], now: datetime) -> int:
    """The larger of the server's count and the wall clock: a cap may not lag behind."""
    durations = job.get("durations")
    counted = durations.get("runningSecs") if isinstance(durations, dict) else None
    started, finished = _moment(job.get("startedAt")), _moment(job.get("finishedAt"))
    elapsed = ((finished or now) - started).total_seconds() if started is not None else 0
    return max(0, int(elapsed), int(counted) if isinstance(counted, int | float) else 0)


def _moment(value: object) -> datetime | None:
    try:
        moment = datetime.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        return None
    return moment.replace(tzinfo=moment.tzinfo or UTC) if moment is not None else None


def _log_lines(raw: bytes) -> list[str]:
    lines = []
    for line in raw.decode("utf-8", "replace").splitlines():
        if not line.startswith("data: {"):
            continue
        try:
            text = json.loads(line.removeprefix("data: ")).get("data")
        except (ValueError, RecursionError):
            continue  # The first line may be cut, the last one half sent.
        if isinstance(text, str) and not text.startswith("===== Job started"):
            lines.append(text.rstrip("\n"))
    return lines


def _listed_file(item: dict[str, Any], folder: str) -> tuple[str, PurePosixPath, int]:
    path, size = item.get("path"), item.get("size")
    if not isinstance(path, str) or not isinstance(size, int) or size < 0:
        raise _malformed()
    below = path.removeprefix(f"{folder}/")
    parts = below.split("/")
    if below == path or "\0" in path or len(below) > 500 or {"", ".", ".."} & set(parts):
        raise ComputeTargetError("в файлах задания недопустимый путь", permanent=True)
    return path, PurePosixPath(below), size


async def _store(response: httpx.Response, handle: BinaryIO, size: int) -> str:
    digest, received = hashlib.sha256(), 0

    def write(chunk: bytes) -> None:
        digest.update(chunk)
        handle.write(chunk)

    async for chunk in response.aiter_bytes(_CHUNK):
        received += len(chunk)
        if received > size:
            break
        await asyncio.to_thread(write, chunk)
    if received != size:
        raise ComputeTargetError("файл задания пришёл не целиком")
    return digest.hexdigest()
