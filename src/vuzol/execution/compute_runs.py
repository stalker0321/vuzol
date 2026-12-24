"""External jobs in the detached-run lane: the poller drives them like containers.

What is special about them is checked here, immediately before money or a secret leaves:
the owner's approval, the approved price and cap, and the secrets of this one run.
"""
# ruff: noqa: RUF001

from __future__ import annotations

import asyncio
import re
import shutil
import tempfile
from collections.abc import Mapping
from dataclasses import replace
from pathlib import Path
from typing import Any

from pydantic import SecretStr

from vuzol.config.secrets import ScopedSecretResolver, SecretResolutionError
from vuzol.config.settings import ComputeSettings, Settings
from vuzol.execution.compute_targets import (
    HF_HARDWARE,
    HF_JOBS,
    TARGET_TITLES,
    ComputeFetchResult,
    ComputeJobStatus,
    ComputeSpec,
    ComputeTargetAdapter,
    ComputeTargetError,
    HuggingFaceJobsAdapter,
    affordable_seconds,
    estimated_spend,
)
from vuzol.execution.data_outputs import prepare_outputs_root
from vuzol.execution.detached_runs import (
    Collected,
    LaunchRefused,
    Observation,
    Progress,
    RunContainers,
    parse_progress,
)
from vuzol.storage.models import DetachedRun

# The job's files are out of the poller's reach until its end, so progress comes by the log.
PROGRESS_MARK = "VUZOL_PROGRESS "
HIDDEN = "[скрыто]"
_TOKEN_SHAPE = re.compile(r"hf_[A-Za-z0-9]{16,}")
_LISTED_FILES = 30
_CONTROL_SCOPE = "system:compute"


def looks_like_token(text: str) -> bool:
    return _TOKEN_SHAPE.search(text) is not None


def secret_variable(name: str) -> str:
    return name.upper()


class ComputeRuns:
    """``RunContainers`` for runs with a ``compute_target``."""

    def __init__(
        self,
        settings: ComputeSettings,
        *,
        data_root: Path,
        secret_file_root: Path,
        environment: Mapping[str, str] | None = None,
        adapter: ComputeTargetAdapter | None = None,
    ) -> None:
        self._settings = settings
        self._data_root = data_root
        self._secret_file_root = secret_file_root
        self._environment = environment
        self._adapter = adapter or HuggingFaceJobsAdapter(
            namespace=settings.hf_namespace,
            bucket=settings.hf_bucket,
            token=self._control_token,
            max_artifact_bytes=settings.max_artifact_bytes,
        )

    async def launch(self, run: DetachedRun) -> str:
        try:
            handle = await self._adapter.submit(self._approved_spec(run))
        except SecretResolutionError:
            # Its text may name a path on this server.
            raise LaunchRefused("секрет для запуска недоступен на сервере") from None
        except ComputeTargetError as error:
            if error.permanent:
                raise LaunchRefused(str(error)) from None
            raise
        return handle.job_id

    async def observe(self, run: DetachedRun) -> Observation:
        job_id = await self._job_id(run)
        if job_id is None:
            return Observation("missing", reason="Задание не найдено у исполнителя")
        status = await self._adapter.status(job_id)
        spent = estimated_spend(run.compute_rate_micro_usd or 0, status.running_seconds)
        if status.state == "waiting":
            return Observation("running", waiting=True, spent_usd=spent)
        progress = await self._progress(run, job_id)
        if status.state == "missing":
            return Observation("missing", progress=progress, reason="Задание пропало у исполнителя")
        if status.active:
            return Observation("running", progress=progress, spent_usd=spent)
        return Observation(
            "exited",
            exit_code=0 if status.state == "completed" else None,
            progress=progress,
            spent_usd=spent,
            reason=self._end_reason(run, status),
        )

    async def stop(self, run: DetachedRun) -> bool:
        try:
            job_id = await self._job_id(run)
        except ComputeTargetError as error:
            if error.permanent and run.container_id is None:
                # A bad token refused the launch and would refuse this lookup for hours. If a
                # job exists after all, its own timeout keeps it within the approved cap.
                return False
            raise
        if job_id is None:
            return False
        status = await self._adapter.status(job_id)
        if status.active:
            await self._adapter.cancel(job_id)
            status = await self._adapter.status(job_id)
            if status.active:
                # It is still billed: the poller asks again until the target confirms.
                raise ComputeTargetError("задание ещё останавливается")
        return status.state != "missing"

    async def log_tail(self, run: DetachedRun) -> str:
        job_id = await self._job_id(run)
        if job_id is None:
            return ""
        try:
            return self._clean(run, await self._adapter.logs(job_id, tail_lines=15))
        except ComputeTargetError:
            return ""

    async def collect(self, run: DetachedRun) -> Collected:
        job_id = await self._job_id(run)
        if job_id is None:
            return Collected("Файлов задания нет: оно не найдено у исполнителя")
        outputs = await asyncio.to_thread(prepare_outputs_root, self._data_root, run.project_id)
        # Beside the outputs, not in them: sandboxes write there and could plant a link.
        staging = Path(
            await asyncio.to_thread(tempfile.mkdtemp, prefix=".compute-", dir=outputs.parent)
        )
        try:
            result = await self._adapter.fetch_artifacts(job_id, staging)
            name = f"compute-{run.id.hex[:12]}"
            if result.files:
                await asyncio.to_thread(_publish, staging, outputs / name)
        except ComputeTargetError as error:
            if not error.permanent:
                raise
            return Collected(f"Файлы не получены: {error}")
        finally:
            await asyncio.to_thread(shutil.rmtree, staging, ignore_errors=True)
        return Collected(artifacts=artifacts_record(f"/data/outputs/{name}", result))

    async def cleanup(self, run: DetachedRun) -> None:
        """The job keeps nothing billed; its bucket folder stays as the owner's copy."""

    # --- the approved request ---------------------------------------------------------------

    def _approved_spec(self, run: DetachedRun) -> ComputeSpec:
        if run.approved_at is None or run.approved_by_user_id != run.owner_user_id:
            raise LaunchRefused("запуск не одобрен владельцем")
        spec = run.compute_spec or {}
        if (
            run.compute_target != HF_JOBS
            or run.max_spend_usd is None
            or run.compute_rate_micro_usd is None
        ):
            raise LaunchRefused("исполнитель не настроен")
        if not self._settings.accept_unenforced_egress:
            raise LaunchRefused("запуск без проверки сети у исполнителя не разрешён")
        hardware = HF_HARDWARE.get(str(spec.get("hardware_flavor")))
        allowed = self._settings.allowed_hardware
        if hardware is None or (allowed and hardware.name not in allowed):
            raise LaunchRefused("это железо больше не разрешено")
        timeout = min(
            run.max_duration_seconds,
            affordable_seconds(run.max_spend_usd, run.compute_rate_micro_usd),
        )
        if timeout <= 0:
            raise LaunchRefused("предел расходов меньше одной минуты работы")
        return ComputeSpec(
            run_id=run.id,
            image=str(spec["image"]),
            command=tuple(run.command),
            # The target compares its live price with the approved one.
            hardware=replace(hardware, micro_usd_per_minute=run.compute_rate_micro_usd),
            timeout_seconds=timeout,
            environment={"VUZOL_RUN_ID": str(run.id), "PYTHONUNBUFFERED": "1"},
            secrets={
                secret_variable(name): value for name, value in self._run_secrets(run).items()
            },
        )

    def _run_secrets(self, run: DetachedRun) -> dict[str, SecretStr]:
        """Only the names this run was approved with, readable only in this run's scope."""
        names = (run.compute_spec or {}).get("secret_names") or []
        if not names:
            return {}
        scope = f"compute-run:{run.id}"
        references = {name: self._settings.secrets.get(name) for name in names}
        if run.approved_at is None or None in references.values():
            raise SecretResolutionError("secret is not available to this run")
        resolver = self._resolver(
            {reference: frozenset({scope}) for reference in references.values() if reference}
        )
        return {
            name: resolver.get(reference, scope)
            for name, reference in references.items()
            if reference
        }

    def _control_token(self) -> SecretStr:
        reference = self._settings.hf_token_reference
        try:
            return self._resolver({reference: frozenset({_CONTROL_SCOPE})}).get(
                reference, _CONTROL_SCOPE
            )
        except SecretResolutionError:
            raise ComputeTargetError(
                "токен Hugging Face недоступен на сервере", permanent=True
            ) from None

    def _resolver(self, policy: Mapping[str, frozenset[str]]) -> ScopedSecretResolver:
        return ScopedSecretResolver(
            access_policy=policy,
            secret_file_root=self._secret_file_root,
            environment=self._environment,
        )

    # --- what the job says ------------------------------------------------------------------

    async def _job_id(self, run: DetachedRun) -> str | None:
        """The recorded id, or the job of a launch whose answer never arrived."""
        if run.container_id is not None:
            return run.container_id
        handle = await self._adapter.find(run.id)
        return handle.job_id if handle is not None else None

    async def _progress(self, run: DetachedRun, job_id: str) -> Progress | None:
        try:
            log = self._clean(run, await self._adapter.logs(job_id, tail_lines=200))
        except ComputeTargetError:
            # State and cost decide about the job; a missing log must not hide them.
            return None
        marks = [line for line in log.splitlines() if line.startswith(PROGRESS_MARK)]
        if not marks:
            return None
        progress = parse_progress(marks[-1].removeprefix(PROGRESS_MARK).encode())
        # A path inside the job means nothing here, and an external job cannot be resumed.
        return replace(progress, checkpoint=None) if progress is not None else None

    def _end_reason(self, run: DetachedRun, status: ComputeJobStatus) -> str | None:
        if status.state == "completed":
            return None
        reason = (
            "Задание остановлено на стороне исполнителя"
            if status.state == "cancelled"
            else "Задание завершилось с ошибкой"
        )
        message = " ".join(self._clean(run, status.message or "").split())
        return f"{reason}: {message}" if message else reason

    def _clean(self, run: DetachedRun, text: str) -> str:
        """Without this run's secrets. Text that cannot be checked is dropped, not shown."""
        if not text:
            return ""
        try:
            values = [*self._run_secrets(run).values(), self._control_token()]
        except (SecretResolutionError, ComputeTargetError):
            return ""
        # The longest first: one secret may contain another.
        for value in sorted((v.get_secret_value() for v in values), key=len, reverse=True):
            text = text.replace(value, HIDDEN)
        return _TOKEN_SHAPE.sub(HIDDEN, text)


class RoutedRuns:
    """Containers for the project's own runs, an external target for approved jobs."""

    def __init__(self, containers: RunContainers, compute: RunContainers | None) -> None:
        self._containers = containers
        self._compute = compute

    def _lane(self, run: DetachedRun) -> RunContainers:
        if run.compute_target is None:
            return self._containers
        if self._compute is None:
            raise LaunchRefused(
                f"{TARGET_TITLES.get(run.compute_target, run.compute_target)} не настроен"
            )
        return self._compute

    async def launch(self, run: DetachedRun) -> str:
        return await self._lane(run).launch(run)

    async def observe(self, run: DetachedRun) -> Observation:
        return await self._lane(run).observe(run)

    async def stop(self, run: DetachedRun) -> bool:
        if self._compute is None and run.compute_target is not None and run.container_id is None:
            return False  # Refused before anything was started.
        return await self._lane(run).stop(run)

    async def log_tail(self, run: DetachedRun) -> str:
        return await self._lane(run).log_tail(run)

    async def collect(self, run: DetachedRun) -> Collected:
        return await self._lane(run).collect(run)

    async def cleanup(self, run: DetachedRun) -> None:
        if self._compute is not None or run.compute_target is None:
            await self._lane(run).cleanup(run)


def build_run_lane(settings: Settings, containers: RunContainers) -> RoutedRuns:
    compute = settings.execution.compute
    return RoutedRuns(
        containers,
        ComputeRuns(
            compute,
            data_root=settings.execution.data_root,
            secret_file_root=settings.secret_file_root,
        )
        if compute is not None
        else None,
    )


def artifacts_record(directory: str, result: ComputeFetchResult) -> dict[str, Any]:
    """The largest files first: among them are the weights the work was about."""
    listed = sorted(result.files, key=lambda item: (-item.size, item.path))[:_LISTED_FILES]
    return {
        "directory": directory,
        "total_files": len(result.files),
        "total_bytes": result.total_bytes,
        "files": [{"path": item.path, "size": item.size, "sha256": item.sha256} for item in listed],
    }


def _publish(staging: Path, target: Path) -> None:
    """Swap the complete tree in; a repeated ending replaces what the first one left."""
    for path in staging.rglob("*"):
        path.chmod(0o755 if path.is_dir() else 0o644)
    staging.chmod(0o777)
    if target.is_symlink() or target.is_file():
        target.unlink()
    elif target.exists():
        shutil.rmtree(target)
    staging.rename(target)
