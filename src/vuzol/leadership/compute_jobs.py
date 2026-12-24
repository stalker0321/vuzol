"""External billed jobs the lead proposes; only the owner's button lets one start.

A proposal is a ``detached_runs`` row in state ``proposed``. After the approval it is an
ordinary detached run: the same poller, card, stop button and wakeups.
"""

from __future__ import annotations

import re
from decimal import Decimal
from typing import Any, Literal

from pydantic import Field, ValidationError, field_validator
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.config.egress_profiles import EGRESS_PROFILES, EgressProfileError, egress_profile
from vuzol.config.settings import ComputeSettings
from vuzol.discussion.domain import DomainError
from vuzol.execution.compute_runs import looks_like_token
from vuzol.execution.compute_targets import (
    HF_HARDWARE,
    HF_JOBS,
    Hardware,
    ResourceProfile,
    affordable_seconds,
)
from vuzol.execution.detached_runs import OPEN_STATES, enqueue_card, request_cancel
from vuzol.leadership.detached_runs import (
    MAX_DURATION_SECONDS,
    LaunchRequest,
    new_run,
    scoped_run,
)
from vuzol.leadership.persistence import ManagedGoal
from vuzol.storage.models import DetachedRun

# A cap that buys less only pays for pulling the image.
MIN_PAID_SECONDS = 120
_URL = re.compile(r"\b(?:https?|ftp|ssh|git)(?:\+[a-z]+)?://[^\s'\"<>|;,)\]}]+", re.IGNORECASE)


class ProposeComputeJobPayload(LaunchRequest):
    # Shown to the owner next to the facts below.
    reason: str = Field(min_length=1, max_length=500)
    target: Literal["hf-jobs"]
    # A public Docker image; Spaces have their own, wider rules and are not offered.
    image: str = Field(pattern=r"^[a-z0-9][A-Za-z0-9._/:@-]{0,254}$")
    hardware_flavor: str = Field(min_length=1, max_length=40)
    # What the job needs at least; the flavor is refused when it has less.
    resources: ResourceProfile | None = None
    egress_profile: str = Field(min_length=1, max_length=60)
    secret_names: list[str] = Field(max_length=8)
    max_spend_usd: float = Field(ge=0.01, le=1000)
    max_duration_seconds: int = Field(ge=MIN_PAID_SECONDS, le=MAX_DURATION_SECONDS)
    # Only for a program that prints progress; silence is normal for the others.
    stall_timeout_seconds: int | None = Field(default=None, ge=60, le=24 * 3600)

    @field_validator("image")
    @classmethod
    def no_space(cls, value: str) -> str:
        if value.startswith(("hf.co/", "huggingface.co/")):
            raise ValueError("a Space is not a Docker image")
        return value


async def propose_job(
    session: AsyncSession,
    goal: ManagedGoal,
    payload: dict[str, Any],
    *,
    settings: ComputeSettings | None,
) -> DetachedRun:
    """Store one proposal and ask the owner about it. Nothing runs from here."""
    if settings is None:
        raise DomainError("compute_not_configured")
    if not settings.accept_unenforced_egress:
        raise DomainError("compute_egress_unenforced")
    try:
        request = ProposeComputeJobPayload.model_validate(payload)
    except ValidationError as error:
        raise DomainError("compute_job_invalid") from error
    hardware = _hardware(settings, request)
    cap = Decimal(str(request.max_spend_usd)).quantize(Decimal("0.01"))
    if cap > settings.max_spend_usd:
        raise DomainError("compute_spend_cap_too_high")
    if affordable_seconds(cap, hardware.micro_usd_per_minute) < MIN_PAID_SECONDS:
        raise DomainError("compute_spend_cap_too_low")
    secret_names = sorted(set(request.secret_names))
    if not set(secret_names) <= settings.secrets.keys():
        raise DomainError("compute_secret_unknown")
    _check_text(request)
    run = new_run(
        goal,
        title=request.title,
        command=request.command,
        node=request.target,
        commit=None,
        stall_timeout_seconds=request.stall_timeout_seconds or request.max_duration_seconds,
        max_duration_seconds=request.max_duration_seconds,
    )
    run.state = "proposed"
    run.compute_target = HF_JOBS
    run.compute_rate_micro_usd = hardware.micro_usd_per_minute
    run.max_spend_usd = cap
    run.compute_spec = {
        "image": request.image,
        "hardware_flavor": hardware.name,
        "resources": hardware.resources.model_dump(),
        "egress_profile": request.egress_profile,
        # What the owner saw, even if the profile changes later.
        "allowed_hosts": list(egress_profile(request.egress_profile).hosts),
        "secret_names": secret_names,
        "reason": " ".join(request.reason.replace("\0", "").split()),
    }
    await _refuse_second_job(session, goal.project_id)
    try:
        async with session.begin_nested():
            session.add(run)
            await session.flush()
    except IntegrityError as error:
        raise DomainError("compute_job_pending") from error
    await enqueue_card(session, run)
    return run


async def cancel_job(
    session: AsyncSession, goal: ManagedGoal, payload: dict[str, Any], *, actor: str
) -> DetachedRun:
    """Withdraw a proposal or stop the running job."""
    run = await scoped_run(session, goal, payload)
    if run.compute_target is None:
        raise DomainError("detached_run_not_found")
    if run.state not in OPEN_STATES:
        raise DomainError("detached_run_finished")
    await request_cancel(session, run, actor=actor)
    return run


def compute_context(settings: ComputeSettings | None) -> dict[str, Any] | None:
    """What a lead may ask for; None when no job could be approved anyway."""
    if settings is None or not settings.accept_unenforced_egress:
        return None
    return {
        "target": HF_JOBS,
        "hardware": {
            name: {
                **item.resources.model_dump(exclude_none=True),
                **({"gpu_memory_gb": item.gpu_memory_gb} if item.gpu_memory_gb else {}),
                "usd_per_hour": str(item.usd_per_hour),
            }
            for name, item in HF_HARDWARE.items()
            if not settings.allowed_hardware or name in settings.allowed_hardware
        },
        "egress_profiles": {name: list(item.hosts) for name, item in EGRESS_PROFILES.items()},
        "secret_names": sorted(settings.secrets),
        "highest_max_spend_usd": str(settings.max_spend_usd),
    }


def _hardware(settings: ComputeSettings, request: ProposeComputeJobPayload) -> Hardware:
    hardware = HF_HARDWARE.get(request.hardware_flavor)
    if hardware is None or (
        settings.allowed_hardware and hardware.name not in settings.allowed_hardware
    ):
        raise DomainError("compute_hardware_unknown")
    if request.resources is not None and not hardware.resources.covers(request.resources):
        raise DomainError("compute_hardware_too_small")
    return hardware


def _check_text(request: ProposeComputeJobPayload) -> None:
    """The visible request names no other host and holds no credential."""
    try:
        profile = egress_profile(request.egress_profile)
    except EgressProfileError as error:
        raise DomainError("compute_egress_unknown") from error
    if any(
        not profile.allows(url.removeprefix("git+"))
        for part in request.command
        for url in _URL.findall(part)
    ):
        raise DomainError("compute_host_not_allowed")
    if any(
        looks_like_token(text)
        for text in (request.title, request.reason, request.image, *request.command)
    ):
        raise DomainError("compute_secret_in_request")


async def _refuse_second_job(session: AsyncSession, project_id: str) -> None:
    pending = await session.scalar(
        select(DetachedRun.id)
        .where(
            DetachedRun.project_id == project_id,
            DetachedRun.compute_target.is_not(None),
            DetachedRun.state.in_(OPEN_STATES),
        )
        .limit(1)
    )
    if pending is not None:
        raise DomainError("compute_job_pending")
