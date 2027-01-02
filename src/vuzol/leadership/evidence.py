"""Goal completion reads checker verdicts. It never writes PASS and never waives."""

from __future__ import annotations

import hashlib
import io
import json
import re
import uuid
import zipfile
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.execution.data_outputs import fit_receipt, step_receipt
from vuzol.leadership.persistence import GoalDelegation, ManagedGoal, ManagedGoalEvidence
from vuzol.leadership.rules import delegation_is_expired
from vuzol.leadership.work_kind import applied_observations, delivered_runs, run_observation
from vuzol.storage.models import (
    MaterializationLink,
    Run,
    Step,
    Task,
    ValidationResult,
    WorkPackage,
    Worktree,
)
from vuzol.storage.types import (
    IdempotencyClass,
    StepStatus,
    TaskStatus,
    WorkPackageStatus,
    WorktreeDeliveryState,
)

GOAL_HEAD_CHECKER = "goal_review_v2"
PENDING_CHECKER = "goal_snapshot_v2"
_INACTIVE_GOAL = frozenset({"paused", "cancelled", "completed"})


@dataclass(frozen=True, slots=True)
class CompletionAssessment:
    satisfied: bool
    covered: tuple[str, ...]
    missing: tuple[str, ...]


# The whole tree may be this big, but the reviewer only ever sees a bounded selection:
# live `pharos` (~240 KB of source) used to fail the whole snapshot at a 120 KB limit.
ARCHIVE_MAX_BYTES = 1_000_000
FILE_CHARS = 12_000
FILES_BUDGET = 20_000
CHANGES_PROMPT_CHARS = 8_000
OUTPUTS_PROMPT_CHARS = 6_000
_SHOWN_WORK = 3
OMITTED_KEY = "(omitted files)"
BINARY_PLACEHOLDER = "[binary]"
_OMITTED_LISTED = 100
_MIN_USEFUL_CHARS = 200
_DIFF_PATH = re.compile(r"^diff --git a/.+? b/(.+)$", re.MULTILINE)


def clip_text(text: str, limit: int) -> str:
    """At most `limit` characters; a clipped text says so and clipping it again is a no-op."""
    if len(text) <= limit:
        return text
    marker = f"\n[... clipped, {len(text)} characters in total]\n"
    return text[: max(limit - len(marker), 0)] + marker


def changed_paths(changes: str | None) -> frozenset[str]:
    return frozenset(_DIFF_PATH.findall(changes or ""))


def omitted_paths(shown: Mapping[str, str]) -> frozenset[str]:
    """The files a selection names as left out; its header and "... and N more" are not paths."""
    listed = shown.get(OMITTED_KEY, "").splitlines()[1:]
    return frozenset(line for line in listed if not line.startswith("... and "))


def _review_tier(path: str, preferred: frozenset[str]) -> int:
    lowered = path.lower()
    if path in preferred:
        return 0
    if lowered.startswith(("src/", "prompts/", "config/")) or lowered.startswith("readme"):
        return 1
    return 2 if lowered.startswith("tests/") else 3


def select_review_files(
    files: Mapping[str, str],
    *,
    preferred: Collection[str] = (),
    file_chars: int = FILE_CHARS,
    budget: int = FILES_BUDGET,
) -> dict[str, str]:
    """Keep the files that matter within a character budget; name the ones left out.

    Changed files come first, then src/, prompts/, config/ and the README, then tests/.
    Selecting from an already selected snapshot returns it unchanged.
    """
    wanted = frozenset(preferred)
    kept: dict[str, str] = {}
    omitted: list[str] = []
    remaining = budget
    ordered = sorted(
        (path for path in files if path != OMITTED_KEY),
        key=lambda path: (_review_tier(path, wanted), path),
    )
    for path in ordered:
        if remaining < _MIN_USEFUL_CHARS:
            omitted.append(path)
            continue
        content = clip_text(files[path], min(file_chars, remaining))
        kept[path] = content
        remaining -= len(content)
    if omitted:
        listed = omitted[:_OMITTED_LISTED]
        extra = len(omitted) - len(listed)
        kept[OMITTED_KEY] = "\n".join(
            [f"{len(omitted)} files left out for size:", *listed]
            + ([f"... and {extra} more"] if extra else [])
        )
    elif OMITTED_KEY in files:
        kept[OMITTED_KEY] = files[OMITTED_KEY]
    return kept


def _decode(raw: bytes) -> str:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return BINARY_PLACEHOLDER
    return BINARY_PLACEHOLDER if "\0" in text else text


async def observe_commit(
    path: str, commit: str, *, preferred: Collection[str] = ()
) -> dict[str, str]:
    """Read a bounded Git object, never dirty/untracked files or symlink targets.

    The result is what the reviewer will be shown: binary files are marked, big files
    clipped and the least relevant ones named instead of included.
    """
    from vuzol.execution.git import LocalGit

    archive = await LocalGit().source_archive(Path(path), commit, max_bytes=ARCHIVE_MAX_BYTES)
    with zipfile.ZipFile(io.BytesIO(archive)) as source:
        return select_review_files(
            {
                item.filename: _decode(source.read(item))
                for item in source.infolist()
                if not item.is_dir()
            },
            preferred=preferred,
        )


def _digest(files: Mapping[str, str]) -> str:
    payload = json.dumps(files, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode()).hexdigest()


def observation_digest(
    files: Mapping[str, str],
    validation: object = None,
    changes: str | None = None,
    outputs: object = None,
) -> str:
    # Old captured commits have no runtime evidence; retain their original binding.
    if validation is None and outputs is None:
        return _digest(files)
    payload = json.dumps(
        {"files": files, "runtime_validation": validation}
        | ({"changes": changes} if changes is not None else {})
        | ({"outputs": outputs} if outputs is not None else {}),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode()).hexdigest()


async def runtime_validation(
    session: AsyncSession, *, package: WorkPackage, result_commit: str, scope_revision: int
) -> list[dict[str, object]]:
    """Only completed system validation of this package's exact applied worktree.

    Do not consume executor claims, arbitrary log files, earlier repair attempts,
    or validation from another run which happens to mention the same commit.
    """
    candidates = await session.execute(
        select(Step, Worktree)
        .join(Run, Run.id == Step.run_id)
        .join(MaterializationLink, MaterializationLink.task_id == Run.task_id)
        .join(Worktree, (Worktree.run_id == Run.id) & (Worktree.task_id == Run.task_id))
        .where(
            MaterializationLink.work_package_id == package.id,
            Step.step_type == "validate",
            Step.status == StepStatus.COMPLETED,
            Step.unknown_effects.is_(False),
            Worktree.result_commit == result_commit,
        )
        .order_by(Step.id)
    )
    receipts: list[dict[str, object]] = []
    for step, worktree in candidates:
        result = step.result or {}
        if (
            result.get("schema_version") != "result-validation.v1"
            or result.get("result_commit") != result_commit
            or not worktree.diff_hash
            or result.get("diff_hash") != worktree.diff_hash
            or result.get("base_commit") != worktree.base_commit
        ):
            continue
        gates = result.get("gates", [])
        stored = await session.scalars(
            select(ValidationResult)
            .where(ValidationResult.step_id == step.id)
            .order_by(ValidationResult.id)
        )
        for row in stored:
            gate = row.result
            if (
                not isinstance(gate, dict)
                or gate not in gates
                or not gate.get("argv")
                or not gate.get("validation_image_digest")
                or row.status != "passed"
                or row.exit_code != 0
                or gate.get("exit_code") != 0
                or row.validator_type != gate.get("command_id")
                or row.command_hash != hashlib.sha256("\0".join(gate["argv"]).encode()).hexdigest()
            ):
                continue
            receipts.append(
                {
                    "evidence_path": f"runtime/validation/{row.id}",
                    "validation_result_id": str(row.id),
                    "step_id": str(step.id),
                    "run_id": str(step.run_id),
                    "package_id": str(package.id),
                    "scope_revision": scope_revision,
                    "result_commit": result_commit,
                    "diff_hash": worktree.diff_hash,
                    "base_commit": worktree.base_commit,
                    "command_hash": row.command_hash,
                    "gate": gate,
                }
            )
    return receipts


async def goal_outputs(session: AsyncSession, goal_id: uuid.UUID) -> list[dict[str, object]] | None:
    """What the goal delivered outside git: finished detached runs, server operations that
    proved an applied item, and what applied tasks wrote to /data/outputs, newest first.

    Only system receipts of runs whose result was approved and applied count, and a file is
    shown as its latest run left it.
    """
    entries, spent = await _recorded_work(session, goal_id)
    results = await session.execute(
        select(Step.id, Step.result)
        .join(Run, Run.id == Step.run_id)
        .join(Worktree, Worktree.run_id == Run.id)
        .join(MaterializationLink, MaterializationLink.task_id == Run.task_id)
        .join(WorkPackage, WorkPackage.id == MaterializationLink.work_package_id)
        .where(
            WorkPackage.managed_goal_id == goal_id,
            Step.step_type == "execute_code",
            Step.status == StepStatus.COMPLETED,
            Worktree.delivery_state == WorktreeDeliveryState.APPLIED,
        )
        .order_by(Run.created_at.desc(), Step.ordinal.desc())
    )
    shown: set[str] = set()
    remaining = OUTPUTS_PROMPT_CHARS - spent
    for step_id, result in results:
        receipt = step_receipt(result)
        if receipt is None or receipt["changed"] is not True:
            continue
        files = [
            entry
            for entry in receipt["files"]
            if entry["change"] != "unchanged" and entry["path"] not in shown
        ]
        entry = fit_receipt(
            {
                "evidence_path": f"runtime/outputs/{step_id}",
                **{key: receipt[key] for key in ("added", "modified", "removed", "total_files")},
                "files": files,
            },
            remaining,
        )
        shown.update(str(item["path"]) for item in files)
        remaining -= len(json.dumps(entry))
        if remaining < 0:
            break
        entries.append(entry)
    return entries or None


async def _recorded_work(
    session: AsyncSession, goal_id: uuid.UUID
) -> tuple[list[dict[str, object]], int]:
    """Runs and operations as citable entries, and the characters they take."""
    candidates = [
        (f"runtime/detached_runs/{run.id}", run_observation(run))
        for run in (await delivered_runs(session, goal_id))[:_SHOWN_WORK]
    ] + [
        (f"runtime/server_ops/{item.get('id')}", item)
        for item in await applied_observations(session, goal_id)
        if item.get("source") == "server_op"
    ][:_SHOWN_WORK]
    entries: list[dict[str, object]] = []
    spent = 0
    for path, item in candidates:
        entry: dict[str, object] = {"evidence_path": path, **item}
        size = len(json.dumps(entry))
        # The files keep at least half of the space.
        if spent + size <= OUTPUTS_PROMPT_CHARS // 2:
            entries.append(entry)
            spent += size
    return entries, spent


async def refresh_outputs_evidence(session: AsyncSession, goal: ManagedGoal, head: str) -> None:
    """Judge the head again when data arrived after its snapshot was taken.

    A detached run usually ends after the task that wrote its program was applied.
    """
    rows = list(
        await session.scalars(
            select(ManagedGoalEvidence)
            .where(
                ManagedGoalEvidence.goal_id == goal.id,
                ManagedGoalEvidence.scope_revision == goal.scope_revision,
                ManagedGoalEvidence.result_commit == head,
            )
            .order_by(ManagedGoalEvidence.id)
            .with_for_update()
        )
    )
    if not rows:
        return
    outputs = await goal_outputs(session, goal.id)
    if outputs is None:
        return
    for row in rows:
        if row.observation.get("outputs") == outputs:
            continue
        observation = {**row.observation, "outputs": outputs}
        _reopen(goal, row, observation, digest=_observed_digest(observation))
    await session.flush()


def _observed_digest(observation: Mapping[str, Any]) -> str:
    return observation_digest(
        observation.get("files") or {},
        observation.get("runtime_validation"),
        observation.get("changes"),
        observation.get("outputs"),
    )


def _reopen(
    goal: ManagedGoal, row: ManagedGoalEvidence, observation: Mapping[str, Any], *, digest: str
) -> None:
    """New data on an unchanged commit is new evidence: the old verdict did not see it."""
    row.observation = {
        **{key: value for key, value in observation.items() if key != "verdict"},
        "checker": PENDING_CHECKER,
        "previous_verdict": row.observation.get("verdict"),
    }
    row.artifact_digest = digest
    row.satisfied = False
    row.checker = PENDING_CHECKER
    if goal.constraints.get("rework_from_head") == row.result_commit:
        goal.constraints = {
            key: value for key, value in goal.constraints.items() if key != "rework_from_head"
        }


async def record_head_evidence(
    session: AsyncSession,
    *,
    package: WorkPackage,
    worktree_path: str,
    repository_path: str,
    result_commit: str,
) -> None:
    """Capture evidence only. Independent review, outside this transaction, decides."""

    if package.managed_goal_id is None or not result_commit:
        return
    goal = await session.get(ManagedGoal, package.managed_goal_id)
    if goal is None or package.integration_branch != goal.integration_branch:
        return
    from vuzol.execution.git import GitError

    # The result is applied already; a task worktree lacks the goal's earlier history.
    changes = await _goal_changes(session, goal, repository_path, result_commit)
    try:
        files = await observe_commit(worktree_path, result_commit, preferred=changed_paths(changes))
        capture_error = None
    except (GitError, OSError, zipfile.BadZipFile):
        files = {}
        capture_error = "goal_snapshot_unavailable"
    validation = await runtime_validation(
        session, package=package, result_commit=result_commit, scope_revision=goal.scope_revision
    )
    # Sessions do not autoflush, and the caller has only just marked this worktree applied.
    await session.flush()
    outputs = await goal_outputs(session, goal.id)
    digest = observation_digest(files, validation, changes, outputs)
    for item in goal.criteria:
        if not isinstance(item, dict) or not item.get("id"):
            continue
        criterion_id = str(item["id"])
        description = str(item.get("description") or "")
        existing = await session.scalar(
            select(ManagedGoalEvidence).where(
                ManagedGoalEvidence.goal_id == goal.id,
                ManagedGoalEvidence.criterion_id == criterion_id,
                ManagedGoalEvidence.scope_revision == goal.scope_revision,
                ManagedGoalEvidence.result_commit == result_commit,
            )
        )
        observation = {
            "checker": PENDING_CHECKER,
            "request": goal.original_request,
            "scope": goal.scope_text,
            "description": description,
            "files": files,
            "runtime_validation": validation,
            "changes": changes,
            "capture_error": capture_error,
            "repository_path": repository_path,
            **({"outputs": outputs} if outputs is not None else {}),
        }
        if existing is not None:
            if existing.observation.get("outputs") == outputs:
                continue
            _reopen(goal, existing, observation, digest=digest)
            existing.description = description
            continue
        session.add(
            ManagedGoalEvidence(
                goal_id=goal.id,
                criterion_id=criterion_id,
                description=description,
                scope_revision=goal.scope_revision,
                result_commit=result_commit,
                artifact_digest=digest,
                observation=observation,
                satisfied=False,
                checker=PENDING_CHECKER,
            )
        )
    await session.flush()


_CHANGES_CHARS = 40_000


async def _goal_changes(
    session: AsyncSession, goal: ManagedGoal, repository_path: str, result_commit: str
) -> str | None:
    """Everything the goal changed, from where its first package started.

    Live 2026-11-03: «остальной README не переписывай» could not be judged from the
    final files alone, and a correct result was held back as insufficient.
    """
    from vuzol.execution.git import GitError, LocalGit

    base = await session.scalar(
        select(WorkPackage.integration_base_commit)
        .where(
            WorkPackage.managed_goal_id == goal.id,
            WorkPackage.integration_base_commit.is_not(None),
        )
        .order_by(WorkPackage.created_at)
        .limit(1)
    )
    if base is None:
        return None
    try:
        return await LocalGit().diff_text(
            Path(repository_path), base, result_commit, max_chars=_CHANGES_CHARS
        )
    except (GitError, OSError):
        return None


async def _current_head(
    session: AsyncSession, goal: ManagedGoal, *, check_live_head: bool = False
) -> str | None:
    """The integration head of the newest completed package, not the union of old ones."""

    package = (
        await session.get(WorkPackage, goal.current_package_id)
        if goal.current_package_id is not None
        else None
    )
    if (
        package is not None
        and package.status in {WorkPackageStatus.DISCARDED, WorkPackageStatus.STOPPED}
        and package.integration_head_commit in {None, package.integration_base_commit}
    ):
        # A rejected or never-run plan produced nothing; the goal's result is still
        # the newest completed package on its branch (live pilot, 2026-10-24).
        package = await session.scalar(
            select(WorkPackage)
            .where(
                WorkPackage.managed_goal_id == goal.id,
                WorkPackage.status == WorkPackageStatus.COMPLETED,
            )
            .order_by(WorkPackage.created_at.desc())
            .limit(1)
        )
    if (
        package is None
        or package.managed_goal_id != goal.id
        or package.status is not WorkPackageStatus.COMPLETED
        or package.integration_branch != goal.integration_branch
        or not package.integration_head_commit
        or await package_has_unknown_effects(session, package.id)
    ):
        return None
    if (
        package.integration_head_commit == package.integration_base_commit
        and await goal_outputs(session, goal.id) is None
    ):
        # Nothing was delivered: no commit, no data, no run and no server operation.
        return None
    if check_live_head:
        from vuzol.execution.git import GitError, LocalGit

        evidence = await session.scalar(
            select(ManagedGoalEvidence)
            .where(
                ManagedGoalEvidence.goal_id == goal.id,
                ManagedGoalEvidence.scope_revision == goal.scope_revision,
                ManagedGoalEvidence.result_commit == package.integration_head_commit,
                ManagedGoalEvidence.checker.in_((PENDING_CHECKER, GOAL_HEAD_CHECKER)),
            )
            .limit(1)
        )
        # The applier records this server-configured source repository. Task
        # worktrees are isolated repositories and do not contain the target ref.
        repository_path = evidence.observation.get("repository_path") if evidence else None
        if not isinstance(repository_path, str) or not Path(repository_path).is_absolute():
            return None
        try:
            live = await LocalGit().read_ref(Path(repository_path), goal.integration_branch)
        except (GitError, OSError):
            return None
        # A goal that only delivered data never needed its branch: the base stands for it.
        untouched = package.integration_head_commit == package.integration_base_commit
        if live != package.integration_head_commit and not (live is None and untouched):
            return None
    return package.integration_head_commit


async def assess_completion(
    session: AsyncSession, goal: ManagedGoal, *, check_live_head: bool = False
) -> CompletionAssessment:
    """Cover a criterion only with a stored verdict for the current head.

    The plan's completion_criteria strings are not evidence. An owner waiver
    is not consulted. A missing verdict stays missing.
    """

    wanted = [
        (str(item["id"]), str(item.get("description") or ""))
        for item in goal.criteria
        if isinstance(item, dict) and item.get("id")
    ]
    head = await _current_head(session, goal, check_live_head=check_live_head)
    covered: list[str] = []
    if head is not None:
        rows = (
            await session.scalars(
                select(ManagedGoalEvidence).where(
                    ManagedGoalEvidence.goal_id == goal.id,
                    ManagedGoalEvidence.scope_revision == goal.scope_revision,
                    ManagedGoalEvidence.result_commit == head,
                    ManagedGoalEvidence.checker == GOAL_HEAD_CHECKER,
                    ManagedGoalEvidence.satisfied.is_(True),
                )
            )
        ).all()
        by_id = {row.criterion_id: row for row in rows}
        for criterion_id, description in wanted:
            row = by_id.get(criterion_id)
            if row is not None and row.description == description:
                covered.append(criterion_id)
    covered_ids = set(covered)
    missing = tuple(criterion_id for criterion_id, _ in wanted if criterion_id not in covered_ids)
    return CompletionAssessment(
        satisfied=bool(wanted) and not missing,
        covered=tuple(covered),
        missing=missing,
    )


def evidence_token(package: WorkPackage | None) -> str:
    """Identity of the package head. A stop does not change it; an apply does."""

    if package is None:
        return "none"
    return f"{package.id}:{package.integration_head_commit}"


# Explicit types: publication and installation can also be idempotent.
# Stopping a task never erases the unknown-effects history.
_CONFINED_STEPS = frozenset(
    {
        "prepare_context",
        "plan",
        "prepare_worktree",
        "execute_code",
        "execute_agent",
        "validate",
        "review",
        "build_static",
    }
)


# A lost lease leaves a sandbox task BLOCKED, not cancelled: it may stop holding
# the package too, as long as no executor still holds the step.
_STOPPED_TASKS = frozenset({TaskStatus.CANCELLED, TaskStatus.BLOCKED, TaskStatus.FAILED})
_HELD_STEPS = frozenset({StepStatus.LEASED, StepStatus.RUNNING})


def unknown_effects_block_work(task: Task, run: Run, step: Step) -> bool:
    if not step.unknown_effects:
        return False
    confined = (
        task.status in _STOPPED_TASKS
        and step.status not in _HELD_STEPS
        # fixed_executor is the lead's task workflow (live pilot 2026-10-24).
        and run.workflow_type in {"coding", "architecture", "fixed_executor"}
        and step.step_type in _CONFINED_STEPS
        and step.idempotency_class
        in {
            IdempotencyClass.READ_ONLY,
            IdempotencyClass.ISOLATED_RETRYABLE,
            IdempotencyClass.UNKNOWN_EFFECTS_POSSIBLE,
        }
        and set(step.required_capabilities or []).issubset(
            {
                "repository_read",
                "filesystem_write",
                "code_edit",
                "git",
                "project_shell",
            }
        )
    )
    return not confined


async def package_has_unknown_effects(session: AsyncSession, package_id: uuid.UUID) -> bool:
    rows = await session.execute(
        select(Task, Run, Step)
        .join(Run, Run.task_id == Task.id)
        .join(Step, Step.run_id == Run.id)
        .join(MaterializationLink, MaterializationLink.task_id == Task.id)
        .where(
            MaterializationLink.work_package_id == package_id,
            Step.unknown_effects.is_(True),
        )
    )
    return any(unknown_effects_block_work(task, run, step) for task, run, step in rows)


async def new_effect_blocker(
    session: AsyncSession,
    task_id: uuid.UUID,
    *,
    feature_enabled: bool | None = None,
    restoring_publication: bool = False,
) -> str | None:
    """Refuse a new external effect when the managed grant is no longer live."""

    from datetime import UTC, datetime

    link = await session.scalar(
        select(MaterializationLink).where(MaterializationLink.task_id == task_id)
    )
    if link is None:
        return None
    package = await session.get(WorkPackage, link.work_package_id)
    if package is None or package.managed_goal_id is None:
        return None
    if feature_enabled is False:
        return "project_lead_disabled"
    goal = await session.get(ManagedGoal, package.managed_goal_id, with_for_update=True)
    if goal is None:
        return "managed_goal_missing"
    if goal.lifecycle in _INACTIVE_GOAL and not (
        restoring_publication and goal.lifecycle == "completed"
    ):
        return "managed_goal_inactive"
    delegation = await session.get(GoalDelegation, goal.delegation_id)
    if delegation is None or delegation.revoked_at is not None:
        return "delegation_revoked"
    if delegation_is_expired(delegation.expires_at, now=datetime.now(UTC)):
        return "delegation_expired"
    from vuzol.leadership.persistence import POLICY_REVISION

    if (
        delegation.policy_revision != POLICY_REVISION
        or delegation.project_id != goal.project_id
        or delegation.integration_branch != goal.integration_branch
        or "apply_integration" not in delegation.allowed_actions
    ):
        return "delegation_changed"
    return None
