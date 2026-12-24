"""Coding.v1 review: mechanical inspection plus risk-based independent review."""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from contextlib import suppress
from pathlib import Path, PurePosixPath
from typing import Protocol, cast

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from vuzol.execution.domain import GitInspection
from vuzol.execution.git import GitError, LocalGit
from vuzol.execution.paths import contained, trusted_root
from vuzol.execution.scaffold import path_is_docs_only, path_is_executable_product
from vuzol.leadership.work_kind import payload_work_kind, proof_summary, result_proof
from vuzol.providers.budgets import (
    ADMISSION_ONLY_CONSENT_SUMMARY,
    EXPLICIT_MONEY_CAP_EXCEEDED_SUMMARY,
    EXPLICIT_MONEY_CAP_UNKNOWN_SUMMARY,
)
from vuzol.providers.domain import ContextItem
from vuzol.review.domain import (
    FindingSeverity,
    ReviewFinding,
    ReviewVerdict,
    ReviewVerdictKind,
)
from vuzol.review.independent import IndependentReviewError, ReviewerOutputInvalid
from vuzol.review.policy import (
    ReviewLevel,
    requires_independent,
    resolve_review_plan,
)
from vuzol.review.signals import scan_suspicious_patterns
from vuzol.storage.models import ReviewOutcomeHistory, Run, Step, Task, Worktree
from vuzol.storage.records import LeaseToken
from vuzol.storage.types import RiskLevel, StepStatus, WorkKind, WorktreeDeliveryState
from vuzol.workflows.domain import OutcomeKind, StepOutcome
from vuzol.workflows.ports import CancellationContext, StepExecutionRequest

REVIEW_SCHEMA = "result-review.v1"


class IndependentReviewPort(Protocol):
    async def review(
        self,
        *,
        task: Task,
        risk: RiskLevel,
        inspection: GitInspection,
        base_commit: str,
        result_commit: str,
        diff_hash: str | None,
        gates: list[object],
        mechanical_findings: tuple[ReviewFinding, ...],
        request_ids: tuple[uuid.UUID, uuid.UUID, uuid.UUID],
        timeout_seconds: float,
        cancellation: CancellationContext,
        lease: LeaseToken,
        work_context: tuple[ContextItem, ...] = (),
    ) -> ReviewVerdict: ...


_BLOCKING_CLASSIFICATIONS = frozenset(
    {
        "forced_success",
        "coverage_weakening",
        "shell_execution",
        "broad_cleanup",
    }
)
_WARNING_CLASSIFICATIONS = frozenset(
    {
        "exception_swallowing",
        "arbitrary_skip",
        "ignore_added",
        "cleanup_error_assertion",
    }
)
_RISK_ORDER = {
    RiskLevel.LOW: 0,
    RiskLevel.MEDIUM: 1,
    RiskLevel.HIGH: 2,
    RiskLevel.PRIVILEGED: 3,
}
_PRIVILEGED_PATH_PARTS = frozenset(
    {"ansible", "deploy", "deployment", "helm", "infra", "k8s", "systemd", "terraform"}
)
_HIGH_RISK_PATH_PARTS = frozenset(
    {
        "github",
        "alembic",
        "auth",
        "credentials",
        "migration",
        "migrations",
        "permissions",
        "security",
        "secrets",
    }
)
_HIGH_RISK_FILENAMES = frozenset(
    {
        "dockerfile",
        "package-lock.json",
        "pnpm-lock.yaml",
        "poetry.lock",
        "pyproject.toml",
        "requirements.txt",
        "uv.lock",
    }
)
_BUILD_FILENAMES = frozenset(
    {"dockerfile", "justfile", "makefile", "taskfile.yml", "taskfile.yaml"}
)


class ResultReviewHandler:
    """System-owned review bound to a completed validate predecessor."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        git: LocalGit,
        *,
        worktree_root: Path,
        independent_reviewer: IndependentReviewPort | None = None,
    ) -> None:
        self._factory = session_factory
        self._git = git
        self._worktree_root = trusted_root(worktree_root, create=False)
        self._independent = independent_reviewer

    async def execute(
        self, request: StepExecutionRequest, cancellation: CancellationContext
    ) -> StepOutcome:
        try:
            verdict = await self._review(request, cancellation)
        except (GitError, LookupError, ValueError, IndependentReviewError) as error:
            message = str(error)
            review_error = isinstance(error, IndependentReviewError)
            if review_error and "admission-only launch" in message:
                category = "admission_only_consent_required"
                summary = ADMISSION_ONLY_CONSENT_SUMMARY
            elif review_error and "cost is unknown" in message:
                category = "money_cap_uncertified"
                summary = EXPLICIT_MONEY_CAP_UNKNOWN_SUMMARY
            elif review_error and "explicit money cap" in message:
                category = "money_cap_reached"
                summary = EXPLICIT_MONEY_CAP_EXCEEDED_SUMMARY
            elif isinstance(error, ReviewerOutputInvalid) or (
                review_error and "invalid structured output" in message
            ):
                # Live pilot 2026-10-25: one malformed reviewer answer blocked the item.
                # Review is read-only: retry it within the step's attempts.
                return StepOutcome(
                    kind=OutcomeKind.TRANSIENT_FAILURE,
                    result={},
                    category="reviewer_output_invalid",
                    summary=message[:500],
                    unknown_effects=False,
                )
            else:
                category = "independent_review_required" if review_error else "review_failed"
                summary = message[:500]
            return StepOutcome(
                kind=OutcomeKind.BLOCKED,
                result={},
                category=category,
                summary=summary,
                unknown_effects=False,
            )
        if not verdict.allows_progress:
            return StepOutcome(
                kind=OutcomeKind.BLOCKED,
                result=verdict.as_step_result(),
                category=_blocked_category(verdict),
                summary=verdict.summary[:500],
                unknown_effects=False,
            )
        result = verdict.as_step_result()
        if request.payload.get("result_kind") == "report":
            async with self._factory() as session:
                step = await session.get(Step, request.step_id)
                if step is None:
                    raise LookupError("report review step disappeared")
                validation = await self._require_validate_predecessor(session, step)
                if not isinstance(validation.result, dict):
                    raise ValueError("report validation evidence disappeared")
                result["structured_output"]["report_hash"] = validation.result["structured_output"][
                    "report_hash"
                ]
        return StepOutcome.succeeded(result)

    async def _review(
        self, request: StepExecutionRequest, cancellation: CancellationContext
    ) -> ReviewVerdict:
        async with self._factory() as session:
            step = await session.get(Step, request.step_id)
            run = await session.get(Run, request.run_id)
            task = await session.get(Task, request.task_id)
            if step is None or run is None or task is None:
                raise LookupError("review step is missing task or run state")
            if (
                step.status not in {StepStatus.LEASED, StepStatus.RUNNING}
                or step.lease_owner != request.lease.owner
                or step.lease_generation != request.lease.generation
                or step.run_id != request.run_id
                or run.task_id != request.task_id
            ):
                raise ValueError("review step is not bound to the current fenced lease")

            validate = await self._require_validate_predecessor(session, step)
            worktree = await session.scalar(
                select(Worktree).where(
                    Worktree.run_id == request.run_id,
                    Worktree.task_id == request.task_id,
                )
            )
            if worktree is None:
                raise LookupError("review requires a prepared worktree")
            if worktree.delivery_state not in {
                WorktreeDeliveryState.WORKTREE_RETAINED,
                WorktreeDeliveryState.APPLIED,
            }:
                raise ValueError("worktree is not retained for review")
            if not worktree.result_commit or not worktree.base_commit:
                raise ValueError("review requires a measured result commit")

            path = contained(self._worktree_root, Path(worktree.path))
            risk = effective_risk(task)
            base_commit = worktree.base_commit
            result_commit = worktree.result_commit
            diff_hash = worktree.diff_hash
            branch = worktree.branch
            structured = (
                validate.result.get("structured_output")
                if isinstance(validate.result, dict)
                else None
            )
            if not isinstance(structured, dict):
                raise ValueError("validate predecessor has no structured validation output")
            gates = structured.get("gates")
            if not isinstance(gates, list) or not gates:
                raise ValueError("validate predecessor has no gate evidence")
            if any(not isinstance(gate, dict) or gate.get("exit_code") != 0 for gate in gates):
                raise ValueError("validate predecessor did not pass all gates")
            if structured.get("result_commit") != result_commit:
                raise ValueError("validate result commit does not match retained worktree")
            if structured.get("base_commit") != base_commit:
                raise ValueError("validate base commit does not match retained worktree")
            kind = payload_work_kind(getattr(validate, "payload", None) or {})
            proof = result_proof(structured)
            if kind is not WorkKind.CODE and (proof is None or proof["work_kind"] != kind.value):
                raise ValueError(f"{kind.value} result has no system-recorded proof")
            bound_task = task
            from vuzol.discussion.work_context import load_work_context

            work_context: tuple[ContextItem, ...] = ()
            spec_pin = getattr(step, "payload", {}).get("chat_work_spec_revision") or getattr(
                run, "selected_route", {}
            ).get("chat_work_spec_revision")
            if getattr(task, "ingress_source", None) == "chat_work" or spec_pin is not None:
                work_context = await load_work_context(session, task, expected_revision=spec_pin)
            report = request.payload.get("result_kind") == "report"
            if report:
                from vuzol.research.report import TaskReport
                from vuzol.workflows.result_approval import envelope_hash

                worker = await session.scalar(
                    select(Step)
                    .where(
                        Step.run_id == run.id,
                        Step.step_type == "execute_agent",
                        Step.status == StepStatus.COMPLETED,
                    )
                    .order_by(Step.ordinal.desc())
                    .limit(1)
                )
                raw = worker.result.get("structured_output") if worker and worker.result else None
                document = TaskReport.model_validate(raw).model_dump(mode="json")
                digest = envelope_hash(document)
                if structured.get("report_hash") != digest or structured.get("report") != document:
                    raise ValueError("report changed after validation")
                encoded = json.dumps(
                    document, ensure_ascii=True, sort_keys=True, separators=(",", ":")
                )
                report_chunks = tuple(
                    ContextItem(
                        source="task_report",
                        reference=f"report:{worker.id if worker else ''}:{offset}",
                        content=encoded[offset : offset + 20_000],
                        content_hash=hashlib.sha256(
                            encoded[offset : offset + 20_000].encode()
                        ).hexdigest(),
                    )
                    for offset in range(0, len(encoded), 20_000)
                )
                batch = (*work_context, *report_chunks)
                work_context = tuple(
                    item.model_copy(
                        update={"reference": f"{item.reference}:part-{index}-of-{len(batch)}"}
                    )
                    for index, item in enumerate(batch, start=1)
                )

        claims: list[tuple[str, str, str]] = []
        if structured.get("no_change") is True:
            reason = structured.get("no_change_reason")
            claim = {
                "no_change": True,
                "no_change_reason": reason[:2_000] if isinstance(reason, str) else "",
            }
            claims.append(("no_change_result", "validation", json.dumps(claim, ensure_ascii=True)))
        outputs = structured.get("outputs")
        if isinstance(outputs, dict):
            claims.append(("outputs_receipt", "outputs", json.dumps(outputs, ensure_ascii=True)))
        if proof is not None:
            claims.append(("work_proof", "proof", json.dumps(proof, ensure_ascii=True)))
        if claims:
            batch = (
                *work_context,
                *(
                    ContextItem(
                        source=source,
                        reference=f"{reference}:{request.run_id}",
                        content=content,
                        content_hash=hashlib.sha256(content.encode()).hexdigest(),
                    )
                    for source, reference, content in claims
                ),
            )
            work_context = tuple(
                item.model_copy(
                    update={"reference": f"{item.reference}:part-{index}-of-{len(batch)}"}
                )
                for index, item in enumerate(batch, start=1)
            )

        await self._git.require_clean_worktree(path)
        await self._git.require_no_remotes(path)
        inspection = await self._git.inspect(path, base_commit)
        if inspection.head != result_commit:
            raise ValueError("worktree HEAD does not match the retained result commit")
        if inspection.branch != branch:
            raise ValueError("worktree branch does not match the prepared task branch")
        if report and (inspection.head != base_commit or inspection.changed_files):
            raise ValueError("read-only report changed repository state")
        risk = runtime_risk(risk, inspection)

        findings = (
            *mechanical_findings(inspection.diff),
            *unexpected_file_findings(bound_task, inspection),
        )
        blockers = tuple(item for item in findings if item.severity is FindingSeverity.BLOCKER)
        warnings = tuple(item for item in findings if item.severity is FindingSeverity.WARNING)
        measured_diff_hash = diff_hash or inspection.diff_hash
        if blockers:
            return ReviewVerdict(
                verdict=ReviewVerdictKind.BLOCKED,
                review_kind="mechanical",
                risk=risk.value,
                base_commit=base_commit,
                result_commit=result_commit,
                diff_hash=measured_diff_hash,
                changed_files=inspection.changed_files,
                findings=findings,
                summary=f"Mechanical review blocked: {blockers[0].classification}.",
            )

        # No code changed and the work is on record: there is nothing for a code review to read.
        proven = proof is not None and not report and not inspection.changed_files
        requires_independent = report or (
            not proven and _requires_independent_for(risk, inspection.changed_files)
        )
        if not requires_independent:
            async with self._factory() as session:
                requires_independent = await _independently_rejected(session, request.run_id)
        if requires_independent:
            if self._independent is None:
                raise IndependentReviewError(
                    "this result requires an independent model reviewer, "
                    "but none is configured on this worker"
                )
            verdict = await self._independent.review(
                task=bound_task,
                risk=risk,
                inspection=inspection,
                base_commit=base_commit,
                result_commit=result_commit,
                diff_hash=measured_diff_hash,
                gates=list(gates),
                mechanical_findings=findings,
                request_ids=(request.task_id, request.run_id, request.step_id),
                timeout_seconds=request.timeout_seconds,
                cancellation=cancellation,
                lease=request.lease,
                **({"work_context": work_context} if work_context else {}),
            )
            # The result must not mutate mid-review: a changed hash
            # invalidates the verdict (fail-closed, never PASS).
            remeasured = await self._git.inspect(path, base_commit)
            if remeasured.head != inspection.head or remeasured.diff_hash != inspection.diff_hash:
                raise ValueError("retained result mutated during independent review")
            return verdict

        if warnings:
            return ReviewVerdict(
                verdict=ReviewVerdictKind.PASSED_WITH_WARNINGS,
                review_kind="mechanical",
                risk=risk.value,
                base_commit=base_commit,
                result_commit=result_commit,
                diff_hash=measured_diff_hash,
                changed_files=inspection.changed_files,
                findings=findings,
                summary=(
                    f"Mechanical review passed with {len(warnings)} warning(s) "
                    f"for {len(inspection.changed_files)} changed path(s)."
                ),
            )
        return ReviewVerdict(
            verdict=ReviewVerdictKind.PASSED,
            review_kind="mechanical",
            risk=risk.value,
            base_commit=base_commit,
            result_commit=result_commit,
            diff_hash=measured_diff_hash,
            changed_files=inspection.changed_files,
            findings=(),
            summary=(
                (proof_summary(proof) or "")[:1_000]
                if proven
                else f"Mechanical review passed for {len(inspection.changed_files)} changed "
                "path(s); validation evidence is present."
            ),
        )

    async def _require_validate_predecessor(self, session: AsyncSession, step: Step) -> Step:
        repaired_validation_id = step.payload.get("repair_validation_step_id")
        if isinstance(repaired_validation_id, str):
            try:
                validation_id = uuid.UUID(repaired_validation_id)
            except ValueError as error:
                raise ValueError("review repair validation binding is invalid") from error
            predecessor = await session.scalar(
                select(Step).where(Step.id == validation_id, Step.run_id == step.run_id)
            )
            if predecessor is None or predecessor.step_type != "validate":
                raise ValueError("review repair validation binding is missing")
            if predecessor.status is not StepStatus.COMPLETED:
                raise ValueError("review repair validation is not completed")
            return predecessor
        predecessors = step.dependency_metadata.get("predecessor_ordinals", [])
        if not isinstance(predecessors, list) or len(predecessors) != 1:
            raise ValueError("review requires exactly one validate predecessor")
        predecessor = await session.scalar(
            select(Step).where(
                Step.run_id == step.run_id,
                Step.ordinal == int(predecessors[0]),
            )
        )
        if predecessor is None or predecessor.step_type != "validate":
            raise ValueError("review predecessor must be a validate step")
        if predecessor.status is not StepStatus.COMPLETED:
            raise ValueError("validate predecessor is not completed")
        return cast(Step, predecessor)


def mechanical_findings(diff: bytes) -> tuple[ReviewFinding, ...]:
    signals = scan_suspicious_patterns({"worker.diff": diff.decode("utf-8", "replace")})
    findings: list[ReviewFinding] = []
    for signal in signals:
        if signal.classification in _BLOCKING_CLASSIFICATIONS:
            severity = FindingSeverity.BLOCKER
        elif signal.classification in _WARNING_CLASSIFICATIONS:
            severity = FindingSeverity.WARNING
        else:
            severity = FindingSeverity.INFO
        findings.append(
            ReviewFinding(
                severity=severity,
                classification=signal.classification,
                summary=signal.excerpt or signal.classification,
                path=signal.path if signal.path != "worker.diff" else None,
                line=signal.line,
            )
        )
    return tuple(findings)


def unexpected_file_findings(task: Task, inspection: GitInspection) -> tuple[ReviewFinding, ...]:
    """Warn on new executable/build paths outside a narrow, explicitly named request.

    TaskDraft does not provide an enforceable allowed-path contract. This therefore
    activates only when task text explicitly names one changed path, or names only
    documentation paths. It is approval-visible context, never a scope blocker.
    """

    candidates = tuple(
        path for path in inspection.added_files if _is_executable_script_build_or_ci(path)
    )
    if not candidates:
        return ()
    scope_text = _task_scope_text(task)
    mentioned = tuple(
        path for path in inspection.changed_files if _path_is_explicitly_named(scope_text, path)
    )
    if not mentioned:
        return ()
    if len(mentioned) != 1 and not all(path_is_docs_only(path) for path in mentioned):
        return ()
    named = set(mentioned)
    return tuple(
        ReviewFinding(
            severity=FindingSeverity.WARNING,
            classification="unexpected_executable_file",
            summary=(
                "New executable, script, build, or CI path was not explicitly named in the "
                "narrow task request."
            ),
            path=path,
        )
        for path in candidates
        if path not in named
    )


def _task_scope_text(task: Task) -> str:
    raw_draft = getattr(task, "task_draft", None)
    draft = raw_draft if isinstance(raw_draft, dict) else {}
    values: list[str] = []
    original_text = getattr(task, "original_text", None)
    if isinstance(original_text, str):
        values.append(original_text)
    for key in ("goal", "task_summary", "normalized_title"):
        value = draft.get(key)
        if isinstance(value, str):
            values.append(value)
    for key in ("requested_outcomes", "constraints"):
        value = draft.get(key)
        if isinstance(value, (list, tuple)):
            values.extend(item for item in value if isinstance(item, str))
    # D4 REDO: reviewer-visible provenance. Materialized tasks carry the
    # system-stamped source turn; legacy tasks without refs are explicit.
    source_turn_id = getattr(task, "source_turn_id", None)
    spec_revision = getattr(task, "spec_revision", None)
    if source_turn_id is not None:
        values.append(f"[derived from turn {source_turn_id}]")
        if isinstance(spec_revision, str) and spec_revision:
            values.append(f"[spec revision {spec_revision}]")
    else:
        values.append("[provenance unknown]")
    return "\n".join(values)


def _path_is_explicitly_named(text: str, path: str) -> bool:
    candidate = PurePosixPath(path)
    names = {path, candidate.name}
    if path_is_docs_only(path) and candidate.suffix:
        names.add(candidate.stem)
    return any(
        re.search(rf"(?<![\w/-]){re.escape(name)}(?![\w/-]|\.\w)", text, re.IGNORECASE)
        for name in names
        if len(name) >= 3
    )


def _is_executable_script_build_or_ci(path: str) -> bool:
    candidate = PurePosixPath(path)
    return (
        path_is_executable_product(path)
        or candidate.name.casefold() in _BUILD_FILENAMES
        or tuple(part.casefold() for part in candidate.parts[:2]) == (".github", "workflows")
    )


def effective_risk(task: Task) -> RiskLevel:
    """Use the higher of persisted task risk and draft-suggested risk."""

    candidates = [task.risk]
    draft = task.task_draft if isinstance(task.task_draft, dict) else {}
    raw = draft.get("suggested_risk")
    if isinstance(raw, str):
        with suppress(ValueError):
            candidates.append(RiskLevel(raw))
    return max(candidates, key=lambda value: _RISK_ORDER[value])


def runtime_risk(current: RiskLevel, inspection: GitInspection) -> RiskLevel:
    """Escalate persisted risk from measured paths and diff scope; never downgrade."""

    measured = RiskLevel.LOW
    normalized_paths = tuple(path.lower() for path in inspection.changed_files)
    path_parts = {part for path in normalized_paths for part in re.split(r"[/._-]+", path) if part}
    filenames = {path.rsplit("/", 1)[-1] for path in normalized_paths}
    if path_parts & _PRIVILEGED_PATH_PARTS:
        measured = RiskLevel.PRIVILEGED
    elif (
        path_parts & _HIGH_RISK_PATH_PARTS
        or filenames & _HIGH_RISK_FILENAMES
        or len(inspection.changed_files) > 20
        or len(inspection.diff) > 16_000
    ):
        measured = RiskLevel.HIGH
    elif len(inspection.changed_files) > 5 or len(inspection.diff) > 4_000:
        measured = RiskLevel.MEDIUM
    return max((current, measured), key=lambda value: _RISK_ORDER[value])


async def _independently_rejected(session: AsyncSession, run_id: uuid.UUID) -> bool:
    """An independent reviewer already refused a result of this run.

    Live (task 15930062): the repairs of a rejected result left one scratch file.
    That small diff alone needed no model review, so a mechanical pass replaced the
    rejection and the failed work became an approval request.
    """
    return (
        await session.scalar(
            select(ReviewOutcomeHistory.id)
            .where(
                ReviewOutcomeHistory.run_id == run_id,
                ReviewOutcomeHistory.review_kind == "independent",
                ReviewOutcomeHistory.verdict.not_in(
                    (
                        ReviewVerdictKind.PASSED.value,
                        ReviewVerdictKind.PASSED_WITH_WARNINGS.value,
                    )
                ),
            )
            .limit(1)
        )
        is not None
    )


def _requires_independent_for(risk: RiskLevel, changed_files: tuple[str, ...]) -> bool:
    """Decide the independent call from the policy level, not raw risk.

    D0 wiring: measured risk + changed files resolve to L0-L3; L2/L3 require
    an independent model call. Policy errors fail closed via
    ``IndependentReviewError`` → BLOCKED (``independent_review_required``).
    """

    try:
        plan = resolve_review_plan(risk, tuple(changed_files))
        level = ReviewLevel(str(plan["level"]))
    except Exception as error:
        raise IndependentReviewError(f"review policy failed closed: {error}") from error
    return requires_independent(level)


def _blocked_category(verdict: ReviewVerdict) -> str:
    if any(finding.classification == "independent_review_required" for finding in verdict.findings):
        return "independent_review_required"
    if verdict.verdict is ReviewVerdictKind.CHANGES_REQUIRED:
        return "review_changes_required"
    return "review_blocked"
