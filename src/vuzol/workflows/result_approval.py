"""Immutable approval envelopes for retained coding results."""

import hashlib
import json
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.execution.data_outputs import outputs_summary
from vuzol.storage.models import (
    Approval,
    Event,
    MaterializationLink,
    PlanRevisionItem,
    Run,
    Step,
    WorkPackage,
    Worktree,
)
from vuzol.storage.types import ApprovalStatus, StepStatus
from vuzol.workflows.transitions import transition_step

RESULT_APPROVAL_SCHEMA = "result-approval.v1"
RESULT_APPROVAL_TTL = timedelta(days=7)


def envelope_hash(envelope: dict[str, Any]) -> str:
    payload = json.dumps(envelope, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(payload.encode()).hexdigest()


async def ensure_result_approval(
    session: AsyncSession,
    *,
    run: Run,
    approval_step: Step,
    steps_by_ordinal: dict[int, Step],
) -> Approval | None:
    """Create the single approval record when an apply-result step becomes ready."""

    if approval_step.payload.get("requested_action") != "apply_result":
        return None
    existing = await session.scalar(select(Approval).where(Approval.step_id == approval_step.id))
    if existing is not None:
        return existing

    worktree = await session.scalar(select(Worktree).where(Worktree.run_id == run.id))
    if worktree is None or worktree.result_commit is None or worktree.diff_hash is None:
        raise ValueError("result approval requires a retained measured worktree")

    evidence = _validation_evidence(steps_by_ordinal, worktree)
    gates = evidence["gates"]
    agent_checks = evidence["agent_checks"]
    summary = evidence["summary"]
    target_branch = worktree.default_branch
    expected_target_head = worktree.expected_target_head
    link = await session.scalar(
        select(MaterializationLink).where(MaterializationLink.task_id == run.task_id)
    )
    if link is not None:
        package = await session.get(WorkPackage, link.work_package_id)
        item_count = await session.scalar(
            select(func.count())
            .select_from(PlanRevisionItem)
            .where(PlanRevisionItem.plan_revision_id == link.plan_revision_id)
        )
        if package is None or package.integration_base_commit is None:
            raise ValueError("package integration state is missing")
        # A lead goal applies every item, the last one too, to its own branch at the
        # branch's current head; the whole-package apply onto the package base is the
        # legacy path (live pilot 2026-10-25: item 2 of 2 was refused as "target changed").
        if link.ordinal == int(item_count or 0) and package.managed_goal_id is None:
            if package.integration_target_branch is None:
                raise ValueError("package target branch is missing")
            target_branch = package.integration_target_branch
            expected_target_head = package.integration_base_commit
    envelope: dict[str, Any] = {
        "schema_version": RESULT_APPROVAL_SCHEMA,
        **(
            {"result_kind": "report", "report_hash": evidence["report_hash"]}
            if approval_step.payload.get("result_kind") == "report"
            else {}
        ),
        "requested_action": "apply_result",
        "task_id": str(run.task_id),
        "run_id": str(run.id),
        "step_id": str(approval_step.id),
        "project_id": worktree.project_id,
        "repository_identity_hash": worktree.repository_identity_hash,
        "target_branch": target_branch,
        "expected_target_head": expected_target_head,
        "base_commit": worktree.base_commit,
        "result_commit": worktree.result_commit,
        "diff_hash": worktree.diff_hash,
        "agent_checks": agent_checks,
        "gates": gates,
        "changed_files": list(evidence["changed_files"]),
        **(
            {"no_change": True, "no_change_reason": evidence["no_change_reason"]}
            if evidence.get("no_change") is True
            else {}
        ),
        "validation_evidence_hash": evidence["validation_evidence_hash"],
        "review_evidence": evidence["review_evidence"],
        "review_evidence_hash": evidence["review_evidence_hash"],
        "static_build_evidence": evidence["static_build_evidence"],
        "artifact_evidence": evidence["artifact_evidence"],
        "configuration_revision": run.configuration_revision,
        "policy_revision": run.policy_revision,
    }
    digest = envelope_hash(envelope)
    approval_id = uuid.uuid4()
    token_hash = hashlib.sha256(f"{approval_id}:{digest}".encode()).hexdigest()
    approval = Approval(
        id=approval_id,
        step_id=approval_step.id,
        action_envelope_hash=digest,
        requested_action="apply_result",
        normalized_target=f"{worktree.project_id}:{target_branch}",
        human_summary=summary,
        token_hash=token_hash,
        status=ApprovalStatus.PENDING,
        expires_at=datetime.now(UTC) + RESULT_APPROVAL_TTL,
    )
    session.add(approval)
    approval_step.payload = {
        **approval_step.payload,
        "approval_id": str(approval.id),
        "action_envelope": envelope,
    }
    approval_step.external_idempotency_key = f"apply-result:{digest}"
    await session.flush()
    covered_by_plan = (
        run.execution_contract_version != "execution-contract.v2"
        and await _plan_approval_covers_intermediate_result(session, run.task_id)
    )
    if covered_by_plan:
        approval.status = ApprovalStatus.APPROVED
        approval.decided_at = func.now()
        actor_id = "approved_plan"
        event_type = "result.auto_approved_by_plan"
        await transition_step(
            session,
            approval_step,
            StepStatus.QUEUED,
            actor_type="workflow_manager",
            actor_id=actor_id,
        )
        session.add(
            Event(
                entity_type="task",
                entity_id=run.task_id,
                event_type=event_type,
                actor_type="workflow_manager",
                actor_id=actor_id,
                payload={"approval_id": str(approval.id)},
            )
        )
    return approval


async def _plan_approval_covers_intermediate_result(
    session: AsyncSession, task_id: uuid.UUID
) -> bool:
    """Allow approved plans to apply safe intermediate results without a user pause."""

    link = (
        await session.execute(
            select(MaterializationLink).where(MaterializationLink.task_id == task_id)
        )
    ).scalar_one_or_none()
    if link is None:
        return False
    package = await session.get(WorkPackage, link.work_package_id)
    if package is not None and package.managed_goal_id is not None:
        return False
    item_count = await session.scalar(
        select(func.count())
        .select_from(PlanRevisionItem)
        .where(PlanRevisionItem.plan_revision_id == link.plan_revision_id)
    )
    # Approving a package is the user's authorization to run its chain without
    # stopping after every retained result. The final item remains the single
    # human result-approval boundary. Item-level risk metadata still informs
    # planning/review, but must not silently turn an approved chain into a set
    # of per-item approvals.
    return link.ordinal < int(item_count or 0)


def verified_envelope(step: Step, approval: Approval) -> dict[str, Any]:
    raw = step.payload.get("action_envelope")
    if not isinstance(raw, dict) or envelope_hash(raw) != approval.action_envelope_hash:
        raise ValueError("approval action envelope is missing or has changed")
    if raw.get("step_id") != str(step.id):
        raise ValueError("approval action envelope targets another step")
    return raw


def _validation_evidence(steps_by_ordinal: dict[int, Step], worktree: Worktree) -> dict[str, Any]:
    """Collect gate evidence and summary from validate/review/execute predecessors."""

    ordered = [steps_by_ordinal[key] for key in sorted(steps_by_ordinal)]
    completed_validations = [
        step
        for step in ordered
        if step.step_type == "validate" and step.status is StepStatus.COMPLETED
    ]
    review_steps = [step for step in ordered if step.step_type == "review"]
    review = next(
        (
            step
            for step in ordered
            if step.step_type == "review" and step.status is StepStatus.COMPLETED
        ),
        None,
    )
    execute = next(
        (
            step
            for step in reversed(ordered)
            if step.step_type in {"execute_code", "execute_agent"}
            and step.status is StepStatus.COMPLETED
        ),
        None,
    )
    build_steps = [step for step in ordered if step.step_type == "build_static"]
    build = next(
        (step for step in build_steps if step.status is StepStatus.COMPLETED),
        None,
    )
    artifact_steps = [step for step in ordered if step.step_type == "produce_artifacts"]
    artifact_step = next(
        (step for step in artifact_steps if step.status is StepStatus.COMPLETED),
        None,
    )

    source = None
    # Repair cycles append new validate steps. Approval must bind to the newest
    # completed validation for the retained result, never the original result
    # that caused the repair.
    for step in reversed(completed_validations):
        result = step.result if isinstance(step.result, dict) else {}
        structured = result.get("structured_output")
        if (
            isinstance(structured, dict)
            and structured.get("result_commit") == worktree.result_commit
            and structured.get("base_commit") == worktree.base_commit
            and isinstance(structured.get("gates"), list)
            and structured.get("gates")
        ):
            source = step
            break
    if source is None:
        # Compatibility for workflows whose trusted validation manifest is
        # retained on another completed predecessor.
        for step in reversed(ordered):
            if step.status is not StepStatus.COMPLETED:
                continue
            result = step.result if isinstance(step.result, dict) else {}
            structured = result.get("structured_output")
            if (
                isinstance(structured, dict)
                and structured.get("result_commit") == worktree.result_commit
                and structured.get("base_commit") == worktree.base_commit
                and isinstance(structured.get("gates"), list)
                and structured.get("gates")
            ):
                source = step
                break
    if source is None:
        raise ValueError("result approval requires a completed validate step")

    result = source.result if isinstance(source.result, dict) else {}
    manifest = result.get("structured_output")
    if not isinstance(manifest, dict):
        raise ValueError("result approval requires structured validation output")
    if (
        manifest.get("result_commit") != worktree.result_commit
        or manifest.get("base_commit") != worktree.base_commit
    ):
        raise ValueError("retained result does not match the finalized validation evidence")
    gates = manifest.get("gates")
    if (
        not isinstance(gates, list)
        or not gates
        or any(not isinstance(gate, dict) or gate.get("exit_code") != 0 for gate in gates)
    ):
        raise ValueError("result approval requires passing trusted gates")

    review_evidence: dict[str, Any] | None = None
    review_evidence_hash: str | None = None
    if review_steps and review is None:
        raise ValueError("result approval requires the configured review step to complete")
    if review is not None:
        review_result = review.result if isinstance(review.result, dict) else {}
        review_manifest = review_result.get("structured_output")
        if not isinstance(review_manifest, dict):
            raise ValueError("result approval requires structured review output")
        if (
            review_manifest.get("base_commit") != worktree.base_commit
            or review_manifest.get("result_commit") != worktree.result_commit
            or review_manifest.get("diff_hash") != worktree.diff_hash
        ):
            raise ValueError("review evidence does not match the retained result")
        verdict = review_manifest.get("verdict")
        if verdict not in {"pass", "pass_with_warnings"}:
            raise ValueError("result approval requires a passing review verdict")
        findings = review_manifest.get("findings", [])
        if not isinstance(findings, list) or any(
            not isinstance(finding, dict) or finding.get("severity") in {"error", "blocker"}
            for finding in findings
        ):
            raise ValueError("passing review evidence contains blocking findings")
        warnings = _review_warnings(findings)
        review_evidence_hash = envelope_hash(review_manifest)
        review_evidence = {
            "schema_version": review_manifest.get("schema_version"),
            "verdict": verdict,
            "review_kind": review_manifest.get("review_kind"),
            "risk": review_manifest.get("risk"),
            "base_commit": review_manifest.get("base_commit"),
            "result_commit": review_manifest.get("result_commit"),
            "diff_hash": review_manifest.get("diff_hash"),
            "warnings": warnings,
            "evidence_hash": review_evidence_hash,
        }

    report_hash = manifest.get("report_hash")
    if manifest.get("result_kind") == "report":
        from vuzol.research.report import TaskReport

        document = TaskReport.model_validate(
            execute.result.get("structured_output") if execute and execute.result else None
        ).model_dump(mode="json")
        if (
            envelope_hash(document) != report_hash
            or manifest.get("report") != document
            or review is None
            or not isinstance(review.result, dict)
            or review.result["structured_output"].get("report_hash") != report_hash
        ):
            raise ValueError("report evidence changed after validation/review")

    review_result = review.result if review and isinstance(review.result, dict) else {}
    execute_result = execute.result if execute and isinstance(execute.result, dict) else {}
    static_build_evidence: dict[str, Any] | None = None
    if build_steps:
        if build is None or not isinstance(build.result, dict):
            raise ValueError("result approval requires the configured static build to complete")
        build_result = build.result
        if build_result.get("status") == "built":
            if build_result.get("source_commit") != worktree.result_commit or not isinstance(
                build_result.get("artifact_hash"), str
            ):
                raise ValueError("static build evidence does not match the retained result")
            static_build_evidence = {
                key: build_result[key]
                for key in (
                    "source_commit",
                    "source_directory",
                    "entrypoint",
                    "artifact_hash",
                    "files",
                    "bytes",
                    "gate",
                )
                if key in build_result
            }
        elif build_result.get("status") != "skipped":
            raise ValueError("static build did not produce a publishable result")
    artifact_evidence: dict[str, Any] | None = None
    if artifact_steps:
        if artifact_step is None or not isinstance(artifact_step.result, dict):
            raise ValueError("result approval requires artifact production to complete")
        artifact_result = artifact_step.result
        status = artifact_result.get("status")
        if status == "produced":
            artifacts = artifact_result.get("artifacts")
            if (
                artifact_result.get("source_commit") != worktree.result_commit
                or not isinstance(artifacts, list)
                or not artifacts
                or not _trusted_artifact_records(artifacts)
            ):
                raise ValueError("artifact evidence does not match the retained result")
            artifact_evidence = {
                "source_commit": worktree.result_commit,
                "artifacts": artifacts,
                "evidence_hash": envelope_hash(artifact_result),
            }
        elif status != "skipped":
            raise ValueError("artifact production did not produce trusted evidence")
    agent_checks = _agent_checks(execute_result)
    summary = None
    for candidate in (execute_result.get("implementation_summary"),):
        if isinstance(candidate, str) and candidate.strip():
            summary = " ".join(candidate.split()).strip()
            break
    no_change = manifest.get("no_change") is True
    raw_reason = manifest.get("no_change_reason")
    reason = raw_reason[:2_000] if isinstance(raw_reason, str) else ""
    outputs = outputs_summary(manifest.get("outputs"))
    if no_change:
        from vuzol.leadership.work_kind import PROOF_KEY, proof_summary

        proven = proof_summary(manifest.get(PROOF_KEY))
        if proven is not None:
            summary = f"Файлы проекта не менялись. {proven}"
        elif outputs is not None:
            summary = (
                "Файлы проекта не менялись. Обновлены данные в /data/outputs: "
                f"новых файлов {outputs['added']}, изменённых {outputs['modified']}."
            )
        else:
            summary = "Изменений не потребовалось."
        if reason:
            summary += f" Объяснение исполнителя: {reason}"
    elif summary is None:
        changed_files = manifest.get("changed_files")
        changed_count = len(changed_files) if isinstance(changed_files, list) else 0
        summary = f"Изменено файлов: {changed_count}. Результат прошёл все настроенные проверки."
    return {
        "agent_checks": agent_checks,
        "gates": gates,
        "report_hash": report_hash,
        "summary": summary[:2_000],
        **({"no_change": True, "no_change_reason": reason} if no_change else {}),
        "changed_files": tuple(
            str(path) for path in manifest.get("changed_files", []) if isinstance(path, str)
        ),
        "validation_evidence_hash": envelope_hash(manifest),
        "review_evidence": review_evidence,
        "review_evidence_hash": review_evidence_hash,
        "static_build_evidence": static_build_evidence,
        "artifact_evidence": artifact_evidence,
    }


def _trusted_artifact_records(artifacts: list[object]) -> bool:
    if len(artifacts) > 40:
        return False
    for artifact in artifacts:
        if not isinstance(artifact, dict):
            return False
        artifact_id = artifact.get("artifact_id")
        artifact_type = artifact.get("artifact_type")
        content_hash = artifact.get("content_hash")
        size_bytes = artifact.get("size_bytes")
        try:
            uuid.UUID(artifact_id if isinstance(artifact_id, str) else "")
        except ValueError:
            return False
        if (
            not isinstance(artifact_type, str)
            or not artifact_type
            or len(artifact_type) > 100
            or not isinstance(content_hash, str)
            or len(content_hash) != 64
            or any(character not in "0123456789abcdef" for character in content_hash)
            or not isinstance(size_bytes, int)
            or isinstance(size_bytes, bool)
            or size_bytes < 0
        ):
            return False
    return True


def _agent_checks(execute_result: dict[str, Any]) -> list[dict[str, str | None]]:
    """Copy bounded provider claims without treating them as validation evidence."""

    structured = execute_result.get("structured_output")
    raw = structured.get("agent_checks") if isinstance(structured, dict) else None
    if not isinstance(raw, list):
        return []
    allowed_statuses = {"passed", "failed", "not_run", "unavailable"}
    checks: list[dict[str, str | None]] = []
    for item in raw[:12]:
        if not isinstance(item, dict):
            continue
        name = item.get("name")
        status = item.get("status")
        detail = item.get("detail")
        if (
            not isinstance(name, str)
            or not name.strip()
            or len(name) > 100
            or status not in allowed_statuses
            or (detail is not None and (not isinstance(detail, str) or len(detail) > 500))
        ):
            continue
        checks.append(
            {
                "name": " ".join(name.split()),
                "status": str(status),
                "detail": (
                    " ".join(detail.split()) if isinstance(detail, str) and detail.strip() else None
                ),
            }
        )
    return checks


def _review_warnings(findings: list[object]) -> list[dict[str, str | int | None]]:
    """Copy bounded approval-visible warnings from hash-bound review evidence."""

    warnings: list[dict[str, str | int | None]] = []
    for item in findings[:12]:
        if not isinstance(item, dict) or item.get("severity") != "warning":
            continue
        classification = item.get("classification")
        summary = item.get("summary")
        path = item.get("path")
        line = item.get("line")
        if (
            not isinstance(classification, str)
            or not classification.strip()
            or not isinstance(summary, str)
            or not summary.strip()
            or (path is not None and not isinstance(path, str))
            or (line is not None and (not isinstance(line, int) or isinstance(line, bool)))
        ):
            continue
        warnings.append(
            {
                "classification": " ".join(classification.split())[:100],
                "summary": " ".join(summary.split())[:500],
                "path": " ".join(path.split())[:500] if isinstance(path, str) else None,
                "line": line,
            }
        )
    return warnings
