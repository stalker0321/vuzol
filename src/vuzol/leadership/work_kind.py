"""What counts as proof that a plan item is done, by the kind of its work.

``code`` keeps its contract: a commit, the project's checks and a review. The other kinds
may leave the repository untouched, so each needs at least one observation the system
recorded itself: a receipt of ``/data/outputs``, a detached run that finished, or a server
operation the host runner carried out. What a worker says about its own result is never one.
"""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import PurePosixPath
from typing import Any, Literal, get_args

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from vuzol.execution.data_outputs import step_receipt
from vuzol.ops.server_ops import can_propose_server_ops, server_op_in_scope
from vuzol.storage.models import (
    DetachedRun,
    MaterializationLink,
    PlanRevisionItem,
    Run,
    ServerOpRequest,
    Step,
    WorkPackage,
    Worktree,
)
from vuzol.storage.types import StepStatus, WorkKind, WorktreeDeliveryState

PROOF_SCHEMA = "work-proof.v1"
PROOF_KEY = "work_proof"
# It travels in review and goal prompts, where one context item holds 20,000 characters.
PROOF_CHARS = 12_000
# The model-facing spelling of the enum: strict JSON schemas take it inline.
WorkKindName = Literal["code", "data", "experiment", "ops"]

_OBSERVED_RUNS = 5
_OBSERVED_OPS = 5
_LISTED_FILES = 10
_OP_OUTPUT_CHARS = 1_500
_METRICS_NAME = re.compile(r"metric|eval|result|score|loss|summary|report", re.IGNORECASE)
_METRICS_SUFFIXES = frozenset({".csv", ".json", ".jsonl", ".md", ".tsv", ".txt", ".yaml", ".yml"})
_BROKEN_DATABASE = frozenset({"unreadable", "not a SQLite database"})

LABELS: dict[WorkKind, str] = {
    WorkKind.CODE: "💻 код",
    WorkKind.DATA: "📊 данные",
    WorkKind.EXPERIMENT: "🧪 эксперимент",
    WorkKind.OPS: "🛠 операция на сервере",
}
# What the owner's plan card promises instead of a code review.
_PROOF_NOTES: dict[WorkKind, str] = {
    WorkKind.DATA: "готовность подтвердят записанные файлы или прогон",
    WorkKind.EXPERIMENT: "готовность подтвердят метрики или прогон",
    WorkKind.OPS: "готовность подтвердит журнал операции",
}

# --- the kind of one item -------------------------------------------------------------------


def parse_work_kind(raw: object) -> WorkKind:
    """Absent and the pre-B2 values (``coding``, ``research``, ``scout``) keep the code contract."""
    if isinstance(raw, str) and raw in set(WorkKind):
        return WorkKind(raw)
    return WorkKind.CODE


def payload_work_kind(payload: Mapping[str, Any]) -> WorkKind:
    """The kind the compiler wrote into a step; an unknown one is an error, never ``code``."""
    raw = payload.get("work_kind")
    return WorkKind.CODE if raw is None else WorkKind(raw)


async def task_work_kind(session: AsyncSession, task_id: uuid.UUID) -> WorkKind:
    """The kind of the approved plan item a task was made from."""
    return parse_work_kind(
        await session.scalar(
            select(PlanRevisionItem.work_kind)
            .join(
                MaterializationLink,
                MaterializationLink.plan_revision_item_id == PlanRevisionItem.id,
            )
            .where(MaterializationLink.task_id == task_id)
        )
    )


def available_work_kinds(project_id: str, node_ids: Iterable[str] = ()) -> tuple[WorkKind, ...]:
    """Without a server operation to propose, an ``ops`` item could never be proven."""
    operable = can_propose_server_ops(project_id, node_ids)
    return tuple(kind for kind in WorkKind if kind is not WorkKind.OPS or operable)


def card_label(kind: WorkKind) -> str | None:
    """The plan card's words for the kind; ordinary code work needs none."""
    note = _PROOF_NOTES.get(kind)
    return None if note is None else f"{LABELS[kind]} · {note}"


# --- the policy -----------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class WorkProof:
    kind: WorkKind
    observations: tuple[dict[str, Any], ...] = ()
    # Why the observations do not prove the work; the next attempt reads it.
    problem: str | None = None

    @property
    def satisfied(self) -> bool:
        return self.problem is None and bool(self.observations)

    def as_payload(self) -> dict[str, Any]:
        return {
            "schema_version": PROOF_SCHEMA,
            "work_kind": self.kind.value,
            "observations": _fitted(self.observations),
        }


def _fitted(observations: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Cut details of the oldest observations first; every one keeps its identity."""
    fitted = [dict(item) for item in observations]
    for key in ("files", "output", "command"):
        for item in reversed(fitted):
            if len(json.dumps(fitted)) <= PROOF_CHARS:
                return fitted
            if key in item and not (key == "files" and item["source"] == "outputs"):
                del item[key]
    return fitted


def assess_proof(
    kind: WorkKind,
    *,
    receipt: Mapping[str, Any] | None = None,
    runs: Sequence[DetachedRun] = (),
    server_ops: Sequence[ServerOpRequest] = (),
) -> WorkProof:
    """Judge recorded facts only. ``code`` is proven by its commit and never comes here."""
    if kind is WorkKind.CODE:
        return WorkProof(kind, problem="code is proven by its commit, checks and review")
    if kind is WorkKind.OPS:
        return _assess_ops(server_ops)
    delivered = _sound_files(receipt)
    observed = [run_observation(run, receipt) for run in runs if run_delivered(run)]
    proven = bool(delivered) and (
        kind is WorkKind.DATA or any(_is_metrics(entry) for entry in delivered)
    )
    if proven:
        assert receipt is not None
        observed.insert(
            0,
            {
                "source": "outputs",
                "added": receipt.get("added", 0),
                "modified": receipt.get("modified", 0),
                "files": [_file_facts(entry) for entry in delivered[:_LISTED_FILES]],
            },
        )
    if observed:
        return WorkProof(kind, tuple(observed))
    if kind is WorkKind.EXPERIMENT and delivered:
        return WorkProof(
            kind,
            problem=(
                "files were written to /data/outputs, but none of them records the experiment's "
                "results; write metrics.json with the measured values next to config.json"
            ),
        )
    return WorkProof(
        kind,
        problem=(
            "the system recorded no new or changed non-empty file in /data/outputs and no "
            "completed detached run for this item; write the results to /data/outputs, or state "
            "the exact blocker (command and error) that prevents it"
        ),
    )


def _assess_ops(server_ops: Sequence[ServerOpRequest]) -> WorkProof:
    finished = sorted(
        (
            op
            for op in server_ops
            if op.state in {"succeeded", "failed"}
            and op.finished_at
            and server_op_in_scope(op.project_id, op.op_id)
        ),
        key=lambda op: op.finished_at or datetime.min.replace(tzinfo=UTC),
        reverse=True,
    )
    observations = tuple(op_observation(op) for op in finished)
    if not finished:
        problem = "no server operation of this goal has finished since the plan was made"
    elif finished[0].state != "succeeded":
        # A restart that worked is no result once the probe after it failed.
        problem = f"the latest server operation ({finished[0].op_id}) failed"
    else:
        return WorkProof(WorkKind.OPS, observations)
    return WorkProof(WorkKind.OPS, observations, problem)


def _sound_files(receipt: Mapping[str, Any] | None) -> list[Mapping[str, Any]]:
    """Files this work added or changed that hold something."""
    if receipt is None or receipt.get("changed") is not True:
        return []
    return [
        entry
        for entry in receipt.get("files", [])
        if isinstance(entry, Mapping)
        and entry.get("change") in {"added", "modified"}
        and entry.get("size")
        and not _empty_database(entry.get("sqlite_rows"))
        and not PurePosixPath(str(entry.get("path"))).name.startswith(".vuzol-")
    ]


def _empty_database(rows: object) -> bool:
    if isinstance(rows, Mapping):
        return not any(rows.values())
    return isinstance(rows, str) and rows in _BROKEN_DATABASE


def _is_metrics(entry: Mapping[str, Any]) -> bool:
    path = PurePosixPath(str(entry.get("path")))
    return path.suffix.lower() in _METRICS_SUFFIXES and bool(_METRICS_NAME.search(path.name))


def _file_facts(entry: Mapping[str, Any]) -> dict[str, Any]:
    return {
        key: entry[key]
        for key in ("path", "change", "size", "sha256", "lines", "sqlite_rows")
        if key in entry
    }


def run_delivered(run: DetachedRun) -> bool:
    """It ended by itself with success, processed something, and its data came home."""
    return (
        run.state == "completed"
        and run.finished_at is not None
        and run.outputs_collected_at is not None
        # An external program need not count its work; the files it delivered are recorded.
        and (run.done_count > 0 or bool((run.artifacts or {}).get("total_files")))
    )


def run_observation(run: DetachedRun, receipt: Mapping[str, Any] | None = None) -> dict[str, Any]:
    """The run's own record, with the files a later receipt shows as written since it began."""
    written = [
        _file_facts(entry)
        for entry in (receipt or {}).get("files", [])
        if isinstance(entry, Mapping)
        and entry.get("size")
        and not PurePosixPath(str(entry.get("path"))).name.startswith(".vuzol-")
        and _written_since(entry.get("modified_at"), run.started_at)
    ]
    view: dict[str, Any] = {
        "source": "detached_run",
        "id": str(run.id),
        "title": run.title,
        "command": run.command,
        "node": run.node,
        "code_commit": run.code_commit,
        "done": run.done_count,
        "total": run.total_count,
        "errors": run.error_count,
        "note": run.progress_note,
        "checkpoint": run.checkpoint_path,
        "started_at": _iso(run.started_at),
        "finished_at": _iso(run.finished_at),
        "files": (written or _artifact_facts(run))[:_LISTED_FILES],
    }
    if run.compute_target is not None:
        view["compute"] = {
            "target": run.compute_target,
            "image": (run.compute_spec or {}).get("image"),
            "hardware_flavor": (run.compute_spec or {}).get("hardware_flavor"),
            "spent_usd": str(run.spent_usd or 0),
        }
    return {key: value for key, value in view.items() if value not in (None, [])}


def _artifact_facts(run: DetachedRun) -> list[dict[str, Any]]:
    """Hashes taken while the external job's files were downloaded."""
    record = run.artifacts or {}
    directory = str(record.get("directory", "")).removeprefix("/data/outputs/")
    return [{**entry, "path": f"{directory}/{entry['path']}"} for entry in record.get("files", [])]


def _written_since(modified_at: object, started_at: datetime | None) -> bool:
    if not isinstance(modified_at, str) or started_at is None:
        return False
    try:
        # Receipts keep whole seconds.
        return datetime.fromisoformat(modified_at) >= started_at.replace(microsecond=0)
    except (TypeError, ValueError):
        return False


def op_observation(op: ServerOpRequest) -> dict[str, Any]:
    return {
        "source": "server_op",
        "id": str(op.id),
        "op_id": op.op_id,
        "params": op.params,
        "title": op.title,
        "state": op.state,
        "finished_at": _iso(op.finished_at),
        **({"output": op.output[-_OP_OUTPUT_CHARS:]} if op.output else {}),
    }


def _iso(moment: datetime | None) -> str | None:
    return moment.astimezone(UTC).isoformat(timespec="seconds") if moment is not None else None


# --- recorded facts -------------------------------------------------------------------------


def result_proof(result: object) -> dict[str, Any] | None:
    """The well-formed proof in a validation result, if there is one."""
    proof = result.get(PROOF_KEY) if isinstance(result, Mapping) else None
    if (
        not isinstance(proof, dict)
        or proof.get("schema_version") != PROOF_SCHEMA
        or not isinstance(proof.get("observations"), list)
        or not proof["observations"]
    ):
        return None
    return proof


async def applied_observations(session: AsyncSession, goal_id: uuid.UUID) -> list[dict[str, Any]]:
    """What proved the goal's applied items, newest item first."""
    proofs = await session.scalars(
        select(Step.result[PROOF_KEY])
        .join(Run, Run.id == Step.run_id)
        .join(Worktree, Worktree.run_id == Run.id)
        .join(MaterializationLink, MaterializationLink.task_id == Run.task_id)
        .join(WorkPackage, WorkPackage.id == MaterializationLink.work_package_id)
        .where(
            WorkPackage.managed_goal_id == goal_id,
            Step.step_type == "validate",
            Step.status == StepStatus.COMPLETED,
            Worktree.delivery_state == WorktreeDeliveryState.APPLIED,
        )
        .order_by(Run.created_at.desc(), Step.ordinal.desc())
    )
    return [
        observation
        for raw in proofs
        if (proof := result_proof({PROOF_KEY: raw})) is not None
        for observation in proof["observations"]
        if isinstance(observation, dict)
    ]


async def delivered_runs(session: AsyncSession, goal_id: uuid.UUID) -> list[DetachedRun]:
    """The goal's successful detached runs, newest first."""
    rows = await session.scalars(
        select(DetachedRun)
        .where(DetachedRun.goal_id == goal_id, DetachedRun.state == "completed")
        .order_by(DetachedRun.finished_at.desc(), DetachedRun.id)
    )
    return [run for run in rows if run_delivered(run)]


async def _step_receipt_of_run(session: AsyncSession, run_id: uuid.UUID) -> dict[str, Any] | None:
    """What the run's workers delivered: a repair of the code keeps the data written before it."""
    receipts = [
        receipt
        for result in await session.scalars(
            select(Step.result)
            .where(
                Step.run_id == run_id,
                Step.step_type == "execute_code",
                Step.status == StepStatus.COMPLETED,
            )
            .order_by(Step.ordinal.desc())
        )
        if (receipt := step_receipt(result)) is not None
    ]
    if not receipts:
        return None
    latest = receipts[0]
    present = {entry["path"] for entry in latest["files"]}
    complete = latest.get("total_files") == len(latest["files"])
    for receipt in receipts:
        if receipt.get("changed") is not True:
            continue
        # A later worker may have removed the files again.
        kept = [entry for entry in receipt["files"] if not complete or entry["path"] in present]
        if _sound_files({**receipt, "files": kept}):
            return {**receipt, "files": kept}
    return latest


async def collect_proof(
    session: AsyncSession, kind: WorkKind, *, task_id: uuid.UUID, run_id: uuid.UUID
) -> WorkProof:
    """Everything recorded that can prove this task."""
    package = await session.scalar(
        select(WorkPackage)
        .join(MaterializationLink, MaterializationLink.work_package_id == WorkPackage.id)
        .where(MaterializationLink.task_id == task_id)
    )
    if kind is WorkKind.OPS:
        return await package_ops_proof(session, package)
    return assess_proof(
        kind,
        receipt=await _step_receipt_of_run(session, run_id),
        runs=await _fresh_runs(session, package),
    )


async def _fresh_runs(session: AsyncSession, package: WorkPackage | None) -> list[DetachedRun]:
    if package is None or package.managed_goal_id is None:
        return []
    used = await _used_ids(session, package.managed_goal_id)
    return [
        run
        for run in await delivered_runs(session, package.managed_goal_id)
        if str(run.id) not in used
        and run.finished_at is not None
        and run.finished_at > package.created_at
    ][:_OBSERVED_RUNS]


async def package_ops_proof(session: AsyncSession, package: WorkPackage | None) -> WorkProof:
    """Operations finished since this plan was made that no earlier item stands on."""
    if package is None or package.managed_goal_id is None:
        return assess_proof(WorkKind.OPS)
    used = await _used_ids(session, package.managed_goal_id)
    rows = await session.scalars(
        select(ServerOpRequest)
        .where(
            ServerOpRequest.goal_id == package.managed_goal_id,
            ServerOpRequest.state.in_(("succeeded", "failed")),
            ServerOpRequest.finished_at > package.created_at,
        )
        .order_by(ServerOpRequest.finished_at.desc())
    )
    fresh = [op for op in rows if str(op.id) not in used][:_OBSERVED_OPS]
    return assess_proof(WorkKind.OPS, server_ops=fresh)


async def _used_ids(session: AsyncSession, goal_id: uuid.UUID) -> set[str]:
    """One run or operation proves one item: a second item must not pass on the first one's."""
    observations = await applied_observations(session, goal_id)
    return {str(item["id"]) for item in observations if "id" in item}


# --- words ----------------------------------------------------------------------------------


def proof_summary(proof: object) -> str | None:
    """One Russian sentence for the result card: what the system saw instead of a diff."""
    checked = result_proof({PROOF_KEY: proof})
    if checked is None:
        return None
    parts = []
    for item in checked["observations"][:3]:
        if item.get("source") == "outputs":
            parts.append(
                f"данные в /data/outputs (новых файлов {item.get('added', 0)}, "
                f"изменённых {item.get('modified', 0)})"
            )
        elif item.get("source") == "detached_run":
            parts.append(f"прогон «{item.get('title')}» завершён, обработано {item.get('done')}")
        elif item.get("source") == "server_op":
            ending = "выполнена" if item.get("state") == "succeeded" else "не удалась"
            parts.append(f"операция «{item.get('title')}» {ending}")
    return f"Подтверждено системой: {'; '.join(parts)}." if parts else None


_WORKER_NOTES: dict[WorkKind, str] = {
    WorkKind.DATA: (
        "This is a data task. Its result is what you write to /data/outputs, which the system "
        "records itself; it is refused when nothing non-empty was added or changed there. Do "
        "not edit the repository just to have a change. If the data was already produced by a "
        "detached run, check it and write a summary.json with counts, coverage and known gaps."
    ),
    WorkKind.EXPERIMENT: (
        "This is an experiment task. Write its record to one directory below /data/outputs: "
        "config.json (parameters, seed, data and code version), metrics.json (measured values), "
        "a few sample outputs, and for every model or checkpoint file its path and sha256 in "
        "metrics.json. The system records these files itself and refuses the task without a "
        "metrics file. Report measured values only, also when they are bad. Change the "
        "repository only when the training or evaluation code itself has to change. If a "
        "detached run already did the work, evaluate its files and write the record."
    ),
}


def worker_note(kind: WorkKind) -> str | None:
    return _WORKER_NOTES.get(kind)


assert set(get_args(WorkKindName)) == {kind.value for kind in WorkKind}
