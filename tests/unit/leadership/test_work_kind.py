"""The proof policy: which recorded facts finish an item of each kind, and which never do."""

import json
import uuid
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import get_args

import pytest
from tests.unit.leadership.test_tool_loop import profile as lead_profile
from tests.unit.leadership.test_tool_loop import snapshot

from vuzol.config.models import Capability
from vuzol.config.settings import HardLimits
from vuzol.discussion.domain import (
    DomainError,
    canonical_plan_body,
    canonical_plan_hash,
    item_contract_dict,
    semantic_plan_hash,
)
from vuzol.discussion.sequencer import _task_draft
from vuzol.discussion.service import _plan_from_revision_body
from vuzol.leadership.card import render_goal_card
from vuzol.leadership.planning import _check_work_kinds, parse_plan_response, planner_request
from vuzol.leadership.provider_model import _prompt
from vuzol.leadership.service import plan_draft_from_payload
from vuzol.leadership.work_kind import (
    PROOF_CHARS,
    WorkKindName,
    assess_proof,
    available_work_kinds,
    card_label,
    parse_work_kind,
    payload_work_kind,
    proof_summary,
    result_proof,
    worker_note,
)
from vuzol.ops.server_ops import RemoteOpId, server_op_ids
from vuzol.storage.models import DetachedRun, ServerOpRequest
from vuzol.storage.types import EstimatedComplexity, RiskLevel, WorkKind

NOW = datetime(2026, 12, 24, 12, tzinfo=UTC)


def _file(path, **changes):
    return {
        "path": path,
        "change": "added",
        "size": 10,
        "modified_at": NOW.isoformat(),
        "sha256": "a" * 64,
        **changes,
    }


def _receipt(*files, changed=True):
    return {
        "schema_version": "outputs-receipt.v1",
        "changed": changed,
        "added": len(files),
        "modified": 0,
        "files": list(files),
    }


def _run(**changes):
    fields = {
        "id": uuid.uuid4(),
        "title": "Обучение",
        "command": ["python", "train.py"],
        "node": "local",
        "code_commit": "c" * 40,
        "state": "completed",
        "done_count": 5,
        "total_count": 5,
        "error_count": 0,
        "started_at": NOW - timedelta(hours=1),
        "finished_at": NOW,
        "outputs_collected_at": NOW,
        **changes,
    }
    return DetachedRun(**fields)


def _op(state="succeeded", minutes=0, **changes):
    fields = {
        "id": uuid.uuid4(),
        "project_id": "vuzol",
        "op_id": "disk_cleanup",
        "params": {},
        "title": "Очистка диска",
        "state": state,
        "finished_at": NOW + timedelta(minutes=minutes),
        "output": "x" * 5000,
        **changes,
    }
    return ServerOpRequest(**fields)


def test_model_facing_names_are_the_enum():
    assert set(get_args(WorkKindName)) == {kind.value for kind in WorkKind}


@pytest.mark.parametrize("kind", [WorkKind.DATA, WorkKind.EXPERIMENT, WorkKind.OPS])
def test_nothing_recorded_is_never_done(kind):
    proof = assess_proof(kind)
    assert not proof.satisfied and proof.problem


@pytest.mark.parametrize(
    "entry",
    [
        _file("rows.csv", change="unchanged"),
        _file("rows.csv", size=0),
        _file(".vuzol-progress-1.json"),
        _file("cases.sqlite", sqlite_rows={"cases": 0}),
        _file("cases.sqlite", sqlite_rows={}),
        _file("cases.sqlite", sqlite_rows="not a SQLite database"),
        _file("cases.sqlite", sqlite_rows="unreadable"),
    ],
)
def test_hollow_files_prove_no_data(entry):
    assert not assess_proof(WorkKind.DATA, receipt=_receipt(entry)).satisfied


def test_data_is_proven_by_a_file_or_a_run():
    receipt = _receipt(_file("cases.sqlite", sqlite_rows={"cases": 7}))
    (seen,) = assess_proof(WorkKind.DATA, receipt=receipt).observations
    assert seen["source"] == "outputs"
    assert seen["files"][0]["sqlite_rows"] == {"cases": 7}
    unchanged = _receipt(_file("rows.csv", change="unchanged"), changed=False)
    proof = assess_proof(WorkKind.DATA, receipt=unchanged, runs=[_run()])
    assert proof.satisfied
    # The run wrote the file before this task began: it is listed with the run.
    assert [item["path"] for item in proof.observations[0]["files"]] == ["rows.csv"]


@pytest.mark.parametrize(
    "changes",
    [
        {"state": "running"},
        {"state": "failed"},
        {"state": "cancelled"},
        {"state": "stalled"},
        {"done_count": 0},
        {"outputs_collected_at": None},
    ],
)
def test_unfinished_or_empty_run_proves_nothing(changes):
    for kind in (WorkKind.DATA, WorkKind.EXPERIMENT):
        assert not assess_proof(kind, runs=[_run(**changes)]).satisfied


def test_experiment_needs_measured_results():
    samples = assess_proof(WorkKind.EXPERIMENT, receipt=_receipt(_file("model.pt")))
    assert not samples.satisfied and "metrics.json" in str(samples.problem)
    record = _receipt(_file("run1/metrics.json"), _file("run1/model.pt"))
    (seen,) = assess_proof(WorkKind.EXPERIMENT, receipt=record).observations
    assert [item["sha256"] for item in seen["files"]] == ["a" * 64] * 2
    assert assess_proof(WorkKind.EXPERIMENT, runs=[_run()]).satisfied


def test_operation_is_judged_by_its_latest_outcome():
    proof = assess_proof(WorkKind.OPS, server_ops=[_op("failed", -5), _op()])
    assert proof.satisfied and len(proof.observations[0]["output"]) == 1500
    assert not assess_proof(WorkKind.OPS, server_ops=[_op(minutes=-5), _op("failed")]).satisfied
    pending = [_op("proposed", finished_at=None), _op("running", finished_at=None)]
    assert not assess_proof(WorkKind.OPS, server_ops=pending).satisfied
    # Data does not prove an operation, and an operation does not prove data.
    assert not assess_proof(WorkKind.OPS, receipt=_receipt(_file("a.csv")), runs=[_run()]).satisfied
    assert not assess_proof(WorkKind.DATA, server_ops=[_op()]).satisfied


def test_only_an_operation_on_a_node_proves_work_of_another_project():
    remote = _op(
        project_id="ua-vpn",
        op_id="remote_restart_service",
        params={"node": "vps-ua", "service": "wg-quick@wg0"},
    )
    proof = assess_proof(WorkKind.OPS, server_ops=[remote])
    assert proof.satisfied and proof.observations[0]["params"]["node"] == "vps-ua"
    remote.state = "failed"
    assert not assess_proof(WorkKind.OPS, server_ops=[remote]).satisfied
    assert not assess_proof(WorkKind.OPS, server_ops=[_op(project_id="ua-vpn")]).satisfied


def test_code_is_not_proven_here():
    receipt = _receipt(_file("metrics.json"))
    assert not assess_proof(WorkKind.CODE, receipt=receipt, runs=[_run()]).satisfied


def test_summary_and_shape_of_the_stored_proof():
    receipt = _receipt(_file("metrics.json"))
    proof = assess_proof(WorkKind.EXPERIMENT, receipt=receipt, runs=[_run()]).as_payload()
    assert result_proof({"work_proof": proof}) == proof
    summary = proof_summary(proof)
    assert summary is not None and "новых файлов 1" in summary and "«Обучение»" in summary
    for broken in (None, {}, {**proof, "observations": []}, {**proof, "schema_version": "v0"}):
        assert result_proof({"work_proof": broken}) is None
        assert proof_summary(broken) is None


def test_stored_proof_is_bounded_and_keeps_every_identity():
    # Cyrillic takes six characters each once escaped.
    ops = [_op(minutes=-n, output="ж" * 5000) for n in range(5)]
    payload = assess_proof(WorkKind.OPS, server_ops=ops).as_payload()
    assert len(json.dumps(payload["observations"])) <= PROOF_CHARS
    assert [item["id"] for item in payload["observations"]] == [str(op.id) for op in ops]
    assert "output" in payload["observations"][0]
    many = _receipt(*(_file(f"{n:03}" + "p" * 200) for n in range(40)))
    runs = [_run(finished_at=NOW) for _ in range(5)]
    payload = assess_proof(WorkKind.DATA, receipt=many, runs=runs).as_payload()
    assert len(json.dumps(payload["observations"])) <= PROOF_CHARS
    assert len(payload["observations"]) == 6 and payload["observations"][0]["files"]


def test_kinds_are_read_strictly_from_steps_and_leniently_from_old_rows():
    assert [parse_work_kind(raw) for raw in (None, "coding", "research")] == [WorkKind.CODE] * 3
    assert payload_work_kind({}) is WorkKind.CODE
    assert payload_work_kind({"work_kind": "ops"}) is WorkKind.OPS
    with pytest.raises(ValueError, match="deploy"):
        payload_work_kind({"work_kind": "deploy"})
    assert worker_note(WorkKind.CODE) is None
    assert "metrics.json" in str(worker_note(WorkKind.EXPERIMENT))
    assert card_label(WorkKind.CODE) is None and "данные" in str(card_label(WorkKind.DATA))


def _item(**changes):
    return {
        "local_id": "first",
        "summary": "Collect",
        "goal": "Collect the cases",
        "allowed_scope": "/data/outputs",
        "expected_outcome": "Seven cases",
        "completion_criteria": ["seven rows"],
        "dependencies": [],
        **changes,
    }


def _payload(*items):
    return {"plan": {"title": "Cases", "items": list(items)}}


@pytest.mark.parametrize("kind", list(WorkKind))
def test_planner_kind_survives_to_the_stored_revision(kind):
    parsed = parse_plan_response(_payload(_item(work_kind=kind.value)), [])
    draft = plan_draft_from_payload(parsed)
    assert draft.items[0].work_kind is kind
    body = canonical_plan_body(draft, (uuid.uuid4(),))
    assert body["items"][0].get("work_kind") == (None if kind is WorkKind.CODE else kind.value)
    assert _plan_from_revision_body(body).items[0].work_kind is kind


def test_planner_may_omit_the_kind_but_not_invent_one():
    parsed = parse_plan_response(_payload(_item()), [])
    assert parsed["plan"]["items"][0]["work_kind"] == "code"
    with pytest.raises(ValueError, match="work_kind"):
        parse_plan_response(_payload(_item(work_kind="deploy")), [])
    with pytest.raises(DomainError):
        plan_draft_from_payload(_payload(_item(work_kind="deploy")))


def test_operations_are_planned_only_where_they_can_run():
    items = [_item(work_kind="ops")]
    _check_work_kinds(items, available_work_kinds("vuzol"))
    _check_work_kinds(items, available_work_kinds("ua-vpn", ["vps-ua"]))
    with pytest.raises(DomainError, match="first: work_kind ops is not available"):
        _check_work_kinds(items, available_work_kinds("demo"))
    # A connected node that no runbook names proves nothing either.
    assert WorkKind.OPS not in available_work_kinds("demo", ["workstation"])


def test_prompts_explain_the_kinds_a_project_has():
    def planner(project_id, *nodes):
        kinds = [kind.value for kind in available_work_kinds(project_id, nodes)]
        data = {"work_kinds": kinds}
        limits = HardLimits()
        plan_profile = lead_profile()
        return planner_request(uuid.uuid4(), data, (), plan_profile, limits, 60).original_input

    assert "experiment: training" in planner("demo") and "ops: exactly" not in planner("demo")
    assert "ops: exactly" in planner("vuzol") and "ops: exactly" in planner("demo", "gcp")
    assert "disk_cleanup" in server_op_ids("vuzol")
    assert set(server_op_ids("demo")) == set(get_args(RemoteOpId))
    lead = {name: _prompt(replace(snapshot(), project_id=name)) for name in ("demo", "vuzol")}
    assert all("start_blocked detached_run_active" in text for text in lead.values())
    assert "ops_proof_missing" in lead["vuzol"] and "ops_proof_missing" not in lead["demo"]


def test_code_items_keep_their_hashes_and_other_kinds_change_them():
    ids = (uuid.uuid4(),)
    plans = {
        kind: plan_draft_from_payload(_payload(_item(**changes)))
        for kind, changes in {
            "absent": {},
            "code": {"work_kind": "code"},
            "data": {"work_kind": "data"},
        }.items()
    }
    bodies = {kind: canonical_plan_hash(canonical_plan_body(p, ids)) for kind, p in plans.items()}
    meaning = {kind: semantic_plan_hash(plan) for kind, plan in plans.items()}
    for hashes in (bodies, meaning):
        assert hashes["absent"] == hashes["code"] != hashes["data"]


def test_passed_item_cannot_change_its_kind_and_old_rows_still_match():
    def contract(kind):
        row = SimpleNamespace(**_item(), work_kind=kind)
        assert item_contract_dict(row) == item_contract_dict({**_item(), "work_kind": kind})
        return item_contract_dict(row)

    assert contract(None) == contract("coding") == contract("code") == contract(WorkKind.CODE)
    assert contract("data") != contract("code") != contract("ops") != contract("data")


def _row(kind, **changes):
    fields = {
        "work_kind": kind,
        "allowed_scope": "/data/outputs",
        "out_of_scope": [],
        "dependencies": [],
        "trusted_checks": [],
        "goal": "Collect",
        "summary": "Collect",
        "expected_outcome": "Cases",
        "completion_criteria": ["rows"],
        "suggested_risk": RiskLevel.LOW,
        "estimated_complexity": EstimatedComplexity.SMALL,
        **changes,
    }
    return SimpleNamespace(**fields)


def test_task_names_its_kind_and_an_operation_cannot_edit():
    code = _task_draft("vuzol", _row("code"))
    assert code == _task_draft("vuzol", _row(None))
    data = _task_draft("vuzol", _row("data"))
    assert data.constraints[-1] == "Work kind: data"
    assert data.required_capabilities == code.required_capabilities
    ops = _task_draft("vuzol", _row("ops"))
    assert ops.required_capabilities == {Capability.REPOSITORY_READ}
    # A contract already at the limit is not broken by the extra line.
    full = _task_draft("vuzol", _row("data", out_of_scope=["x"] * 19))
    assert len(full.constraints) == 20


def test_finished_goal_names_work_that_is_not_code():
    done = {"status": "completed", "goal": "Collect"}
    view = {"lifecycle": "completed", "progress": [done, {**done, "work_kind": "data"}]}
    text = render_goal_card(view)
    assert "• Collect" in text and "• 📊 данные: Collect" in text
