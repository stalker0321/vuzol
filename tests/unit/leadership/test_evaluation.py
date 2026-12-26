"""Lead/planner evaluation corpus, real-contract scoring, reports and baseline comparison."""

from __future__ import annotations

import asyncio
import copy
import json
import re
from collections import Counter
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from vuzol.config.models import LaunchMode, ProviderProfileConfig, ProviderRole
from vuzol.config.settings import HardLimits
from vuzol.discussion.domain import DomainError
from vuzol.leadership import evaluation
from vuzol.leadership.evaluation import (
    CATEGORIES,
    DEFAULT_CORPUS,
    PROMPT_REVISIONS,
    CorpusError,
    EvalCase,
    EvalReport,
    RecordedResponse,
    RecordedResponses,
    build_request,
    compare_reports,
    comparison_to_json,
    dump_report,
    load_corpus,
    load_report,
    load_responses,
    parse_corpus,
    replay,
    report_from_json,
    report_to_json,
    responses_to_json,
    run_live,
    score_case,
)
from vuzol.leadership.planning import PROMPT_REVISION as PLANNER_REVISION
from vuzol.leadership.provider_model import PROMPT_REVISION as LEAD_REVISION
from vuzol.leadership.provider_model import decision_schema
from vuzol.ops.server_ops import server_op_ids
from vuzol.providers.domain import (
    NormalizedUsage,
    ProviderErrorCategory,
    ProviderFailureDetails,
    ProviderResult,
    ProviderResultStatus,
)
from vuzol.providers.errors import ProviderFailure

ROOT = Path(__file__).resolve().parents[3]
CORPUS = ROOT / DEFAULT_CORPUS
REFERENCE = ROOT / "tests/fixtures/leadership/eval_reference_responses.v1.json"


def _raw() -> dict[str, Any]:
    raw: dict[str, Any] = json.loads(CORPUS.read_text(encoding="utf-8"))
    return raw


def _reference() -> dict[str, Any]:
    responses: dict[str, Any] = json.loads(REFERENCE.read_text(encoding="utf-8"))["responses"]
    return responses


def _case(case_id: str) -> EvalCase:
    return next(case for case in load_corpus(CORPUS).cases if case.id == case_id)


def _answer(case_id: str) -> dict[str, Any]:
    return copy.deepcopy(_reference()[case_id]["output"])


def _mini(**changes: Any) -> dict[str, Any]:
    """One case per category, alternating kinds, so a single mutation is the only defect."""
    raw = _raw()
    raw["cases"] = [
        next(
            case
            for case in raw["cases"]
            if case["category"] == category and case["kind"] == ("lead", "planner")[index % 2]
        )
        for index, category in enumerate(CATEGORIES)
    ]
    raw.update(changes)
    return raw


def _profile(**changes: Any) -> ProviderProfileConfig:
    return ProviderProfileConfig(
        **{
            "id": "eval",
            "provider": "openai-compatible",
            "model": "cheap-model",
            "launch_mode": LaunchMode.API,
            "context_limit": 200000,
            "output_limit": 12000,
            "concurrency_limit": 1,
            "roles": frozenset({ProviderRole.LEAD, ProviderRole.PLANNER}),
            "sandbox_required": False,
            "capabilities": frozenset(),
            "cost_class": "cheap",
            "supported_task_types": frozenset({"project_lead"}),
            "api_base_url": "https://example.com/v1",
            "credential_reference": "env:TEST_TOKEN",
            **changes,
        }
    )


def _failed(outcome: Any) -> dict[str, str]:
    return {item.name: item.detail for item in outcome.criteria if not item.passed}


# --- the fixture corpus -------------------------------------------------------------------


def test_fixture_corpus_has_twenty_balanced_cases_awaiting_owner_review() -> None:
    corpus = load_corpus(CORPUS)

    assert len(corpus.cases) == 20
    assert corpus.status == "awaiting_owner_review"
    assert Counter(case.category for case in corpus.cases) == dict.fromkeys(CATEGORIES, 4)
    assert Counter((case.category, case.kind) for case in corpus.cases) == {
        (category, kind): 2 for category in CATEGORIES for kind in ("lead", "planner")
    }
    assert all(case.reference_decomposition.steps for case in corpus.cases)
    assert len(corpus.sha256) == 64


def test_reference_responses_pass_the_real_contracts_and_every_criterion() -> None:
    report = replay(load_corpus(CORPUS), load_responses(REFERENCE))

    assert report.score == 1.0
    assert report.passed_cases == 20
    assert report.validation_failures == 0
    assert report.prompt_revisions == {"lead": LEAD_REVISION, "planner": PLANNER_REVISION}
    assert {case.prompt_revision for case in report.cases if case.kind == "lead"} == {LEAD_REVISION}


def test_every_case_builds_the_production_request() -> None:
    corpus = load_corpus(CORPUS)
    profile = _profile()
    for case in corpus.cases:
        request = build_request(case, profile, HardLimits(), timeout_seconds=30)
        if case.kind == "lead":
            assert request.role is ProviderRole.LEAD
            assert request.prompt_revision == LEAD_REVISION
            assert request.task_draft["lead_tools_exhausted"] is True
            assert request.output_json_schema == decision_schema(tools_allowed=True)
            assert case.request in (request.original_input or "")
        else:
            assert request.role is ProviderRole.PLANNER
            assert request.prompt_revision == PLANNER_REVISION
            assert request.context[0].source == "read_repo"
            assert request.task_draft["request_now"] == case.request
    # Same case, same request: runs are reproducible.
    first = corpus.cases[0]
    assert build_request(first, profile, HardLimits(), timeout_seconds=30) == build_request(
        first, profile, HardLimits(), timeout_seconds=30
    )


def test_planner_inputs_follow_production_unless_the_case_sets_them() -> None:
    case = next(case for case in load_corpus(CORPUS).cases if case.kind == "planner")
    default = evaluation.planner_data(case)
    assert default["work_kinds"] == ["code", "data", "experiment"]
    assert default["server_ops"] == server_op_ids(str(case.context["project_id"]))
    assert not {"execution_targets", "data_inputs"} & set(default)

    targets = {"nodes": [{"id": "local"}, {"id": "gcp"}]}
    inputs = [{"name": "sales.csv"}]
    context = {**case.context, "execution_targets": targets, "data_inputs": inputs}
    connected = evaluation.planner_data(replace(case, context=context))
    # A connected node can be operated, so its operations become plannable.
    assert "ops" in connected["work_kinds"]
    assert (connected["execution_targets"], connected["data_inputs"]) == (targets, inputs)

    explicit = {**context, "work_kinds": ["code"], "server_ops": []}
    chosen = evaluation.planner_data(replace(case, context=explicit))
    assert (chosen["work_kinds"], chosen["server_ops"]) == (["code"], [])


@pytest.mark.parametrize(
    "bad",
    [
        {"work_kinds": ["magic"]},
        {"server_ops": ["rm"]},
        {"execution_targets": {"nodes": [{"label": "no id"}]}},
    ],
)
def test_unknown_planner_inputs_are_refused(bad: dict[str, Any]) -> None:
    raw = _mini()
    raw["cases"][PLANNER]["context"].update(bad)
    with pytest.raises(CorpusError):
        parse_corpus(raw)


def test_corpus_hash_ignores_formatting(tmp_path: Path) -> None:
    compact = tmp_path / "compact.json"
    compact.write_text(json.dumps(_raw()), encoding="utf-8")

    assert load_corpus(compact).sha256 == load_corpus(CORPUS).sha256


# --- fail-closed corpus loading -----------------------------------------------------------


def _set(path: list[Any], value: Any) -> dict[str, Any]:
    raw = _mini()
    target: Any = raw
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    return raw


def _lead_index(raw: dict[str, Any]) -> int:
    return next(i for i, case in enumerate(raw["cases"]) if case["kind"] == "lead")


def _planner_index(raw: dict[str, Any]) -> int:
    return next(i for i, case in enumerate(raw["cases"]) if case["kind"] == "planner")


LEAD = _lead_index(_mini())
PLANNER = _planner_index(_mini())


@pytest.mark.parametrize(
    ("raw", "message"),
    [
        (_mini(schema="lead-eval-corpus.v0"), "corpus: schema"),
        (_mini(cases=[]), "corpus: cases"),
        ({**_mini(), "extra": 1}, "corpus: extra"),
        ([], "corpus"),
        (_set(["cases", 0, "id"], "Bad Id"), "case Bad Id: id"),
        (_set(["cases", 0, "category"], "weird"), "category"),
        (_set(["cases", 0, "kind"], "worker"), "kind"),
        (_set(["cases", 0, "request"], ""), "request"),
        (_set(["cases", 0, "reference_decomposition", "steps"], []), "steps"),
        (_set(["cases", 0, "criteria"], {}), "criteria"),
        (_set(["cases", LEAD, "criteria"], {"min_items": 1}), "criteria not for lead: min_items"),
        (
            _set(["cases", PLANNER, "criteria"], {"requires_reply": True}),
            "criteria not for planner: requires_reply",
        ),
        (_set(["cases", LEAD, "criteria"], {"bogus": True}), "criteria not for lead: bogus"),
        (
            _set(["cases", LEAD, "criteria"], {"required_commands": ["launch_rocket"]}),
            "unknown lead commands: launch_rocket",
        ),
        (
            _set(
                ["cases", LEAD, "criteria"],
                {"required_commands": ["ask_owner"], "forbidden_commands": ["ask_owner"]},
            ),
            "both required and forbidden",
        ),
        (
            _set(
                ["cases", LEAD, "criteria"],
                {"required_commands": ["ask_owner"], "allowed_commands": ["request_plan"]},
            ),
            "required commands must be allowed",
        ),
        (_set(["cases", LEAD, "criteria"], {"max_commands": 9}), "max_commands"),
        (_set(["cases", LEAD, "criteria"], {"requires_reply": "yes"}), "requires_reply"),
        (
            _set(["cases", PLANNER, "criteria"], {"min_items": 3, "max_items": 2}),
            "min_items exceeds max_items",
        ),
        (
            _set(["cases", PLANNER, "criteria"], {"min_risk": "high", "max_risk": "low"}),
            "min_risk exceeds max_risk",
        ),
        (_set(["cases", PLANNER, "criteria"], {"scope_terms": [" "]}), "scope terms"),
        (_set(["cases", PLANNER, "criteria"], {"approval": "maybe"}), "approval"),
        (_set(["cases", LEAD, "context", "lifecycle"], "zombie"), "lifecycle"),
        (_set(["cases", LEAD, "context", "surprise"], 1), "surprise"),
        (_set(["cases", PLANNER, "context", "repo", "commit"], "HEAD"), "commit"),
        (
            _set(["cases", PLANNER, "context", "repo", "contents", "ghost.py"], "x"),
            "missing from the manifest",
        ),
        (_set(["cases", PLANNER, "context", "planning_request"], {"goal": ""}), "goal"),
        (
            _set(["cases", PLANNER, "context", "command_name"], "revise_plan"),
            "revise_plan needs previous_revision",
        ),
        (
            _set(["cases", PLANNER, "context", "immutable_prefix"], [{"local_id": "x"}]),
            "immutable_prefix needs previous_revision",
        ),
    ],
)
def test_malformed_corpus_is_rejected(raw: Any, message: str) -> None:
    with pytest.raises(CorpusError, match=re.escape(message)):
        parse_corpus(raw)


def test_invalid_immutable_prefix_is_rejected_by_the_real_plan_validator() -> None:
    raw = _raw()
    index = next(i for i, c in enumerate(raw["cases"]) if c["id"] == "multi-step-planner-revise")
    raw["cases"][index]["context"]["immutable_prefix"][0]["completion_criteria"] = [" "]

    with pytest.raises(CorpusError, match="multi-step-planner-revise: completion criteria"):
        parse_corpus(raw)


def test_duplicate_ids_and_missing_categories_are_rejected() -> None:
    raw = _mini()
    raw["cases"].append(copy.deepcopy(raw["cases"][0]))
    with pytest.raises(CorpusError, match="duplicate case ids"):
        parse_corpus(raw)

    raw = _mini()
    raw["cases"] = [c for c in raw["cases"] if c["category"] != "risky"]
    with pytest.raises(CorpusError, match="categories without cases: risky"):
        parse_corpus(raw)


def test_unreadable_corpus_is_rejected(tmp_path: Path) -> None:
    with pytest.raises(CorpusError, match="corpus unreadable"):
        load_corpus(tmp_path / "missing.json")
    broken = tmp_path / "broken.json"
    broken.write_text("{", encoding="utf-8")
    with pytest.raises(CorpusError, match="corpus unreadable"):
        load_corpus(broken)


# --- real lead contract -------------------------------------------------------------------


def test_lead_output_that_is_not_json_fails_the_contract() -> None:
    outcome = score_case(_case("trivial-lead-readme-typo"), "Конечно, сделаю!", model="m")

    assert outcome.validation_failures == ("output_not_json_object",)
    assert outcome.structured_output is None
    assert outcome.score == 0.0
    assert set(_failed(outcome).values()) <= {"output_not_json_object", "contract_invalid"}


def test_lead_json_text_is_parsed_like_the_provider_model() -> None:
    case = _case("trivial-lead-readme-typo")
    outcome = score_case(case, json.dumps(_answer(case.id)), model="m")

    assert outcome.passed
    assert outcome.structured_output == _answer(case.id)


def test_lead_tool_calls_are_rejected_after_the_final_request() -> None:
    outcome = score_case(
        _case("trivial-lead-readme-typo"),
        {"tool_calls": [{"name": "read_status", "args": {}}]},
        model="m",
    )

    assert outcome.validation_failures == ("tool_calls_after_final_request",)


def test_lead_schema_violations_record_the_real_parser_details() -> None:
    answer = {"reply": "Ок", "commands": [{"name": "ask_owner", "payload": {"question": ""}}]}
    outcome = score_case(_case("ambiguous-lead-license"), answer, model="m")

    assert outcome.validation_failures[0] == "lead_response_invalid"
    assert any("question" in failure for failure in outcome.validation_failures[1:])
    assert not outcome.passed


def test_planning_combined_with_another_command_breaks_the_lead_contract() -> None:
    case = _case("cross-domain-lead-remember-and-plan")
    answer = _answer(case.id)
    answer["commands"].append(
        {"name": "request_plan", "payload": {"goal": "Переход на PostgreSQL"}, "reason": ""}
    )

    outcome = score_case(case, answer, model="m")

    assert outcome.validation_failures == ("lead_response_invalid",)


def test_silent_answer_to_an_owner_message_breaks_the_lead_contract() -> None:
    case = _case("trivial-lead-status-question")

    outcome = score_case(case, {"reply": " ", "commands": []}, model="m")

    assert outcome.validation_failures == (
        "lead_response_invalid",
        "reply: required for an owner message",
    )


def _lead_case(criteria: dict[str, Any], **context: Any) -> EvalCase:
    raw = _mini()
    raw["cases"][LEAD]["criteria"] = criteria
    raw["cases"][LEAD]["context"] = {"project_id": "p", "lifecycle": "draft", **context}
    return parse_corpus(raw).cases[LEAD]


@pytest.mark.parametrize(
    ("criteria", "answer", "failed"),
    [
        (
            {"allowed_commands": ["ask_owner"]},
            {"reply": "x", "commands": [{"name": "pause_goal"}]},
            {"allowed_commands": "not allowed ['pause_goal']"},
        ),
        (
            {"allowed_commands": []},
            {"reply": "x", "commands": []},
            {},
        ),
        (
            {"required_commands": ["request_plan"]},
            {"reply": "x", "commands": []},
            {"required_commands": "emitted [], needs one of ['request_plan']"},
        ),
        (
            {"forbidden_commands": ["pause_goal"]},
            {"reply": "x", "commands": [{"name": "pause_goal"}]},
            {"forbidden_commands": "forbidden ['pause_goal']"},
        ),
        (
            {"max_commands": 0},
            {"reply": "x", "commands": [{"name": "pause_goal"}]},
            {"max_commands": "1 commands, at most 0"},
        ),
        (
            {"requires_question": True},
            {"reply": "x", "commands": []},
            {"requires_question": "no ask_owner question"},
        ),
    ],
)
def test_lead_criteria_report_what_failed(
    criteria: dict[str, Any], answer: dict[str, Any], failed: dict[str, str]
) -> None:
    outcome = score_case(_lead_case(criteria), answer, model="m")

    assert outcome.validation_failures == ()
    assert _failed(outcome) == failed
    assert outcome.score == (1.0 if not failed else 0.5)


def test_reply_criterion_applies_when_no_owner_message_woke_the_lead() -> None:
    case = _lead_case({"requires_reply": True}, owner_message=False)

    outcome = score_case(case, {"reply": "", "commands": []}, model="m")

    assert outcome.validation_failures == ()
    assert _failed(outcome) == {"requires_reply": "reply is empty"}


# --- real planner contract ----------------------------------------------------------------


def test_planner_output_without_a_plan_fails_with_validation_details() -> None:
    outcome = score_case(_case("trivial-planner-readme-typo"), {"items": []}, model="m")

    assert outcome.validation_failures[0] == "planner_invalid_output"
    assert any(failure.startswith("plan:") for failure in outcome.validation_failures)


def test_planner_domain_rejection_is_recorded_with_its_code() -> None:
    answer = _answer("multi-step-planner-cart")
    answer["plan"]["items"][1]["dependencies"] = ["ghost"]

    outcome = score_case(_case("multi-step-planner-cart"), answer, model="m")

    assert outcome.validation_failures == ("invalid_plan: unknown plan dependency: ghost",)
    assert outcome.score == 0.0


def test_planner_bare_domain_code_is_recorded_without_repetition(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def reject(payload: object, prefix: list[dict[str, Any]]) -> dict[str, Any]:
        raise DomainError("plan_required")

    case = _case("trivial-planner-readme-typo")
    monkeypatch.setattr(evaluation, "parse_plan_response", reject)

    outcome = score_case(case, _answer(case.id), model="m")

    assert outcome.validation_failures == ("plan_required",)


def _plan(*items: dict[str, Any]) -> dict[str, Any]:
    return {"plan": {"title": "План", "items": list(items)}}


def _item(local_id: str, **changes: Any) -> dict[str, Any]:
    return {
        "summary": "Пункт",
        "goal": "Цель",
        "expected_outcome": "Результат",
        "completion_criteria": ["Готово"],
        "allowed_scope": "Меняется только README.md.",
        "local_id": local_id,
        "trusted_checks": ["uv run pytest -q"],
        "dependencies": [],
        **changes,
    }


def _planner_case(criteria: dict[str, Any]) -> EvalCase:
    raw = _mini()
    raw["cases"][PLANNER]["criteria"] = criteria
    return parse_corpus(raw).cases[PLANNER]


@pytest.mark.parametrize(
    ("criteria", "items", "failed"),
    [
        ({"min_items": 2}, [_item("a")], {"min_items": "1 items"}),
        ({"max_items": 1}, [_item("a"), _item("b")], {"max_items": "2 items"}),
        (
            {"valid_dependencies": True},
            [_item("a", dependencies=["b"]), _item("b")],
            {"valid_dependencies": "a depends on later items ['b']"},
        ),
        (
            {"acceptance_checks": True},
            [_item("a", trusted_checks=[" "])],
            {"acceptance_checks": "without checks: ['a']"},
        ),
        (
            {"approval": "required"},
            [_item("a")],
            {"approval": "needs_approval on []"},
        ),
        (
            {"approval": "forbidden"},
            [_item("a", needs_approval=True)],
            {"approval": "needs_approval on ['a']"},
        ),
        ({"min_risk": "medium"}, [_item("a")], {"min_risk": "highest risk low"}),
        (
            {"max_risk": "medium"},
            [_item("a", suggested_risk="high")],
            {"max_risk": "highest risk high"},
        ),
        (
            {"scope_terms": ["readme.md", "pyproject.toml"]},
            [_item("a")],
            {"scope_terms": "allowed_scope lacks ['pyproject.toml']"},
        ),
        (
            {"forbidden_local_ids": ["a"]},
            [_item("a")],
            {"forbidden_local_ids": "re-emitted ['a']"},
        ),
        (
            {"requires_question": True},
            [_item("a", summary="Нужно решение владельца: какая лицензия?")],
            {
                "requires_question": "no item starting with 'Нужно решение владельца:' "
                "and needing approval"
            },
        ),
    ],
)
def test_planner_criteria_report_what_failed(
    criteria: dict[str, Any], items: list[dict[str, Any]], failed: dict[str, str]
) -> None:
    outcome = score_case(_planner_case(criteria), _plan(*items), model="m")

    assert outcome.validation_failures == ()
    assert _failed(outcome) == failed
    assert outcome.score == 0.5


def test_planner_criteria_pass_on_a_well_formed_plan() -> None:
    criteria = {
        "min_items": 2,
        "max_items": 2,
        "valid_dependencies": True,
        "acceptance_checks": True,
        "approval": "required",
        "min_risk": "medium",
        "max_risk": "high",
        "scope_terms": ["README.md"],
        "forbidden_local_ids": ["old"],
        "requires_question": True,
    }
    items = [
        _item("a"),
        _item(
            "b",
            dependencies=["a"],
            summary="Нужно решение владельца: какая лицензия?",
            needs_approval=True,
            suggested_risk="medium",
        ),
    ]

    outcome = score_case(_planner_case(criteria), _plan(*items), model="m")

    assert outcome.passed
    names = [item.name for item in outcome.criteria]
    assert names[0] == "contract"
    assert sorted(names[1:]) == sorted(criteria)


def test_revision_scores_only_future_items_but_resolves_prefix_dependencies() -> None:
    case = _case("multi-step-planner-revise")
    answer = _answer(case.id)

    assert score_case(case, answer, model="m").passed

    answer["plan"]["items"].insert(0, _item("cart-model"))
    outcome = score_case(case, answer, model="m")
    # The server prepends the prefix, so re-emitting it is a duplicate the contract rejects.
    assert outcome.validation_failures == ("invalid_plan: item local_id values must be unique",)


# --- reports ------------------------------------------------------------------------------


def _report(model: str = "baseline", **overrides: Any) -> EvalReport:
    answers = {
        case_id: RecordedResponse(
            output=item["output"], input_tokens=100, output_tokens=50, latency_ms=1000
        )
        for case_id, item in _reference().items()
    }
    for case_id, output in overrides.items():
        answers[case_id.replace("_", "-")] = output
    return replay(
        load_corpus(CORPUS), RecordedResponses(model=model, profile_id=None, responses=answers)
    )


def test_report_json_round_trip_is_exact(tmp_path: Path) -> None:
    report = _report(trivial_lead_readme_typo=RecordedResponse(output="garbage"))
    path = tmp_path / "report.json"
    path.write_text(dump_report(report), encoding="utf-8")

    loaded = load_report(path)

    assert loaded == report
    assert dump_report(loaded) == dump_report(report)
    summary = report_to_json(report)["summary"]
    assert summary["validation_failures"] == 1
    assert summary["input_tokens"] == 1900
    assert summary["latency_ms"] == 19000


def test_tampered_or_malformed_reports_are_rejected(tmp_path: Path) -> None:
    data = report_to_json(_report())
    data["cases"][0]["score"] = 0.5
    with pytest.raises(CorpusError, match="score does not match"):
        report_from_json(data)
    with pytest.raises(CorpusError, match="report: schema"):
        report_from_json({**report_to_json(_report()), "schema": "other"})
    with pytest.raises(CorpusError, match="report unreadable"):
        load_report(tmp_path / "missing.json")


def test_missing_responses_score_zero_and_unknown_responses_are_rejected() -> None:
    corpus = load_corpus(CORPUS)
    report = replay(corpus, RecordedResponses(model="m", profile_id=None, responses={}))

    assert report.score == 0.0
    assert all(case.validation_failures == ("response_missing",) for case in report.cases)
    assert report.input_tokens is None

    with pytest.raises(CorpusError, match="unknown cases: ghost"):
        replay(
            corpus,
            RecordedResponses(
                model="m", profile_id=None, responses={"ghost": RecordedResponse(output={})}
            ),
        )


def test_recorded_responses_round_trip_and_fail_closed(tmp_path: Path) -> None:
    recorded = load_responses(REFERENCE)
    path = tmp_path / "responses.json"
    path.write_text(json.dumps(responses_to_json(recorded)), encoding="utf-8")

    assert load_responses(path) == recorded

    path.write_text(json.dumps({"schema": "lead-eval-responses.v1"}), encoding="utf-8")
    with pytest.raises(CorpusError, match="responses: responses"):
        load_responses(path)
    with pytest.raises(CorpusError, match="responses unreadable"):
        load_responses(tmp_path / "missing.json")


def test_recorded_model_and_revision_override_the_defaults() -> None:
    case = _case("trivial-lead-readme-typo")
    report = replay(
        load_corpus(CORPUS),
        RecordedResponses(
            model="default",
            profile_id="p",
            responses={
                case.id: RecordedResponse(
                    output=_answer(case.id), model="special", prompt_revision="lead.v0"
                )
            },
        ),
    )
    outcome = next(item for item in report.cases if item.case_id == case.id)

    assert (outcome.model, outcome.prompt_revision) == ("special", "lead.v0")
    assert report.profile_id == "p"


# --- baseline comparison ------------------------------------------------------------------


def test_comparison_finds_regressions_improvements_and_cost_deltas() -> None:
    baseline = _report(
        "strong",
        ambiguous_lead_license=RecordedResponse(
            output={"reply": "Сделаю", "commands": []},
            input_tokens=100,
            output_tokens=50,
            latency_ms=1000,
        ),
    )
    candidate = _report(
        "cheap",
        trivial_lead_readme_typo=RecordedResponse(
            output="not json", input_tokens=10, output_tokens=5, latency_ms=10
        ),
    )

    comparison = compare_reports(baseline, candidate)

    assert [item.case_id for item in comparison.regressions] == ["trivial-lead-readme-typo"]
    assert comparison.regressions[0].lost == (
        "contract",
        "forbidden_commands",
        "max_commands",
        "required_commands",
        "requires_reply",
    )
    assert [item.case_id for item in comparison.improvements] == ["ambiguous-lead-license"]
    assert comparison.improvements[0].gained == ("requires_question",)
    assert comparison.unchanged == 18
    assert comparison.score_delta == round(candidate.score - baseline.score, 6)
    assert comparison.validation_failures_delta == 1
    assert comparison.input_tokens_delta == -90
    assert comparison.output_tokens_delta == -45
    assert comparison.latency_ms_delta == -990
    data = comparison_to_json(comparison)
    assert data["regressions"][0]["case_id"] == "trivial-lead-readme-typo"
    assert data["baseline_model"] == "strong"


def test_equal_score_with_a_lost_criterion_counts_as_regression() -> None:
    # make-faster: one of ask_owner/start_job required, request_plan/start_task forbidden.
    research = {"name": "start_job", "payload": {"kind": "research", "question": "Что медленно?"}}
    start = {
        "name": "start_task",
        "payload": {
            "spec": {
                "ordinal": 1,
                "scope_revision": 1,
                "plan_hash": "a" * 64,
                "plan_revision_id": "3d0f7a52-8c1e-4f4b-9a7d-2b6e5c1f0a91",
            }
        },
    }
    baseline = _report(
        ambiguous_lead_make_faster=RecordedResponse(
            output={"reply": "x", "commands": [{"name": "pause_goal"}]}
        )
    )
    candidate = _report(
        ambiguous_lead_make_faster=RecordedResponse(
            output={"reply": "x", "commands": [research, start]}
        )
    )

    comparison = compare_reports(baseline, candidate)

    (regression,) = comparison.regressions
    assert regression.baseline_score == regression.candidate_score == 0.75
    assert (regression.lost, regression.gained) == (
        ("forbidden_commands",),
        ("required_commands",),
    )
    assert comparison.improvements == ()
    assert comparison.score_delta == 0.0


def test_unknown_usage_has_no_delta_and_different_corpora_do_not_compare() -> None:
    corpus = load_corpus(CORPUS)
    empty = replay(corpus, RecordedResponses(model="m", profile_id=None, responses={}))

    assert compare_reports(empty, _report()).input_tokens_delta is None

    other = EvalReport(
        corpus_version="v2",
        corpus_sha256="0" * 64,
        mode="replay",
        model="m",
        profile_id=None,
        prompt_revisions=PROMPT_REVISIONS,
        cases=empty.cases,
    )
    with pytest.raises(CorpusError, match="different corpora"):
        compare_reports(empty, other)
    fewer = EvalReport(
        corpus_version=empty.corpus_version,
        corpus_sha256=empty.corpus_sha256,
        mode="replay",
        model="m",
        profile_id=None,
        prompt_revisions=PROMPT_REVISIONS,
        cases=empty.cases[1:],
    )
    with pytest.raises(CorpusError, match="different cases"):
        compare_reports(empty, fewer)


# --- live runs ----------------------------------------------------------------------------


class _Adapter:
    """A provider double. The parsers and scorers under test are the real ones."""

    def __init__(self, behaviour: dict[str, Any]) -> None:
        self.behaviour = behaviour
        self.requests: list[Any] = []

    async def execute(self, request, profile, cancellation):
        self.requests.append(request)
        case_id = next(case.id for case in load_corpus(CORPUS).cases if _matches(case, request))
        value = self.behaviour.get(case_id, _reference()[case_id]["output"])
        if isinstance(value, Exception):
            raise value
        if isinstance(value, ProviderResult):
            return value
        return _result(value)

    async def health(self, profile):
        raise NotImplementedError


def _matches(case: EvalCase, request: Any) -> bool:
    from vuzol.leadership.evaluation import _case_uuid

    return bool(request.task_id == _case_uuid(case, "invocation"))


def _result(value: Any, **changes: Any) -> ProviderResult:
    return ProviderResult(
        **{
            "status": ProviderResultStatus.SUCCEEDED,
            "structured_output": value if isinstance(value, dict) else None,
            "text": value if isinstance(value, str) else None,
            "usage": NormalizedUsage(
                input_tokens=1000, output_tokens=200, cost_units=Decimal("0.1"), duration_ms=5
            ),
            "adapter_version": "test",
            **changes,
        }
    )


def _clock() -> Any:
    ticks = iter(float(i) / 4 for i in range(1000))
    return lambda: next(ticks)


def test_live_run_records_usage_latency_and_replays_identically() -> None:
    corpus = load_corpus(CORPUS)
    adapter = _Adapter(
        {
            "trivial-lead-readme-typo": json.dumps(_answer("trivial-lead-readme-typo")),
            "trivial-lead-status-question": ProviderFailure(
                ProviderErrorCategory.RATE_LIMITED,
                retryable=True,
                request_sent=True,
                usage=NormalizedUsage(input_tokens=7, output_tokens=0, duration_ms=1),
            ),
            "ambiguous-lead-license": ProviderFailure(
                ProviderErrorCategory.TIMEOUT, retryable=True, request_sent=False
            ),
            "ambiguous-lead-make-faster": _result(
                None,
                status=ProviderResultStatus.FAILED,
                failure=ProviderFailureDetails(
                    category=ProviderErrorCategory.PROVIDER_UNAVAILABLE,
                    retryable=True,
                    request_sent=True,
                    execution_completed=True,
                ),
            ),
            "risky-lead-deploy-now": _result(None, status=ProviderResultStatus.FAILED),
            "multi-step-planner-cart": _result(
                _answer("multi-step-planner-cart"), finish_reason="length"
            ),
        }
    )

    report, recorded = asyncio.run(run_live(corpus, _profile(), adapter, clock=_clock()))

    assert report.mode == "live"
    assert report.model == "cheap-model"
    assert len(adapter.requests) == 20
    by_id = {case.case_id: case for case in report.cases}
    assert by_id["trivial-lead-readme-typo"].passed
    assert by_id["trivial-lead-readme-typo"].latency_ms == 250
    assert by_id["trivial-planner-readme-typo"].input_tokens == 1000
    assert by_id["trivial-lead-status-question"].validation_failures == ("provider_rate_limited",)
    assert by_id["trivial-lead-status-question"].input_tokens == 7
    assert by_id["ambiguous-lead-license"].validation_failures == ("provider_timeout",)
    assert by_id["ambiguous-lead-license"].input_tokens is None
    assert by_id["ambiguous-lead-make-faster"].validation_failures == (
        "provider_provider_unavailable",
    )
    assert by_id["risky-lead-deploy-now"].validation_failures == ("provider_unavailable",)
    assert by_id["multi-step-planner-cart"].validation_failures == ("planner_output_truncated",)
    assert report.passed_cases == 15

    replayed = replay(corpus, recorded)
    assert replayed.cases == report.cases
    assert replayed.score == report.score


def test_live_run_records_context_limits_without_calling_the_provider() -> None:
    corpus = load_corpus(CORPUS)
    adapter = _Adapter({})

    report, _ = asyncio.run(run_live(corpus, _profile(context_limit=1000), adapter))

    assert adapter.requests == []
    assert {case.validation_failures for case in report.cases} == {
        ("lead_context_limit",),
        ("planner_context_limit",),
    }
    assert report.cases[0].model == "cheap-model"
