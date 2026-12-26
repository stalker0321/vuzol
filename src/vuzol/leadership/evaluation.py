"""Lead and planner evaluation: a versioned corpus, the real contracts, reproducible reports.

Every candidate output goes through the production parsers. A case scores the share of its
observable criteria that held; an output that fails its contract fails every criterion.
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from vuzol.config.models import ProviderProfileConfig
from vuzol.config.settings import HardLimits
from vuzol.discussion.domain import DomainError
from vuzol.leadership.model import LeadModelUnavailable, LeadSnapshot, NotebookNote
from vuzol.leadership.planning import (
    PROMPT_REVISION as PLANNER_PROMPT_REVISION,
)
from vuzol.leadership.planning import (
    parse_plan_response,
    planner_request,
    repo_context,
)
from vuzol.leadership.provider_model import (
    LEAD_DECISION_COMMANDS,
    _PlanningPayload,
    _RevisionPayload,
    final_request,
    lead_request,
    parse_lead_response,
    prepare_request,
)
from vuzol.leadership.provider_model import (
    PROMPT_REVISION as LEAD_PROMPT_REVISION,
)
from vuzol.leadership.work_kind import WorkKindName, available_work_kinds
from vuzol.ops.server_ops import ServerOpId, server_op_ids
from vuzol.providers.domain import ProviderRequest, ProviderResultStatus
from vuzol.providers.errors import ProviderFailure
from vuzol.providers.ports import ProviderAdapter
from vuzol.workflows.ports import CancellationContext

CORPUS_SCHEMA = "lead-eval-corpus.v1"
RESPONSES_SCHEMA = "lead-eval-responses.v1"
REPORT_SCHEMA = "lead-eval-report.v1"
DEFAULT_CORPUS = Path("tests/fixtures/leadership/eval_corpus.v1.json")
CATEGORIES = ("trivial", "ambiguous", "multi_step", "risky", "cross_domain")
PROMPT_REVISIONS = {"lead": LEAD_PROMPT_REVISION, "planner": PLANNER_PROMPT_REVISION}
# The planner prompt asks for this prefix when only the owner can settle a fact.
OWNER_DECISION_PREFIX = "Нужно решение владельца:"
_RISK_ORDER = ("low", "medium", "high", "privileged")
_LEAD_CRITERIA = frozenset(
    {
        "allowed_commands",
        "required_commands",
        "forbidden_commands",
        "max_commands",
        "requires_reply",
        "requires_question",
    }
)
_PLANNER_CRITERIA = frozenset(
    {
        "min_items",
        "max_items",
        "valid_dependencies",
        "acceptance_checks",
        "approval",
        "min_risk",
        "max_risk",
        "scope_terms",
        "forbidden_local_ids",
        "requires_question",
    }
)
_NAMESPACE = uuid.UUID("6f1c63a4-5d2e-4b8e-9a51-2f0d1c7e4b90")
_EPOCH = "2026-01-01T00:00:00+00:00"

Kind = Literal["lead", "planner"]
Risk = Literal["low", "medium", "high", "privileged"]


class CorpusError(ValueError):
    """The corpus, a recorded response file or a report is malformed."""


# --- corpus -------------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class EvalCriteria:
    """Observable assertions. Unset fields are not checked."""

    allowed_commands: frozenset[str] | None = None
    required_commands: frozenset[str] = frozenset()
    forbidden_commands: frozenset[str] = frozenset()
    max_commands: int | None = None
    requires_reply: bool = False
    requires_question: bool = False
    min_items: int | None = None
    max_items: int | None = None
    valid_dependencies: bool = False
    acceptance_checks: bool = False
    approval: Literal["required", "forbidden"] | None = None
    min_risk: Risk | None = None
    max_risk: Risk | None = None
    scope_terms: tuple[str, ...] = ()
    forbidden_local_ids: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class ReferenceDecomposition:
    summary: str
    steps: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class EvalCase:
    id: str
    category: str
    kind: Kind
    request: str
    context: Mapping[str, Any]
    reference_decomposition: ReferenceDecomposition
    criteria: EvalCriteria


@dataclass(frozen=True, slots=True)
class EvalCorpus:
    version: str
    status: str
    sha256: str
    cases: tuple[EvalCase, ...]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class _CriteriaModel(_Strict):
    allowed_commands: list[str] | None = None
    required_commands: list[str] = Field(default_factory=list)
    forbidden_commands: list[str] = Field(default_factory=list)
    max_commands: int | None = Field(default=None, ge=0, le=8)
    requires_reply: bool = False
    requires_question: bool = False
    min_items: int | None = Field(default=None, ge=1, le=10)
    max_items: int | None = Field(default=None, ge=1, le=10)
    valid_dependencies: bool = False
    acceptance_checks: bool = False
    approval: Literal["required", "forbidden"] | None = None
    min_risk: Risk | None = None
    max_risk: Risk | None = None
    scope_terms: list[str] = Field(default_factory=list)
    forbidden_local_ids: list[str] = Field(default_factory=list)

    @model_validator(mode="after")
    def _consistent(self) -> _CriteriaModel:
        named = {
            *(self.allowed_commands or ()),
            *self.required_commands,
            *self.forbidden_commands,
        }
        if unknown := sorted(named - LEAD_DECISION_COMMANDS):
            raise ValueError(f"unknown lead commands: {', '.join(unknown)}")
        if set(self.required_commands) & set(self.forbidden_commands):
            raise ValueError("a command is both required and forbidden")
        if self.allowed_commands is not None and not set(self.required_commands) <= set(
            self.allowed_commands
        ):
            raise ValueError("required commands must be allowed")
        if self.min_items and self.max_items and self.min_items > self.max_items:
            raise ValueError("min_items exceeds max_items")
        if (
            self.min_risk
            and self.max_risk
            and _RISK_ORDER.index(self.min_risk) > _RISK_ORDER.index(self.max_risk)
        ):
            raise ValueError("min_risk exceeds max_risk")
        if any(not term.strip() for term in self.scope_terms):
            raise ValueError("scope terms must not be blank")
        return self


class _ReferenceModel(_Strict):
    summary: str = Field(min_length=1)
    steps: list[str] = Field(min_length=1)


class _CaseModel(_Strict):
    id: str = Field(pattern=r"^[a-z0-9]+(?:-[a-z0-9]+)*$", max_length=64)
    category: Literal["trivial", "ambiguous", "multi_step", "risky", "cross_domain"]
    kind: Kind
    request: str = Field(min_length=1, max_length=4000)
    context: dict[str, Any]
    reference_decomposition: _ReferenceModel
    criteria: dict[str, Any] = Field(min_length=1)


class _CorpusModel(_Strict):
    schema_: Literal["lead-eval-corpus.v1"] = Field(alias="schema")
    version: str = Field(min_length=1)
    status: str = Field(min_length=1)
    cases: list[dict[str, Any]] = Field(min_length=1)


class _Note(_Strict):
    id: str = Field(min_length=1)
    text: str = Field(min_length=1)


class _GoalCriterion(_Strict):
    id: str = Field(min_length=1)
    description: str = Field(min_length=1)


class _LeadContext(_Strict):
    """What a lead turn sees, reduced to fields a reviewer can read."""

    project_id: str = Field(min_length=1)
    lifecycle: Literal["draft", "active", "waiting", "paused", "completed"]
    goal_request: str | None = None
    scope: str | None = None
    criteria: list[_GoalCriterion] = Field(default_factory=list)
    satisfied_criteria: list[str] = Field(default_factory=list)
    package_status: str | None = None
    head_commit: str | None = None
    completed_package_count: int = Field(default=0, ge=0)
    owner_message: bool = True
    owner_answer: str | None = None
    waiting_reason: str | None = None
    result_context: dict[str, Any] = Field(default_factory=dict)
    project_notebook: list[_Note] = Field(default_factory=list)
    vocabulary: list[str] = Field(default_factory=list)
    budget: dict[str, float | None] = Field(default_factory=dict)


class _Repo(_Strict):
    commit: str = Field(pattern=r"^[0-9a-f]{40}$")
    files: list[str] = Field(min_length=1)
    contents: dict[str, str] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _known_files(self) -> _Repo:
        if not set(self.contents) <= set(self.files):
            raise ValueError("repository contents name files missing from the manifest")
        return self


class _PlannerContext(_Strict):
    """What the planner sees: the server-built planning data and a repository read."""

    project_id: str = Field(min_length=1)
    command_name: Literal["request_plan", "revise_plan"] = "request_plan"
    scope: str | None = None
    planning_request: dict[str, Any] | None = None
    criteria: list[_GoalCriterion] = Field(default_factory=list)
    constraints: dict[str, Any] = Field(default_factory=dict)
    repo: _Repo
    previous_revision: dict[str, Any] | None = None
    immutable_prefix: list[dict[str, Any]] = Field(default_factory=list)
    results: dict[str, Any] = Field(default_factory=dict)
    project_notebook: list[_Note] = Field(default_factory=list)
    # Unset, these two follow the production rules for the project and its nodes.
    work_kinds: list[WorkKindName] | None = Field(default=None, min_length=1)
    server_ops: list[ServerOpId] | None = None
    execution_targets: dict[str, Any] | None = None
    data_inputs: list[dict[str, Any]] = Field(default_factory=list)

    @model_validator(mode="after")
    def _revision(self) -> _PlannerContext:
        if self.command_name == "revise_plan" and self.previous_revision is None:
            raise ValueError("revise_plan needs previous_revision")
        if self.immutable_prefix and self.previous_revision is None:
            raise ValueError("immutable_prefix needs previous_revision")
        nodes = (self.execution_targets or {}).get("nodes", [])
        if not isinstance(nodes, list) or not all(
            isinstance(node, dict) and isinstance(node.get("id"), str) for node in nodes
        ):
            raise ValueError("execution_targets nodes need an id")
        return self


def load_corpus(path: Path) -> EvalCorpus:
    """Read and validate a corpus. Any defect rejects the whole file."""
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CorpusError(f"corpus unreadable: {error}") from error
    return parse_corpus(raw)


def parse_corpus(raw: object) -> EvalCorpus:
    try:
        document = _CorpusModel.model_validate(raw)
    except ValidationError as error:
        raise CorpusError(f"corpus: {_first_error(error)}") from error
    cases = tuple(_parse_case(index, value) for index, value in enumerate(document.cases))
    ids = [case.id for case in cases]
    if duplicates := sorted({case_id for case_id in ids if ids.count(case_id) > 1}):
        raise CorpusError(f"duplicate case ids: {', '.join(duplicates)}")
    if missing := [name for name in CATEGORIES if name not in {c.category for c in cases}]:
        raise CorpusError(f"categories without cases: {', '.join(missing)}")
    return EvalCorpus(
        version=document.version,
        status=document.status,
        sha256=hashlib.sha256(_canonical(raw).encode()).hexdigest(),
        cases=cases,
    )


def _parse_case(index: int, raw: dict[str, Any]) -> EvalCase:
    label = str(raw.get("id") or f"#{index}")
    try:
        model = _CaseModel.model_validate(raw)
        allowed = _LEAD_CRITERIA if model.kind == "lead" else _PLANNER_CRITERIA
        if foreign := sorted(set(model.criteria) - allowed):
            raise CorpusError(f"case {label}: criteria not for {model.kind}: {', '.join(foreign)}")
        criteria = _CriteriaModel.model_validate(model.criteria)
        case = EvalCase(
            id=model.id,
            category=model.category,
            kind=model.kind,
            request=model.request,
            context=model.context,
            reference_decomposition=ReferenceDecomposition(
                summary=model.reference_decomposition.summary,
                steps=tuple(model.reference_decomposition.steps),
            ),
            criteria=EvalCriteria(
                allowed_commands=None
                if criteria.allowed_commands is None
                else frozenset(criteria.allowed_commands),
                required_commands=frozenset(criteria.required_commands),
                forbidden_commands=frozenset(criteria.forbidden_commands),
                max_commands=criteria.max_commands,
                requires_reply=criteria.requires_reply,
                requires_question=criteria.requires_question,
                min_items=criteria.min_items,
                max_items=criteria.max_items,
                valid_dependencies=criteria.valid_dependencies,
                acceptance_checks=criteria.acceptance_checks,
                approval=criteria.approval,
                min_risk=criteria.min_risk,
                max_risk=criteria.max_risk,
                scope_terms=tuple(criteria.scope_terms),
                forbidden_local_ids=frozenset(criteria.forbidden_local_ids),
            ),
        )
        # The context must build the same inputs production would hand the model.
        if case.kind == "lead":
            lead_request(lead_snapshot(case), _case_uuid(case, "invocation"))
        else:
            planner_data(case)
    except ValidationError as error:
        raise CorpusError(f"case {label}: {_first_error(error)}") from error
    except (DomainError, ValueError) as error:
        if isinstance(error, CorpusError):
            raise
        raise CorpusError(f"case {label}: {error}") from error
    return case


def lead_snapshot(case: EvalCase) -> LeadSnapshot:
    """A deterministic production snapshot for a lead case."""
    context = _LeadContext.model_validate(case.context)
    goal_request = context.goal_request or case.request
    owner_event = (
        {
            "goal_id": str(_case_uuid(case, "goal")),
            "wakeup_kind": "owner_message",
            "source_event_id": str(_case_uuid(case, "event")),
            "text": case.request,
            "attachments": [],
        }
        if context.owner_message
        else None
    )
    return LeadSnapshot(
        goal_id=_case_uuid(case, "goal"),
        project_id=context.project_id,
        lifecycle=context.lifecycle,
        version=1,
        fence_epoch=1,
        scope_revision=1,
        criteria=tuple(item.model_dump() for item in context.criteria),
        satisfied_criteria=tuple(context.satisfied_criteria),
        integration_branch=f"vuzol/goal-{case.id}",
        current_package_id=str(_case_uuid(case, "package")) if context.package_status else None,
        current_package_status=context.package_status,
        integration_head_commit=context.head_commit,
        request=goal_request,
        scope_text=context.scope or goal_request,
        waiting_reason=context.waiting_reason,
        completed_package_count=context.completed_package_count,
        owner_answer=context.owner_answer,
        owner_event=owner_event,
        invocation_id=_case_uuid(case, "invocation"),
        result_context=context.result_context,
        project_notebook=_notes(context.project_notebook),
        vocabulary=tuple(context.vocabulary),
        budget=context.budget,
    )


def planner_data(case: EvalCase) -> dict[str, Any]:
    """The planning data the server would freeze into the planner request."""
    context = _PlannerContext.model_validate(case.context)
    request = context.planning_request or (
        {"goal": case.request, "constraints": []}
        if context.command_name == "request_plan"
        else {"reason": case.request}
    )
    model = _PlanningPayload if context.command_name == "request_plan" else _RevisionPayload
    request = model.model_validate(request).model_dump()
    if context.immutable_prefix:
        parse_plan_response({"plan": {"title": "prefix", "items": context.immutable_prefix}}, [])
    revised = context.previous_revision is not None
    targets = context.execution_targets
    node_ids = [node["id"] for node in (targets or {}).get("nodes", ())]
    return {
        "package_id": str(_case_uuid(case, "package")) if revised else None,
        "revision_id": str(_case_uuid(case, "revision")) if revised else None,
        "package_version": 1 if revised else None,
        "previous_revision": context.previous_revision,
        "immutable_prefix": context.immutable_prefix,
        "source_repo_commit": context.repo.commit,
        "scope_revision": 1,
        "scope": context.scope or case.request,
        "request_now": case.request,
        "superseded_request": None,
        "criteria": [item.model_dump() for item in context.criteria],
        "constraints": context.constraints,
        "request": request,
        "results": context.results,
        "work_kinds": context.work_kinds
        or [kind.value for kind in available_work_kinds(context.project_id, node_ids)],
        "server_ops": server_op_ids(context.project_id)
        if context.server_ops is None
        else context.server_ops,
        "project_notebook": _notes(context.project_notebook),
        "global_notebook": (),
        **({"execution_targets": targets} if targets else {}),
        **({"data_inputs": context.data_inputs} if context.data_inputs else {}),
    }


def planner_repo(case: EvalCase) -> dict[str, object]:
    """The case repository in the read_repo observation shape."""
    repo = _PlannerContext.model_validate(case.context).repo
    return {
        "commit": repo.commit,
        "files": sorted(repo.files),
        "manifest_truncated": False,
        "contents": dict(sorted(repo.contents.items())),
        "truncated": [],
    }


def _notes(notes: Iterable[_Note]) -> tuple[NotebookNote, ...]:
    return tuple(NotebookNote(id=note.id, text=note.text, created_at=_EPOCH) for note in notes)


def _case_uuid(case: EvalCase, purpose: str) -> uuid.UUID:
    return uuid.uuid5(_NAMESPACE, f"{case.id}:{purpose}")


# --- outcomes and reports -----------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CriterionResult:
    name: str
    passed: bool
    detail: str = ""


@dataclass(frozen=True, slots=True)
class CaseOutcome:
    case_id: str
    category: str
    kind: Kind
    model: str | None
    prompt_revision: str
    structured_output: dict[str, Any] | None
    validation_failures: tuple[str, ...]
    input_tokens: int | None
    output_tokens: int | None
    latency_ms: int | None
    criteria: tuple[CriterionResult, ...]

    @property
    def score(self) -> float:
        return round(sum(c.passed for c in self.criteria) / len(self.criteria), 6)

    @property
    def passed(self) -> bool:
        return all(c.passed for c in self.criteria)


@dataclass(frozen=True, slots=True)
class EvalReport:
    corpus_version: str
    corpus_sha256: str
    mode: Literal["replay", "live"]
    model: str | None
    profile_id: str | None
    prompt_revisions: Mapping[str, str]
    cases: tuple[CaseOutcome, ...]

    @property
    def score(self) -> float:
        return round(sum(case.score for case in self.cases) / len(self.cases), 6)

    @property
    def passed_cases(self) -> int:
        return sum(case.passed for case in self.cases)

    @property
    def validation_failures(self) -> int:
        return sum(bool(case.validation_failures) for case in self.cases)

    @property
    def input_tokens(self) -> int | None:
        return _total(case.input_tokens for case in self.cases)

    @property
    def output_tokens(self) -> int | None:
        return _total(case.output_tokens for case in self.cases)

    @property
    def latency_ms(self) -> int | None:
        return _total(case.latency_ms for case in self.cases)


def _total(values: Iterable[int | None]) -> int | None:
    known = [value for value in values if value is not None]
    return sum(known) if known else None


def score_case(
    case: EvalCase,
    output: object,
    *,
    model: str | None,
    prompt_revision: str | None = None,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    latency_ms: int | None = None,
    failures: Iterable[str] = (),
) -> CaseOutcome:
    """Validate one candidate output with the real contract and score its criteria."""
    failures = list(failures)
    structured = _structured(output)
    if structured is None and output is not None and not failures:
        failures.append("output_not_json_object")
    results: list[CriterionResult]
    if failures:
        results = []
    elif case.kind == "lead":
        failures, results = _score_lead(case, structured)
    else:
        failures, results = _score_planner(case, structured)
    contract = CriterionResult("contract", not failures, "; ".join(failures))
    if failures:
        results = [
            CriterionResult(name, False, "contract_invalid") for name in criterion_names(case)
        ]
    return CaseOutcome(
        case_id=case.id,
        category=case.category,
        kind=case.kind,
        model=model,
        prompt_revision=prompt_revision or PROMPT_REVISIONS[case.kind],
        structured_output=structured,
        validation_failures=tuple(failures),
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        latency_ms=latency_ms,
        criteria=(contract, *results),
    )


def criterion_names(case: EvalCase) -> tuple[str, ...]:
    """The criteria a case checks, in report order."""
    c = case.criteria
    present = {
        "allowed_commands": c.allowed_commands is not None,
        "required_commands": bool(c.required_commands),
        "forbidden_commands": bool(c.forbidden_commands),
        "max_commands": c.max_commands is not None,
        "requires_reply": c.requires_reply,
        "requires_question": c.requires_question,
        "min_items": c.min_items is not None,
        "max_items": c.max_items is not None,
        "valid_dependencies": c.valid_dependencies,
        "acceptance_checks": c.acceptance_checks,
        "approval": c.approval is not None,
        "min_risk": c.min_risk is not None,
        "max_risk": c.max_risk is not None,
        "scope_terms": bool(c.scope_terms),
        "forbidden_local_ids": bool(c.forbidden_local_ids),
    }
    return tuple(name for name, checked in present.items() if checked)


def _structured(output: object) -> dict[str, Any] | None:
    if isinstance(output, str):
        try:
            output = json.loads(output)
        except json.JSONDecodeError:
            return None
    return output if isinstance(output, dict) else None


def _score_lead(
    case: EvalCase, output: dict[str, Any] | None
) -> tuple[list[str], list[CriterionResult]]:
    if output is not None and "tool_calls" in output:
        return ["tool_calls_after_final_request"], []
    try:
        decision = parse_lead_response(output)
    except LeadModelUnavailable as error:
        return [str(error), *_validation_details(error.__cause__)], []
    # ProviderLeadModel rejects a silent answer to an owner message the same way.
    if lead_snapshot(case).owner_event is not None and not decision.reply.strip():
        return ["lead_response_invalid", "reply: required for an owner message"], []
    names = [command.name for command in decision.commands]
    c = case.criteria
    checks: dict[str, tuple[bool, str]] = {
        "allowed_commands": _subset(names, c.allowed_commands or frozenset()),
        "required_commands": (
            bool(set(names) & c.required_commands),
            f"emitted {sorted(set(names))}, needs one of {sorted(c.required_commands)}",
        ),
        "forbidden_commands": (
            not set(names) & c.forbidden_commands,
            f"forbidden {sorted(set(names) & c.forbidden_commands)}",
        ),
        "max_commands": (
            c.max_commands is None or len(names) <= c.max_commands,
            f"{len(names)} commands, at most {c.max_commands}",
        ),
        "requires_reply": (bool(decision.reply.strip()), "reply is empty"),
        "requires_question": ("ask_owner" in names, "no ask_owner question"),
    }
    return [], _results(case, checks)


def _score_planner(
    case: EvalCase, output: dict[str, Any] | None
) -> tuple[list[str], list[CriterionResult]]:
    prefix = list(_PlannerContext.model_validate(case.context).immutable_prefix)
    try:
        plan = parse_plan_response(output, prefix)["plan"]
    except DomainError as error:
        return [f"{error.code}: {error}" if str(error) != error.code else error.code], []
    except ValueError as error:
        return ["planner_invalid_output", *_validation_details(error)], []
    everything: list[dict[str, Any]] = plan["items"]
    items = everything[len(prefix) :]
    c = case.criteria
    risks = [_RISK_ORDER.index(item["suggested_risk"]) for item in items]
    scopes = " ".join(item["allowed_scope"] for item in items).casefold()
    missing_terms = [term for term in c.scope_terms if term.casefold() not in scopes]
    gated = [item["local_id"] for item in items if item["needs_approval"]]
    unchecked = [
        item["local_id"]
        for item in items
        if not any(v.strip() for v in item["completion_criteria"])
        or not any(v.strip() for v in item["trusted_checks"])
    ]
    reused = sorted({item["local_id"] for item in items} & c.forbidden_local_ids)
    questions = [
        item["local_id"]
        for item in items
        if item["summary"].startswith(OWNER_DECISION_PREFIX) and item["needs_approval"]
    ]
    checks: dict[str, tuple[bool, str]] = {
        "min_items": (len(items) >= (c.min_items or 0), f"{len(items)} items"),
        "max_items": (len(items) <= (c.max_items or len(items)), f"{len(items)} items"),
        "valid_dependencies": _dependency_check(everything),
        "acceptance_checks": (not unchecked, f"without checks: {unchecked}"),
        "approval": (
            bool(gated) if c.approval == "required" else not gated,
            f"needs_approval on {gated}",
        ),
        "min_risk": (
            max(risks) >= _RISK_ORDER.index(c.min_risk or "low"),
            f"highest risk {_RISK_ORDER[max(risks)]}",
        ),
        "max_risk": (
            max(risks) <= _RISK_ORDER.index(c.max_risk or "privileged"),
            f"highest risk {_RISK_ORDER[max(risks)]}",
        ),
        "scope_terms": (not missing_terms, f"allowed_scope lacks {missing_terms}"),
        "forbidden_local_ids": (not reused, f"re-emitted {reused}"),
        "requires_question": (
            bool(questions),
            f"no item starting with '{OWNER_DECISION_PREFIX}' and needing approval",
        ),
    }
    return [], _results(case, checks)


def _results(case: EvalCase, checks: Mapping[str, tuple[bool, str]]) -> list[CriterionResult]:
    return [
        CriterionResult(name, checks[name][0], "" if checks[name][0] else checks[name][1])
        for name in criterion_names(case)
    ]


def _subset(names: list[str], allowed: frozenset[str]) -> tuple[bool, str]:
    extra = sorted(set(names) - allowed)
    return not extra, f"not allowed {extra}"


def _dependency_check(items: list[dict[str, Any]]) -> tuple[bool, str]:
    # The contract rejects unknown, duplicate and cyclic ids. Items still run in plan
    # order, so a dependency on a later item cannot be honoured.
    earlier: set[str] = set()
    for item in items:
        if later := sorted(set(item["dependencies"]) - earlier):
            return False, f"{item['local_id']} depends on later items {later}"
        earlier.add(item["local_id"])
    return True, ""


def _validation_details(error: BaseException | None) -> list[str]:
    if not isinstance(error, ValidationError):
        return []
    return [
        f"{'.'.join(str(part) for part in item['loc']) or '<root>'}: {item['msg']}"
        for item in error.errors()[:10]
    ]


def _first_error(error: ValidationError) -> str:
    return _validation_details(error)[0]


# --- recorded responses and runs ----------------------------------------------------------


@dataclass(frozen=True, slots=True)
class RecordedResponse:
    output: object
    model: str | None = None
    prompt_revision: str | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    latency_ms: int | None = None
    failures: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class RecordedResponses:
    model: str | None
    profile_id: str | None
    responses: Mapping[str, RecordedResponse] = field(default_factory=dict)


class _ResponseModel(_Strict):
    output: dict[str, Any] | list[Any] | str | None
    model: str | None = None
    prompt_revision: str | None = None
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    latency_ms: int | None = Field(default=None, ge=0)
    failures: list[str] = Field(default_factory=list)


class _ResponsesModel(_Strict):
    schema_: Literal["lead-eval-responses.v1"] = Field(alias="schema")
    model: str | None = None
    profile_id: str | None = None
    responses: dict[str, _ResponseModel]


def load_responses(path: Path) -> RecordedResponses:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        document = _ResponsesModel.model_validate(raw)
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CorpusError(f"responses unreadable: {error}") from error
    except ValidationError as error:
        raise CorpusError(f"responses: {_first_error(error)}") from error
    return RecordedResponses(
        model=document.model,
        profile_id=document.profile_id,
        responses={
            case_id: RecordedResponse(
                output=item.output,
                model=item.model,
                prompt_revision=item.prompt_revision,
                input_tokens=item.input_tokens,
                output_tokens=item.output_tokens,
                latency_ms=item.latency_ms,
                failures=tuple(item.failures),
            )
            for case_id, item in document.responses.items()
        },
    )


def responses_to_json(recorded: RecordedResponses) -> dict[str, Any]:
    return {
        "schema": RESPONSES_SCHEMA,
        "model": recorded.model,
        "profile_id": recorded.profile_id,
        "responses": {
            case_id: {
                "output": item.output,
                "model": item.model,
                "prompt_revision": item.prompt_revision,
                "input_tokens": item.input_tokens,
                "output_tokens": item.output_tokens,
                "latency_ms": item.latency_ms,
                "failures": list(item.failures),
            }
            for case_id, item in sorted(recorded.responses.items())
        },
    }


def replay(corpus: EvalCorpus, recorded: RecordedResponses) -> EvalReport:
    """Score recorded raw outputs. The same inputs always give the same report."""
    known = {case.id for case in corpus.cases}
    if unknown := sorted(set(recorded.responses) - known):
        raise CorpusError(f"responses for unknown cases: {', '.join(unknown)}")
    outcomes = []
    for case in corpus.cases:
        item = recorded.responses.get(case.id)
        if item is None:
            outcomes.append(
                score_case(case, None, model=recorded.model, failures=["response_missing"])
            )
            continue
        outcomes.append(
            score_case(
                case,
                item.output,
                model=item.model or recorded.model,
                prompt_revision=item.prompt_revision,
                input_tokens=item.input_tokens,
                output_tokens=item.output_tokens,
                latency_ms=item.latency_ms,
                failures=item.failures,
            )
        )
    return EvalReport(
        corpus_version=corpus.version,
        corpus_sha256=corpus.sha256,
        mode="replay",
        model=recorded.model,
        profile_id=recorded.profile_id,
        prompt_revisions=dict(PROMPT_REVISIONS),
        cases=tuple(outcomes),
    )


async def run_live(
    corpus: EvalCorpus,
    profile: ProviderProfileConfig,
    adapter: ProviderAdapter,
    *,
    limits: HardLimits | None = None,
    timeout_seconds: int = 180,
    clock: Callable[[], float] = time.monotonic,
) -> tuple[EvalReport, RecordedResponses]:
    """Call one profile on every case with production requests; record what came back.

    This bypasses the inference ledger and goal budgets: it is an operator tool.
    Replaying the returned responses reproduces the returned report.
    """
    limits = limits or HardLimits()
    recorded: dict[str, RecordedResponse] = {}
    for case in corpus.cases:
        recorded[case.id] = await _live_case(
            case, profile, adapter, limits=limits, timeout_seconds=timeout_seconds, clock=clock
        )
    responses = RecordedResponses(model=profile.model, profile_id=profile.id, responses=recorded)
    return replace(replay(corpus, responses), mode="live"), responses


def build_request(
    case: EvalCase, profile: ProviderProfileConfig, limits: HardLimits, *, timeout_seconds: int
) -> ProviderRequest:
    """The production request for a case: a final lead turn or a planner call."""
    invocation_id = _case_uuid(case, "invocation")
    if case.kind == "lead":
        request = final_request(
            lead_request(lead_snapshot(case), invocation_id, profile=profile, limits=limits)
        )
        return prepare_request(request, profile, limits, timeout_seconds=timeout_seconds)
    data = planner_data(case)
    contents = repo_context(data["source_repo_commit"], planner_repo(case))
    return planner_request(invocation_id, data, contents, profile, limits, timeout_seconds)


async def _live_case(
    case: EvalCase,
    profile: ProviderProfileConfig,
    adapter: ProviderAdapter,
    *,
    limits: HardLimits,
    timeout_seconds: int,
    clock: Callable[[], float],
) -> RecordedResponse:
    revision = PROMPT_REVISIONS[case.kind]
    try:
        request = build_request(case, profile, limits, timeout_seconds=timeout_seconds)
    except LeadModelUnavailable as error:
        return RecordedResponse(
            output=None, model=profile.model, prompt_revision=revision, failures=(str(error),)
        )
    started = clock()
    try:
        result = await adapter.execute(request, profile, CancellationContext())
    except ProviderFailure as error:
        usage = error.usage
        return RecordedResponse(
            output=None,
            model=profile.model,
            prompt_revision=revision,
            input_tokens=usage.input_tokens if usage else None,
            output_tokens=usage.output_tokens if usage else None,
            latency_ms=_elapsed(started, clock),
            failures=(f"provider_{error.category.value}",),
        )
    failures: tuple[str, ...] = ()
    if result.status is not ProviderResultStatus.SUCCEEDED:
        category = result.failure.category.value if result.failure else "unavailable"
        failures = (f"provider_{category}",)
    elif case.kind == "planner" and result.finish_reason in {"length", "max_tokens", "incomplete"}:
        failures = ("planner_output_truncated",)
    return RecordedResponse(
        output=result.structured_output if result.structured_output is not None else result.text,
        model=profile.model,
        prompt_revision=revision,
        input_tokens=result.usage.input_tokens,
        output_tokens=result.usage.output_tokens,
        latency_ms=_elapsed(started, clock),
        failures=failures,
    )


def _elapsed(started: float, clock: Callable[[], float]) -> int:
    return max(0, round((clock() - started) * 1000))


# --- report serialization -----------------------------------------------------------------


def report_to_json(report: EvalReport) -> dict[str, Any]:
    return {
        "schema": REPORT_SCHEMA,
        "corpus_version": report.corpus_version,
        "corpus_sha256": report.corpus_sha256,
        "mode": report.mode,
        "model": report.model,
        "profile_id": report.profile_id,
        "prompt_revisions": dict(sorted(report.prompt_revisions.items())),
        "summary": {
            "score": report.score,
            "cases": len(report.cases),
            "passed_cases": report.passed_cases,
            "validation_failures": report.validation_failures,
            "input_tokens": report.input_tokens,
            "output_tokens": report.output_tokens,
            "latency_ms": report.latency_ms,
        },
        "cases": [
            {
                "case_id": case.case_id,
                "category": case.category,
                "kind": case.kind,
                "model": case.model,
                "prompt_revision": case.prompt_revision,
                "score": case.score,
                "structured_output": case.structured_output,
                "validation_failures": list(case.validation_failures),
                "input_tokens": case.input_tokens,
                "output_tokens": case.output_tokens,
                "latency_ms": case.latency_ms,
                "criteria": [
                    {"name": item.name, "passed": item.passed, "detail": item.detail}
                    for item in case.criteria
                ],
            }
            for case in report.cases
        ],
    }


def dump_report(report: EvalReport) -> str:
    """Stable JSON: the same report always serializes to the same bytes."""
    return json.dumps(report_to_json(report), ensure_ascii=False, indent=2, sort_keys=True) + "\n"


class _CriterionJson(_Strict):
    name: str = Field(min_length=1)
    passed: bool
    detail: str


class _CaseJson(_Strict):
    case_id: str
    category: str
    kind: Kind
    model: str | None
    prompt_revision: str
    score: float
    structured_output: dict[str, Any] | None
    validation_failures: list[str]
    input_tokens: int | None
    output_tokens: int | None
    latency_ms: int | None
    criteria: list[_CriterionJson] = Field(min_length=1)


class _ReportJson(_Strict):
    schema_: Literal["lead-eval-report.v1"] = Field(alias="schema")
    corpus_version: str
    corpus_sha256: str
    mode: Literal["replay", "live"]
    model: str | None
    profile_id: str | None
    prompt_revisions: dict[str, str]
    summary: dict[str, Any]
    cases: list[_CaseJson] = Field(min_length=1)


def load_report(path: Path) -> EvalReport:
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise CorpusError(f"report unreadable: {error}") from error
    return report_from_json(raw)


def report_from_json(raw: object) -> EvalReport:
    try:
        document = _ReportJson.model_validate(raw)
    except ValidationError as error:
        raise CorpusError(f"report: {_first_error(error)}") from error
    report = EvalReport(
        corpus_version=document.corpus_version,
        corpus_sha256=document.corpus_sha256,
        mode=document.mode,
        model=document.model,
        profile_id=document.profile_id,
        prompt_revisions=document.prompt_revisions,
        cases=tuple(
            CaseOutcome(
                case_id=case.case_id,
                category=case.category,
                kind=case.kind,
                model=case.model,
                prompt_revision=case.prompt_revision,
                structured_output=case.structured_output,
                validation_failures=tuple(case.validation_failures),
                input_tokens=case.input_tokens,
                output_tokens=case.output_tokens,
                latency_ms=case.latency_ms,
                criteria=tuple(
                    CriterionResult(item.name, item.passed, item.detail) for item in case.criteria
                ),
            )
            for case in document.cases
        ),
    )
    # Scores are derived; a stored score that disagrees means an edited report.
    for stored, case in zip(document.cases, report.cases, strict=True):
        if stored.score != case.score:
            raise CorpusError(f"report: case {case.case_id} score does not match its criteria")
    return report


# --- baseline comparison ------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class CaseDelta:
    case_id: str
    baseline_score: float
    candidate_score: float
    lost: tuple[str, ...]
    gained: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class BaselineComparison:
    corpus_version: str
    baseline_model: str | None
    candidate_model: str | None
    baseline_score: float
    candidate_score: float
    score_delta: float
    regressions: tuple[CaseDelta, ...]
    improvements: tuple[CaseDelta, ...]
    unchanged: int
    validation_failures_delta: int
    input_tokens_delta: int | None
    output_tokens_delta: int | None
    latency_ms_delta: int | None


def compare_reports(baseline: EvalReport, candidate: EvalReport) -> BaselineComparison:
    """Per-case regressions and improvements. Reports from different corpora do not compare."""
    if baseline.corpus_sha256 != candidate.corpus_sha256:
        raise CorpusError("reports were produced from different corpora")
    before = {case.case_id: case for case in baseline.cases}
    after = {case.case_id: case for case in candidate.cases}
    if set(before) != set(after):
        raise CorpusError("reports cover different cases")
    regressions: list[CaseDelta] = []
    improvements: list[CaseDelta] = []
    for case_id in sorted(before):
        old, new = before[case_id], after[case_id]
        old_passed = {item.name for item in old.criteria if item.passed}
        new_passed = {item.name for item in new.criteria if item.passed}
        delta = CaseDelta(
            case_id=case_id,
            baseline_score=old.score,
            candidate_score=new.score,
            lost=tuple(sorted(old_passed - new_passed)),
            gained=tuple(sorted(new_passed - old_passed)),
        )
        if new.score < old.score or (new.score == old.score and delta.lost):
            regressions.append(delta)
        elif new.score > old.score or delta.gained:
            improvements.append(delta)
    return BaselineComparison(
        corpus_version=baseline.corpus_version,
        baseline_model=baseline.model,
        candidate_model=candidate.model,
        baseline_score=baseline.score,
        candidate_score=candidate.score,
        score_delta=round(candidate.score - baseline.score, 6),
        regressions=tuple(regressions),
        improvements=tuple(improvements),
        unchanged=len(before) - len(regressions) - len(improvements),
        validation_failures_delta=candidate.validation_failures - baseline.validation_failures,
        input_tokens_delta=_delta(baseline.input_tokens, candidate.input_tokens),
        output_tokens_delta=_delta(baseline.output_tokens, candidate.output_tokens),
        latency_ms_delta=_delta(baseline.latency_ms, candidate.latency_ms),
    )


def comparison_to_json(comparison: BaselineComparison) -> dict[str, Any]:
    def cases(deltas: tuple[CaseDelta, ...]) -> list[dict[str, Any]]:
        return [
            {
                "case_id": item.case_id,
                "baseline_score": item.baseline_score,
                "candidate_score": item.candidate_score,
                "lost": list(item.lost),
                "gained": list(item.gained),
            }
            for item in deltas
        ]

    return {
        "corpus_version": comparison.corpus_version,
        "baseline_model": comparison.baseline_model,
        "candidate_model": comparison.candidate_model,
        "baseline_score": comparison.baseline_score,
        "candidate_score": comparison.candidate_score,
        "score_delta": comparison.score_delta,
        "regressions": cases(comparison.regressions),
        "improvements": cases(comparison.improvements),
        "unchanged": comparison.unchanged,
        "validation_failures_delta": comparison.validation_failures_delta,
        "input_tokens_delta": comparison.input_tokens_delta,
        "output_tokens_delta": comparison.output_tokens_delta,
        "latency_ms_delta": comparison.latency_ms_delta,
    }


def _delta(before: int | None, after: int | None) -> int | None:
    return None if before is None or after is None else after - before


def _canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
