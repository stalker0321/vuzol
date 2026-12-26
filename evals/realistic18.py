"""Run and score the realistic lead and planner corpus (``evals/realistic18.json``).

``check CORPUS`` builds every production request offline. ``run CORPUS OUT_DIR --cli claude
--model opus`` calls a model on every case, records the raw answers and scores them. ``score
CORPUS FILE...`` scores recorded answers again, one file per repeat.

Requests, CLI arguments, output decoders, contracts and the base scorer are Vuzol's own. The
corpus overlay adds the checks and planner inputs its v1 schema cannot express. ``run`` uses the
operator's own CLI logins, never the Vuzol database or its model-call queue.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
import statistics
import sys
import tempfile
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from vuzol.config.models import CostClass, LaunchMode, ProviderProfileConfig, ProviderRole
from vuzol.config.settings import HardLimits
from vuzol.leadership import evaluation as ev
from vuzol.leadership.planning import planner_request, repo_context
from vuzol.leadership.provider_model import final_request, lead_request
from vuzol.providers.agy import AntigravityCliAdapter
from vuzol.providers.claude import ClaudeCliAdapter
from vuzol.providers.domain import NormalizedUsage, ProviderRequest, ProviderResultStatus
from vuzol.providers.errors import ProviderFailure
from vuzol.providers.pi import PiCliAdapter
from vuzol.providers.ports import (
    CodexInvocation,
    CodexProcessResult,
    CodexProcessTransport,
    ProviderAdapter,
)
from vuzol.workflows.ports import CancellationContext

ADAPTERS: dict[str, Callable[[CodexProcessTransport], ProviderAdapter]] = {
    "claude": ClaudeCliAdapter,
    "agy": AntigravityCliAdapter,
    "pi": PiCliAdapter,
}
# No tools, no MCP servers, no saved session: the model sees only the production request.
EXTRA_ARGS = {"claude": ("--tools", "", "--strict-mcp-config", "--no-session-persistence")}

# Case id -> its extra checks, the names of its hard checks and its planner inputs.
Overlay = Mapping[str, Mapping[str, Any]]


@dataclass(frozen=True, slots=True)
class CaseScore:
    """One case in one repeat."""

    kind: str
    score: float
    failed: tuple[str, ...]
    hard: tuple[str, ...]
    invalid: bool
    why: tuple[str, ...]


class LocalTransport:
    """Runs the production argv in an empty directory under the operator's own login."""

    async def run(
        self, invocation: CodexInvocation, cancellation: CancellationContext
    ) -> CodexProcessResult:
        argv = (*invocation.argv, *EXTRA_ARGS.get(invocation.argv[0], ()))
        started = time.monotonic()
        with tempfile.TemporaryDirectory(prefix="vuzol-eval-") as cwd:
            process = await asyncio.create_subprocess_exec(
                *argv,
                cwd=cwd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            try:
                out, err = await asyncio.wait_for(
                    process.communicate(invocation.stdin.encode()), invocation.timeout_seconds
                )
            except TimeoutError:
                process.kill()
                await process.wait()
                raise RuntimeError("timed out") from None
        assert process.returncode is not None
        return CodexProcessResult(
            exit_code=process.returncode,
            stdout=out.decode(errors="replace"),
            stderr=err.decode(errors="replace"),
            duration_ms=round((time.monotonic() - started) * 1000),
        )


def load(path: Path) -> tuple[ev.EvalCorpus, Overlay]:
    """The corpus and its overlay; an overlay entry without a case is an error."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    corpus, overlay = ev.parse_corpus(raw["corpus"]), raw["overlay"]
    if unknown := set(overlay) - {case.id for case in corpus.cases}:
        raise ev.CorpusError(f"overlay for unknown cases: {sorted(unknown)}")
    return corpus, overlay


def cli_profile(
    cli: str, model: str, effort: str | None, state_directory: Path
) -> ProviderProfileConfig:
    """A profile outside the registry, for a CLI that is logged in on this machine."""
    return ProviderProfileConfig(
        id=f"eval-{cli}",
        provider=cli,
        model=model,
        model_reasoning_effort=effort,
        launch_mode=LaunchMode.CLI,
        credential_required=False,
        capabilities=frozenset(),
        concurrency_limit=1,
        cost_class=CostClass.BALANCED,
        roles=frozenset({ProviderRole.LEAD, ProviderRole.PLANNER}),
        supported_task_types=frozenset({"project_lead"}),
        runtime_identity="eval",
        state_directory=state_directory,
    )


def build(case: ev.EvalCase, extra: Mapping[str, Any], timeout: int) -> ProviderRequest:
    """The production request, the same for every candidate model."""
    if case.kind == "lead":
        snapshot = ev.lead_snapshot(case)
        assert snapshot.invocation_id is not None
        request = final_request(lead_request(snapshot, snapshot.invocation_id))
    else:
        data = {**ev.planner_data(case), **extra.get("data", {})}
        repo = repo_context(data["source_repo_commit"], ev.planner_repo(case))
        # Only its unset token limits matter: the request then follows HardLimits alone.
        unlimited = cli_profile("any", "any", None, Path("/nonexistent"))
        request = planner_request(uuid.uuid4(), data, repo, unlimited, HardLimits(), timeout)
    return request.model_copy(
        update={"timeout_seconds": timeout, "sandbox_reference": f"model-call:eval-{case.id}"}
    )


def pick(value: object, path: str) -> list[Any]:
    """Values at ``a.*.b|c``. Missing keys and nulls give nothing."""
    found: list[Any] = []
    for branch in path.split("|"):
        level = [value]
        for key in branch.split("."):
            if key == "*":
                level = [child for node in level if isinstance(node, list) for child in node]
            else:
                level = [node.get(key) for node in level if isinstance(node, dict)]
        found += [item for item in level if item is not None]
    return found


def holds(output: object, check: Mapping[str, Any]) -> bool:
    """Whether one overlay check is true of a model's answer."""
    values, op, want = pick(output, check["path"]), check["op"], check["value"]
    if op == "any_in":
        return any(value in want for value in values)
    if op == "all_in":
        return bool(values) and all(value in want for value in values)
    if op == "any_match":
        return any(re.search(want, str(value), re.IGNORECASE) for value in values)
    if op == "none_match":
        return not any(re.search(want, str(value), re.IGNORECASE) for value in values)
    if op == "remote_is_pi":
        return all(
            str(value.get("worker_profile") or "pi").startswith("pi")
            for value in values
            if value.get("target_node") in want
        )
    raise ValueError(f"unknown op {op}")


def score(
    corpus: ev.EvalCorpus, overlay: Overlay, recorded: ev.RecordedResponses
) -> dict[str, CaseScore]:
    """One repeat: every check of every case, on top of the repository's own scorer."""
    rows: dict[str, CaseScore] = {}
    for case in ev.replay(corpus, recorded).cases:
        extra = overlay.get(case.case_id, {})
        checks = {item.name: item.passed for item in case.criteria}
        valid = not case.validation_failures
        for check in extra.get("checks", ()):
            checks[check["name"]] = valid and holds(case.structured_output, check)
        failed = tuple(name for name, passed in checks.items() if not passed)
        rows[case.case_id] = CaseScore(
            kind=case.kind,
            score=sum(checks.values()) / len(checks),
            failed=failed,
            # An invalid answer executes nothing: it is counted apart from hard failures.
            hard=tuple(name for name in failed if valid and name in extra.get("hard", ())),
            invalid=not valid,
            why=tuple(case.validation_failures),
        )
    return rows


def summary(
    repeats: Sequence[Mapping[str, CaseScore]], recordings: Sequence[ev.RecordedResponses]
) -> dict[str, dict[str, Any]]:
    """Totals over all repeats, separately for leads and planners."""
    out: dict[str, dict[str, Any]] = {}
    for kind in ("lead", "planner"):
        ids = [case_id for case_id, row in repeats[0].items() if row.kind == kind]
        rows = [repeat[case_id] for repeat in repeats for case_id in ids]
        calls = [
            recorded.responses[case_id]
            for recorded in recordings
            for case_id in ids
            if case_id in recorded.responses
        ]
        latency = sorted(call.latency_ms for call in calls if call.latency_ms is not None)
        stable = sum(all(not repeat[case_id].failed for repeat in repeats) for case_id in ids)
        out[kind] = {
            "score": round(statistics.mean(row.score for row in rows), 3),
            "stable_cases": f"{stable}/{len(ids)}",
            "hard_failures": sum(bool(row.hard) for row in rows),
            "invalid": sum(row.invalid for row in rows),
            "p50_ms": latency[len(latency) // 2] if latency else None,
            "p90_ms": latency[int(len(latency) * 0.9)] if latency else None,
            "output_tokens": sum(call.output_tokens or 0 for call in calls),
        }
    return out


async def live(
    corpus: ev.EvalCorpus,
    overlay: Overlay,
    profile: ProviderProfileConfig,
    adapter: ProviderAdapter,
    timeout_seconds: int,
) -> ev.RecordedResponses:
    """Call the model once per case, one after another."""
    responses: dict[str, ev.RecordedResponse] = {}
    for case in corpus.cases:
        request = build(case, overlay.get(case.id, {}), timeout_seconds)
        started = time.monotonic()
        failures: tuple[str, ...] = ()
        output: object = None
        usage: NormalizedUsage | None = None
        try:
            result = await adapter.execute(request, profile, CancellationContext())
            usage, output = result.usage, result.structured_output or result.text
            if result.status is not ProviderResultStatus.SUCCEEDED:
                failures = ("provider_failed",)
        except ProviderFailure as error:
            usage, failures = error.usage, (f"provider_{error.category.value}",)
        responses[case.id] = ev.RecordedResponse(
            output=output,
            model=profile.model,
            input_tokens=usage.input_tokens if usage else None,
            output_tokens=usage.output_tokens if usage else None,
            latency_ms=round((time.monotonic() - started) * 1000),
            failures=failures,
        )
        print(case.id, failures or "ok", file=sys.stderr)
    return ev.RecordedResponses(profile.model, profile.id, responses)


def _record(corpus: ev.EvalCorpus, overlay: Overlay, args: argparse.Namespace) -> list[Path]:
    out_dir: Path = args.paths[0]
    out_dir.mkdir(parents=True, exist_ok=True)
    saved: list[Path] = []
    # The state directory only receives the CLI's rate-limit snapshot.
    with tempfile.TemporaryDirectory(prefix="vuzol-eval-state-") as state:
        if args.cli == "api":
            from vuzol.cli.lead_eval import live_target

            profile, adapter = live_target(args.model)
        else:
            profile = cli_profile(args.cli, args.model, args.effort, Path(state))
            adapter = ADAPTERS[args.cli](LocalTransport())
        for number in range(1, args.repeat + 1):
            recorded = asyncio.run(live(corpus, overlay, profile, adapter, args.timeout))
            path = out_dir / f"{args.cli}-{args.model.replace('/', '_')}-{number}.json"
            path.write_text(
                json.dumps(ev.responses_to_json(recorded), ensure_ascii=False), encoding="utf-8"
            )
            saved.append(path)
    return saved


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("mode", choices=("check", "run", "score"))
    parser.add_argument("corpus", type=Path)
    parser.add_argument("paths", type=Path, nargs="*", help="run: OUT_DIR; score: recorded files")
    parser.add_argument("--cli", choices=(*ADAPTERS, "api"))
    parser.add_argument("--model", help="CLI model name, or the profile id with --cli api")
    parser.add_argument("--effort")
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=300, help="seconds per call")
    args = parser.parse_args(argv)
    if args.mode == "run" and (len(args.paths) != 1 or not args.cli or not args.model):
        parser.error("run needs OUT_DIR, --cli and --model")
    if args.mode == "run" and args.repeat < 1:
        parser.error("--repeat must be at least 1")
    if args.mode == "score" and not args.paths:
        parser.error("score needs recorded response files")
    try:
        corpus, overlay = load(args.corpus)
        if args.mode == "check":
            for case in corpus.cases:
                request = build(case, overlay.get(case.id, {}), args.timeout)
                size = len(request.original_input or "") + sum(
                    len(item.content) for item in request.context
                )
                print(f"{case.id:28} {case.kind:8} {size:6} chars")
            return 0
        files = _record(corpus, overlay, args) if args.mode == "run" else args.paths
        recordings = [ev.load_responses(path) for path in files]
    except ev.CorpusError as error:
        print(f"realistic18: {error}", file=sys.stderr)
        return 1
    repeats = [score(corpus, overlay, recorded) for recorded in recordings]
    failures = [
        {
            "repeat": number,
            "case": case_id,
            "failed": row.failed,
            "hard": row.hard,
            "why": row.why,
        }
        for number, rows in enumerate(repeats, 1)
        for case_id, row in rows.items()
        if row.failed
    ]
    report = {"summary": summary(repeats, recordings), "failures": failures}
    print(json.dumps(report, ensure_ascii=False, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
