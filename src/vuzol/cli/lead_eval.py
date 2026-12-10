"""Evaluate project leads and planners on the versioned corpus.

``--validate-corpus`` checks the corpus offline. ``--replay`` scores recorded raw responses
with the real lead and planner contracts. ``--profile`` calls one configured
OpenAI-compatible profile on every case (bypassing goal budgets and the inference ledger)
and can ``--record`` its raw responses so the run replays exactly. ``--compare`` diffs two
reports so a cheaper model can be judged against the baseline.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from vuzol.config import get_runtime_configuration
from vuzol.config.models import LaunchMode, ProviderProfileConfig
from vuzol.config.secrets import ScopedSecretResolver
from vuzol.leadership.evaluation import (
    DEFAULT_CORPUS,
    BaselineComparison,
    CorpusError,
    EvalCorpus,
    EvalReport,
    compare_reports,
    comparison_to_json,
    dump_report,
    load_corpus,
    load_report,
    load_responses,
    replay,
    responses_to_json,
    run_live,
)
from vuzol.providers.catalog import credential_access_policy
from vuzol.providers.openai import OpenAICompatibleAdapter
from vuzol.providers.ports import ProviderAdapter


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="vuzol-lead-eval",
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--corpus", type=Path, default=DEFAULT_CORPUS)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--validate-corpus", action="store_true", help="validate and exit")
    mode.add_argument("--replay", type=Path, metavar="RESPONSES", help="recorded responses")
    mode.add_argument(
        "--compare", type=Path, nargs=2, metavar=("BASELINE", "CANDIDATE"), help="two reports"
    )
    mode.add_argument("--profile", metavar="PROFILE_ID", help="live run on a configured profile")
    parser.add_argument("--output", type=Path, help="report path (default: stdout)")
    parser.add_argument("--record", type=Path, help="with --profile: save raw responses here")
    parser.add_argument("--json", action="store_true", help="with --compare: print JSON")
    parser.add_argument("--timeout", type=int, default=180, help="seconds per live call")
    args = parser.parse_args(argv)
    if args.record and not args.profile:
        parser.error("--record needs --profile")
    try:
        if args.compare:
            comparison = compare_reports(load_report(args.compare[0]), load_report(args.compare[1]))
            print(
                json.dumps(comparison_to_json(comparison), ensure_ascii=False, indent=2)
                if args.json
                else render_comparison(comparison)
            )
            return 0
        corpus = load_corpus(args.corpus)
        if args.validate_corpus:
            print(_corpus_summary(corpus))
            return 0
        if args.replay:
            report = replay(corpus, load_responses(args.replay))
        else:
            profile, adapter = live_target(args.profile)
            report, recorded = asyncio.run(
                run_live(corpus, profile, adapter, timeout_seconds=args.timeout)
            )
            if args.record:
                args.record.write_text(
                    json.dumps(responses_to_json(recorded), ensure_ascii=False, indent=2) + "\n",
                    encoding="utf-8",
                )
    except (CorpusError, ValueError) as error:
        print(f"vuzol-lead-eval: {error}", file=sys.stderr)
        return 1
    _write(report, args.output)
    return 0


def live_target(profile_id: str) -> tuple[ProviderProfileConfig, ProviderAdapter]:
    """One OpenAI-compatible API profile and its adapter. Other launch modes need a sandbox."""
    runtime = get_runtime_configuration(validate_profile_credentials=False)
    profiles = runtime.registries.profiles
    profile = profiles.get(profile_id)
    if profile.provider != "openai-compatible" or profile.launch_mode is not LaunchMode.API:
        raise ValueError(f"profile {profile_id} is not an OpenAI-compatible API profile")
    if profile.credential_reference is None:
        raise ValueError(f"profile {profile_id} has no credential reference")
    resolver = ScopedSecretResolver(
        access_policy=credential_access_policy(profiles.items()),
        secret_file_root=runtime.settings.secret_file_root,
    )
    credential = resolver.get(profile.credential_reference, f"profile:{profile.id}")
    return profile, OpenAICompatibleAdapter(credential=credential)


def render_comparison(comparison: BaselineComparison) -> str:
    def signed(value: float | int | None) -> str:
        return "n/a" if value is None else f"{value:+}"

    lines = [
        f"corpus {comparison.corpus_version}: "
        f"{comparison.baseline_model or '?'} -> {comparison.candidate_model or '?'}",
        f"{'metric':<22}{'value':>12}",
        f"{'baseline score':<22}{comparison.baseline_score:>12.4f}",
        f"{'candidate score':<22}{comparison.candidate_score:>12.4f}",
        f"{'score delta':<22}{signed(comparison.score_delta):>12}",
        f"{'validation failures':<22}{signed(comparison.validation_failures_delta):>12}",
        f"{'input tokens':<22}{signed(comparison.input_tokens_delta):>12}",
        f"{'output tokens':<22}{signed(comparison.output_tokens_delta):>12}",
        f"{'latency ms':<22}{signed(comparison.latency_ms_delta):>12}",
        f"{'unchanged cases':<22}{comparison.unchanged:>12}",
    ]
    for title, deltas in (
        ("regressions", comparison.regressions),
        ("improvements", comparison.improvements),
    ):
        lines.append(f"{title}: {len(deltas)}")
        lines.extend(
            f"  {item.case_id}: {item.baseline_score:.2f} -> {item.candidate_score:.2f}"
            + (f" lost {', '.join(item.lost)}" if item.lost else "")
            + (f" gained {', '.join(item.gained)}" if item.gained else "")
            for item in deltas
        )
    return "\n".join(lines)


def _corpus_summary(corpus: EvalCorpus) -> str:
    counts: dict[str, int] = {}
    for case in corpus.cases:
        key = f"{case.category}/{case.kind}"
        counts[key] = counts.get(key, 0) + 1
    breakdown = ", ".join(f"{key}={value}" for key, value in sorted(counts.items()))
    return (
        f"corpus {corpus.version} ({corpus.status}) ok: {len(corpus.cases)} cases, "
        f"sha256 {corpus.sha256[:12]}; {breakdown}"
    )


def _write(report: EvalReport, output: Path | None) -> None:
    text = dump_report(report)
    if output is None:
        sys.stdout.write(text)
        return
    output.write_text(text, encoding="utf-8")
    print(
        f"{report.mode} {report.model or '?'}: score {report.score:.4f}, "
        f"{report.passed_cases}/{len(report.cases)} cases passed, "
        f"{report.validation_failures} validation failures -> {output}"
    )


if __name__ == "__main__":
    raise SystemExit(main())
