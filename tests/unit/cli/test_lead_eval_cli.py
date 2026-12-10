"""vuzol-lead-eval: offline corpus validation, replay, comparison and the live wiring."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from vuzol.cli import lead_eval
from vuzol.config.models import LaunchMode, ProviderProfileConfig, ProviderRole
from vuzol.leadership.evaluation import DEFAULT_CORPUS, load_report
from vuzol.providers.domain import NormalizedUsage, ProviderResult, ProviderResultStatus
from vuzol.providers.openai import OpenAICompatibleAdapter

ROOT = Path(__file__).resolve().parents[3]
CORPUS = ROOT / DEFAULT_CORPUS
REFERENCE = ROOT / "tests/fixtures/leadership/eval_reference_responses.v1.json"


def _run(*argv: str | Path) -> int:
    return lead_eval.main(["--corpus", str(CORPUS), *map(str, argv)])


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
            "credential_reference": "env:LEAD_EVAL_TOKEN",
            **changes,
        }
    )


def test_validate_corpus_reports_the_breakdown(capsys: pytest.CaptureFixture[str]) -> None:
    assert _run("--validate-corpus") == 0

    out = capsys.readouterr().out
    assert "corpus v1 (awaiting_owner_review) ok: 20 cases" in out
    assert "risky/planner=2" in out


def test_validate_corpus_fails_closed(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    broken = tmp_path / "corpus.json"
    broken.write_text(json.dumps({"schema": "lead-eval-corpus.v1"}), encoding="utf-8")

    assert lead_eval.main(["--corpus", str(broken), "--validate-corpus"]) == 1

    assert capsys.readouterr().err.startswith("vuzol-lead-eval: corpus: version")


def test_replay_writes_a_reproducible_report(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    first, second = tmp_path / "a.json", tmp_path / "b.json"

    assert _run("--replay", REFERENCE, "--output", first) == 0
    assert _run("--replay", REFERENCE, "--output", second) == 0

    assert first.read_bytes() == second.read_bytes()
    assert load_report(first).score == 1.0
    assert "replay reference: score 1.0000, 20/20 cases passed" in capsys.readouterr().out


def test_replay_prints_the_report_to_stdout(capsys: pytest.CaptureFixture[str]) -> None:
    assert _run("--replay", REFERENCE) == 0

    report = json.loads(capsys.readouterr().out)
    assert report["summary"]["passed_cases"] == 20


def test_replay_rejects_responses_for_unknown_cases(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    responses = tmp_path / "responses.json"
    responses.write_text(
        json.dumps({"schema": "lead-eval-responses.v1", "responses": {"ghost": {"output": {}}}}),
        encoding="utf-8",
    )

    assert _run("--replay", responses) == 1

    assert "unknown cases: ghost" in capsys.readouterr().err


def _reports(tmp_path: Path) -> tuple[Path, Path]:
    baseline, candidate = tmp_path / "baseline.json", tmp_path / "candidate.json"
    assert _run("--replay", REFERENCE, "--output", baseline) == 0
    data = json.loads(REFERENCE.read_text(encoding="utf-8"))
    data["model"] = "cheap"
    data["responses"]["trivial-lead-readme-typo"]["output"] = "not json"
    responses = tmp_path / "cheap.json"
    responses.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    assert _run("--replay", responses, "--output", candidate) == 0
    return baseline, candidate


def test_compare_prints_a_table(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    baseline, candidate = _reports(tmp_path)
    capsys.readouterr()

    assert _run("--compare", baseline, candidate) == 0

    out = capsys.readouterr().out
    assert "corpus v1: reference -> cheap" in out
    assert "regressions: 1" in out
    assert "  trivial-lead-readme-typo: 1.00 -> 0.00 lost contract," in out
    assert "input tokens" in out and "n/a" in out
    assert "improvements: 0" in out


def test_compare_shows_gained_criteria(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    baseline, candidate = _reports(tmp_path)
    capsys.readouterr()

    assert _run("--compare", candidate, baseline) == 0

    assert "  trivial-lead-readme-typo: 0.00 -> 1.00 gained contract," in capsys.readouterr().out


def test_compare_prints_json(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    baseline, candidate = _reports(tmp_path)
    capsys.readouterr()

    assert _run("--compare", baseline, candidate, "--json") == 0

    data = json.loads(capsys.readouterr().out)
    assert data["regressions"][0]["case_id"] == "trivial-lead-readme-typo"
    assert data["score_delta"] < 0


def test_compare_rejects_unreadable_reports(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run("--compare", tmp_path / "a.json", tmp_path / "b.json") == 1
    assert "report unreadable" in capsys.readouterr().err


def test_record_needs_a_live_profile(tmp_path: Path) -> None:
    with pytest.raises(SystemExit) as raised:
        _run("--replay", REFERENCE, "--record", tmp_path / "r.json")
    assert raised.value.code == 2


def test_a_mode_is_required() -> None:
    with pytest.raises(SystemExit) as raised:
        _run()
    assert raised.value.code == 2


class _Adapter:
    async def execute(self, request, profile, cancellation):
        return ProviderResult(
            status=ProviderResultStatus.SUCCEEDED,
            text="not json",
            usage=NormalizedUsage(input_tokens=10, output_tokens=2, duration_ms=1),
            adapter_version="test",
        )

    async def health(self, profile):
        raise NotImplementedError


def test_profile_run_writes_report_and_replayable_responses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(lead_eval, "live_target", lambda profile_id: (_profile(), _Adapter()))
    report, recorded = tmp_path / "live.json", tmp_path / "recorded.json"

    assert _run("--profile", "eval", "--output", report, "--record", recorded) == 0

    live = load_report(report)
    assert live.mode == "live"
    assert live.validation_failures == 20
    assert live.input_tokens == 200
    replayed = tmp_path / "replayed.json"
    assert _run("--replay", recorded, "--output", replayed) == 0
    assert load_report(replayed).cases == live.cases


def test_profile_run_without_record(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(lead_eval, "live_target", lambda profile_id: (_profile(), _Adapter()))

    assert _run("--profile", "eval") == 0

    assert json.loads(capsys.readouterr().out)["mode"] == "live"


def _runtime(monkeypatch: pytest.MonkeyPatch, *profiles: ProviderProfileConfig) -> None:
    by_id = {profile.id: profile for profile in profiles}

    def get(profile_id: str) -> ProviderProfileConfig:
        if profile_id not in by_id:
            raise ValueError(f"unknown profile ID: {profile_id}")
        return by_id[profile_id]

    runtime = SimpleNamespace(
        settings=SimpleNamespace(secret_file_root=Path("/nonexistent")),
        registries=SimpleNamespace(profiles=SimpleNamespace(get=get, items=lambda: profiles)),
    )
    monkeypatch.setattr(lead_eval, "get_runtime_configuration", lambda **_: runtime)


def test_live_target_builds_an_openai_compatible_adapter(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LEAD_EVAL_TOKEN", "secret")
    _runtime(monkeypatch, _profile())

    profile, adapter = lead_eval.live_target("eval")

    assert profile.id == "eval"
    assert isinstance(adapter, OpenAICompatibleAdapter)


@pytest.mark.parametrize(
    ("profile", "message"),
    [
        (_profile(provider="other-api"), "not an OpenAI-compatible"),
        (_profile(credential_reference=None, credential_required=False), "no credential"),
    ],
)
def test_live_target_rejects_unusable_profiles(
    monkeypatch: pytest.MonkeyPatch, profile: ProviderProfileConfig, message: str
) -> None:
    _runtime(monkeypatch, profile)

    with pytest.raises(ValueError, match=message):
        lead_eval.live_target("eval")


def test_profile_errors_exit_nonzero(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    _runtime(monkeypatch, _profile())

    assert _run("--profile", "missing") == 1

    assert "unknown profile ID: missing" in capsys.readouterr().err
