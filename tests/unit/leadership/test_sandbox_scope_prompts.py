"""Plan items hold sandbox work only; GitHub, CI and delivery are the lead's own commands."""

from __future__ import annotations

import uuid
from collections.abc import Callable

import pytest
from tests.unit.leadership.test_tool_loop import profile as lead_profile
from tests.unit.leadership.test_tool_loop import snapshot

from vuzol.config.settings import HardLimits
from vuzol.leadership.planning import planner_request
from vuzol.leadership.provider_model import _prompt


def _planner_prompt() -> str:
    request = planner_request(uuid.uuid4(), {}, (), lead_profile(), HardLimits(), 60)
    return request.original_input


def test_planner_forbids_items_a_sandbox_worker_cannot_execute() -> None:
    prompt = _planner_prompt()
    assert "Sandbox workers are offline and have no GitHub or Telegram access" in prompt
    assert "the project lead runs those actions directly, between or after plan items" in prompt
    for forbidden in (
        "create a GitHub repository or push to it",
        "to trigger or poll GitHub Actions CI",
        "to ask for the owner's permission as a standalone step",
        "to deliver files or APKs to Telegram",
    ):
        assert forbidden in prompt
    assert "ONLY work a sandbox worker can execute: code, tests, workflow YAML" in prompt


def test_lead_requests_only_sandbox_steps_and_plans_ci_fixes() -> None:
    prompt = _prompt(snapshot())
    assert "ask ONLY for sandbox-executable coding or data steps" in prompt
    assert (
        "you run propose_github_repo, push_github_repo, check_github_ci and deliver_file yourself"
        in prompt
    )
    assert "When last_ci_conclusion is 'failure'" in prompt
    assert "call request_plan with the CI error excerpt in constraints" in prompt
    assert "A failed GitHub Actions build is also a reason to plan a fix" in prompt


@pytest.mark.parametrize("build", (_planner_prompt, lambda: _prompt(snapshot())))
def test_prompts_require_the_ci_branch_trigger_and_explain_no_run(
    build: Callable[[], str],
) -> None:
    prompt = build()
    assert "intermediate CI builds to branch ci (and final code to main)" in prompt
    assert "MUST include ci in on.push.branches" in prompt
    assert "branches: [main, ci]" in prompt
    assert "workflow_dispatch:" in prompt
    assert "no_run" in prompt


def test_lead_does_not_poll_a_no_run_commit_again() -> None:
    prompt = _prompt(snapshot())
    assert "(no workflow run started), do NOT call check_github_ci again" in prompt
    assert "call request_plan to add ci to on.push.branches" in prompt


def test_lead_appends_to_a_blocked_item_without_skipping_on_its_own() -> None:
    prompt = _prompt(snapshot())
    assert "can append steps after it without skip_item" in prompt
    assert "Only when the owner asks in this very message to drop or replace that item" in prompt
