"""Unit tests for Claude and Antigravity subscription limit collectors."""

from __future__ import annotations

import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

from tests.unit.providers.test_pi_adapter import profile as base_profile
from vuzol.providers.stream_cli import (
    claude_rate_limit_snapshot_path,
    extract_claude_rate_limits,
    record_claude_rate_limits,
)
from vuzol.providers.subscription_limits import (
    collect_profile_limits,
    format_subscription_limits_html,
    parse_agy_usage_tsv,
)


def _prof(provider: str, state_dir: Path, account_id: str | None = None):
    return base_profile().model_copy(
        update={
            "id": f"{provider}-a-main",
            "account_id": account_id or f"{provider}-a",
            "provider": provider,
            "state_directory": state_dir,
        }
    )


def test_parse_agy_usage_tsv_and_render(tmp_path: Path) -> None:
    prof = _prof("agy", tmp_path / "agy-a")
    observed = datetime(2026, 12, 12, 0, 0, tzinfo=UTC)
    tsv = (
        "Gemini Models\tWeekly Limit Remaining\t48%\t2026-12-17T01:33:44Z\n"
        "Gemini Models\tFive Hour Limit Remaining\t14%\t2026-12-12T00:12:16Z\n"
        "Claude and GPT models\tWeekly Limit Remaining\t100%\t\n"
    )
    snap = parse_agy_usage_tsv(prof, tsv, observed)
    assert snap is not None and snap.ok
    assert snap.company == "Google / Antigravity"
    assert snap.plan_label == "Antigravity"
    assert snap.five_hour.available and snap.five_hour.remaining_percent == 14
    assert snap.weekly.available and snap.weekly.remaining_percent == 48
    html_lines = format_subscription_limits_html([snap], html_escape=str, now=observed)
    joined = "\n".join(html_lines)
    assert "Google / Antigravity" in joined and "86%" in joined and "52%" in joined


def test_collect_agy_handles_not_logged_in_and_timeout(tmp_path: Path) -> None:
    prof = _prof("agy", tmp_path / "agy-a")
    observed = datetime(2026, 12, 12, 0, 0, tzinfo=UTC)
    not_logged = subprocess.CompletedProcess(
        ["docker"], 1, "", "Error: not signed in; run 'agy login'"
    )
    with patch("vuzol.providers.subscription_limits._run_sandbox_cli", return_value=not_logged):
        snap = collect_profile_limits(prof, now=observed, sandbox_image="vuzol-sandbox@sha256:x")
    assert not snap.ok and snap.detail == "cli_not_logged_in"

    with patch(
        "vuzol.providers.subscription_limits._run_sandbox_cli",
        side_effect=subprocess.TimeoutExpired(["docker"], 25),
    ):
        snap2 = collect_profile_limits(prof, now=observed, sandbox_image="vuzol-sandbox@sha256:x")
    assert not snap2.ok and snap2.detail == "usage_timeout"


def test_extract_and_collect_claude_limits(tmp_path: Path) -> None:
    state_dir = tmp_path / "claude-a"
    state_dir.mkdir()
    prof = _prof("claude", state_dir)
    observed = datetime(2026, 12, 11, 22, 0, tzinfo=UTC)
    reset_5h = int(datetime(2026, 12, 12, 1, 0, tzinfo=UTC).timestamp())
    reset_7d = int(datetime(2026, 12, 15, 0, 0, tzinfo=UTC).timestamp())
    events = [
        {
            "type": "rate_limit_event",
            "rate_limit_info": {
                "unifiedWindows": {
                    "five_hour": {"utilization": 0.59, "resetsAt": reset_5h},
                    "seven_day": {"utilization": 0.13, "resetsAt": reset_7d},
                }
            },
        }
    ]
    extracted = extract_claude_rate_limits(events, observed_at=observed)
    assert extracted is not None
    assert extracted["five_hour"]["remaining_percent"] == 41
    assert extracted["weekly"]["remaining_percent"] == 87

    record_claude_rate_limits(state_dir, "claude-a", extracted)
    assert claude_rate_limit_snapshot_path(state_dir, "claude-a").is_file()

    auth_ok = subprocess.CompletedProcess(
        ["docker"], 0, json.dumps({"loggedIn": True, "planTier": "pro"}), ""
    )
    with patch("vuzol.providers.subscription_limits._run_sandbox_cli", return_value=auth_ok):
        snap = collect_profile_limits(prof, now=observed, sandbox_image="vuzol-sandbox@sha256:x")
    assert snap.ok and snap.company == "Anthropic / Claude" and snap.plan_label == "Pro"
    assert snap.five_hour.remaining_percent == 41
    assert snap.weekly.remaining_percent == 87

    # After 5h window expires, 5h refills to 100% while 7d stays at 87%.
    later = datetime(2026, 12, 12, 2, 0, tzinfo=UTC)
    with patch("vuzol.providers.subscription_limits._run_sandbox_cli", return_value=auth_ok):
        snap_later = collect_profile_limits(prof, now=later, sandbox_image="vuzol-sandbox@sha256:x")
    assert snap_later.five_hour.remaining_percent == 100
    assert snap_later.weekly.remaining_percent == 87


def test_collect_claude_probes_with_haiku_when_stale_or_forced(tmp_path: Path) -> None:
    from datetime import timedelta

    state_dir = tmp_path / "claude-a"
    state_dir.mkdir()
    prof = _prof("claude", state_dir)
    t0 = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
    reset_5h = int((t0 + timedelta(hours=4)).timestamp())
    reset_7d = int((t0 + timedelta(days=5)).timestamp())
    stream_out = "\n".join(
        [
            json.dumps({"type": "system", "subtype": "init"}),
            json.dumps(
                {
                    "type": "rate_limit_event",
                    "rate_limit_info": {
                        "unifiedWindows": {
                            "five_hour": {"utilization": 0.12, "resetsAt": reset_5h},
                            "seven_day": {"utilization": 0.25, "resetsAt": reset_7d},
                        }
                    },
                }
            ),
            json.dumps({"type": "result", "subtype": "success", "result": "ok"}),
        ]
    )
    auth_ok = subprocess.CompletedProcess(
        ["docker"], 0, json.dumps({"loggedIn": True, "subscriptionType": "max"}), ""
    )
    probe_ok = subprocess.CompletedProcess(["docker"], 0, stream_out, "")

    calls: list[tuple[str, ...]] = []

    def fake_cli(*args, **kwargs):
        calls.append(tuple(kwargs["argv"]))
        if kwargs["argv"][:3] == ("claude", "auth", "status"):
            return auth_ok
        return probe_ok

    # No cache yet -> probe runs automatically with haiku + low effort.
    with patch("vuzol.providers.subscription_limits._run_sandbox_cli", side_effect=fake_cli):
        snap = collect_profile_limits(prof, now=t0, sandbox_image="vuzol-sandbox@sha256:x")
    assert (
        snap.ok and snap.five_hour.remaining_percent == 88 and snap.weekly.remaining_percent == 75
    )
    assert len(calls) == 2
    assert "--model" in calls[1] and "haiku" in calls[1]
    assert "--effort" in calls[1] and "low" in calls[1]
    assert claude_rate_limit_snapshot_path(state_dir, "claude-a").is_file()

    # Fresh cache (+10m) without force -> skips probe.
    calls.clear()
    with patch("vuzol.providers.subscription_limits._run_sandbox_cli", side_effect=fake_cli):
        snap_fresh = collect_profile_limits(
            prof, now=t0 + timedelta(minutes=10), sandbox_image="vuzol-sandbox@sha256:x"
        )
    assert len(calls) == 1
    assert snap_fresh.five_hour.remaining_percent == 88

    # Forced refresh even with fresh cache -> runs probe again.
    calls.clear()
    with patch("vuzol.providers.subscription_limits._run_sandbox_cli", side_effect=fake_cli):
        collect_profile_limits(
            prof,
            now=t0 + timedelta(minutes=10),
            sandbox_image="vuzol-sandbox@sha256:x",
            force_claude_probe=True,
        )
    assert len(calls) == 2
