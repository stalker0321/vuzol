"""Shared runtime constraints remain available after planner retirement."""

import hashlib
import json
from types import SimpleNamespace

import pytest

from vuzol.context.execution import EXECUTION_DISCIPLINE, execution_constraints_context
from vuzol.context.resolver import estimate_tokens


@pytest.mark.parametrize("enabled", [False, True])
def test_actual_execution_policy_is_explicit_bounded_context(enabled):
    project = SimpleNamespace(
        id="afterword", validation_commands=[SimpleNamespace(argv=("make", "test"))]
    )
    item = execution_constraints_context(project, dependency_provisioning_enabled=enabled)
    body = json.loads(item.content)
    assert body["trusted_validation_commands"] == [["make", "test"]]
    assert body["dependency_provisioning_enabled"] is enabled
    assert item.content_hash == hashlib.sha256(item.content.encode()).hexdigest()
    assert execution_constraints_context(None, dependency_provisioning_enabled=enabled) is None


def test_execution_discipline_is_short_structured_harness_guidance():
    project = SimpleNamespace(id="afterword", validation_commands=[])
    item = execution_constraints_context(project, dependency_provisioning_enabled=False)
    directives = json.loads(item.content)["execution_discipline"]

    assert directives == list(EXECUTION_DISCIPLINE)
    assert all(len(line) <= 100 for line in directives)
    joined = " ".join(directives).lower()
    for behavior in ("batch", "bound reads", "preflight", "stop as soon", "poll", "failing"):
        assert behavior in joined
    assert estimate_tokens(item.content.encode()) <= 400
