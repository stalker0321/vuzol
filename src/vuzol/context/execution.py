"""Configured execution constraints shared by routing and worker context."""

import hashlib
import json

from vuzol.config.models import ProjectConfig
from vuzol.providers.domain import ContextItem

# Harness-owned working discipline, measured by vuzol.execution.efficiency rather than
# injected as a skill. Keep each line short: this ships with every executor turn.
EXECUTION_DISCIPLINE = (
    "Batch reconnaissance: list what you need, then read or search it in one pass.",
    "Bound reads: read targeted ranges or search hits; never re-read an unchanged file.",
    "Preflight dependencies once, in one command, before editing; do not re-probe.",
    "Stop as soon as every required check passes; do not re-run or re-inspect green work.",
    "Never poll with sleep/watch loops; run commands to completion under a timeout.",
    "Do not repeat a failing command unchanged; change the approach or report the blocker.",
)


def execution_constraints_context(
    project: ProjectConfig | None,
    *,
    dependency_provisioning_enabled: bool,
) -> ContextItem | None:
    """Expose actual configured checks/install policy, not a new task or plan."""
    if project is None:
        return None
    body = json.dumps(
        {
            "project_id": project.id,
            "trusted_validation_commands": [list(c.argv) for c in project.validation_commands],
            "dependency_provisioning_enabled": dependency_provisioning_enabled,
            "execution_discipline": list(EXECUTION_DISCIPLINE),
            "instruction": (
                "These are runtime facts, not permission to change the user's goal. "
                "Create meaningful tests for configured validation commands. "
                "When dependency provisioning is disabled, use available tools without introducing "
                "packages that cannot be installed under this policy. If the agreed scope needs "
                "unavailable dependencies, report the missing setup rather than claiming success. "
                "Do not publish or start servers: result apply/publication remains "
                "owner-controlled."
            ),
        },
        ensure_ascii=False,
        sort_keys=True,
    )
    return ContextItem(
        source="system_execution_constraints",
        reference=f"project:{project.id}:execution",
        content=body,
        content_hash=hashlib.sha256(body.encode()).hexdigest(),
    )
