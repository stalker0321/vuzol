"""An accepted result is applied before the next item may start."""

import uuid

# Known import cycle when a leadership module is imported first; see BACKLOG.
import vuzol.storage  # noqa: F401
from vuzol.leadership.provider_model import parse_lead_response

_TASK, _REVISION, _PACKAGE = (str(uuid.UUID(int=n)) for n in (1, 2, 3))
ACCEPT = {
    "name": "accept_result",
    "reason": "checks passed",
    "payload": {
        "task_id": _TASK,
        "scope_revision": 1,
        "plan_revision_id": _REVISION,
        "spec_revision": "a" * 64,
        "result_commit": "b" * 40,
    },
}
START = {
    "name": "start_task",
    "reason": "next item",
    "payload": {
        "spec": {
            "plan_revision_id": _REVISION,
            "plan_hash": "c" * 64,
            "scope_revision": 1,
            "ordinal": 2,
        }
    },
}
WAIT = {
    "name": "wait_for",
    "reason": "next decision",
    "payload": {"condition": {"kind": "package", "package_id": _PACKAGE}},
}


def names(*commands):
    decision = parse_lead_response({"reply": "", "commands": list(commands)})
    return [command.name for command in decision.commands]


def test_start_in_the_turn_that_accepts_a_result_is_left_to_the_next_wakeup():
    # Live 2026-12-21: 10 of 13 project_task_running refusals were this pair.
    assert names(ACCEPT, START) == ["accept_result"]
    assert names(ACCEPT, START, WAIT) == ["accept_result", "wait_for"]


def test_a_start_without_an_acceptance_is_kept():
    assert names(START) == ["start_task"]
