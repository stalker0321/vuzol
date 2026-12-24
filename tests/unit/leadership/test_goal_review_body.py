from types import SimpleNamespace

import pytest

# Known import cycle (leadership.persistence -> storage -> providers -> discussion ->
# leadership.persistence) when a leadership module is imported first; see BACKLOG.
import vuzol.storage  # noqa: F401
from vuzol.leadership.evidence import OMITTED_KEY
from vuzol.leadership.verification import citations_admissible, review_body


def goal(scope_revision):
    return SimpleNamespace(
        scope_revision=scope_revision,
        original_request="Добавить parse_duration",
        scope_text="Реализовать format_duration и примеры в README",
        criteria=[{"id": "c1", "description": "README: примеры"}],
    )


def test_unamended_goal_is_reviewed_against_the_request():
    body = review_body(goal(1), "a" * 40, {"README.md": "x"}, None)
    assert body["request"] == "Добавить parse_duration"
    assert "original_request_superseded" not in body


def test_amended_goal_is_reviewed_against_the_current_scope():
    # Live pilot: the reviewer judged the amended goal against its first wording.
    body = review_body(goal(4), "a" * 40, {"README.md": "x"}, None)
    assert body["request"] == "Реализовать format_duration и примеры в README"
    assert body["original_request_superseded"] == "Добавить parse_duration"
    assert body["scope_revision"] == 4 and body["runtime_validation"] == []


def test_the_goal_diff_reaches_the_reviewer_when_captured():
    # Live 2026-11-03: «остальной README не переписывай» was unjudgeable without it.
    body = review_body(goal(1), "a" * 40, {"README.md": "x"}, None, "+## Запуск\n")
    assert body["changes_since_goal_start"] == "+## Запуск\n"
    assert "changes_since_goal_start" not in review_body(goal(1), "a" * 40, {}, None)


_SHOWN = {
    "src/paths.py": "code",
    OMITTED_KEY: "2 files left out for size:\nsrc/02_llm_triage.py\ntests/test_paths.py",
}
_VALIDATION = [{"evidence_path": "runtime/validation/1"}]
_DIFF = "diff --git a/src/03_shortlist.py b/src/03_shortlist.py\n+x\n"


@pytest.mark.parametrize(
    ("cited", "admissible"),
    [
        (["src/paths.py"], True),
        (["runtime/validation/1"], True),
        # The reviewer read this file's diff even though its full text was left out.
        (["src/03_shortlist.py"], True),
        # Live 2026-12-21: 14 correct reviews were thrown away for the extra citation.
        (["src/paths.py", "src/02_llm_triage.py", "tests/test_paths.py"], True),
        # An omitted file alone was never read, so it proves nothing.
        (["src/02_llm_triage.py"], False),
        ([OMITTED_KEY], False),
        (["src/paths.py", "src/invented.py"], False),
        ([], False),
    ],
)
def test_a_pass_cites_shown_evidence_and_may_name_omitted_files(cited, admissible):
    assert citations_admissible(cited, _SHOWN, _VALIDATION, _DIFF) is admissible


def test_a_diff_clipped_out_of_the_prompt_is_not_evidence():
    late = "x" * 9_000 + "\n" + _DIFF
    assert not citations_admissible(["src/03_shortlist.py"], _SHOWN, _VALIDATION, late)


def test_delivered_data_is_shown_and_can_be_cited():
    outputs = [{"evidence_path": "runtime/outputs/s1", "files": [{"path": "cases.sqlite"}]}]
    body = review_body(goal(1), "a" * 40, {"README.md": "x"}, None, None, outputs)
    assert body["runtime_outputs"] == outputs
    assert citations_admissible(["runtime/outputs/s1"], _SHOWN, None, None, outputs)
    assert not citations_admissible(["runtime/outputs/other"], _SHOWN, None, None, outputs)
    assert not citations_admissible(["runtime/outputs/s1"], _SHOWN, None, None)
