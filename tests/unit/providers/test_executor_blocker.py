"""A code worker that gave up says so on its last line."""

import pytest

from vuzol.providers.handlers import executor_blocker


@pytest.mark.parametrize(
    ("text", "reason"),
    [
        ("Tried it.\nVUZOL_BLOCKED: dataset is not mounted\n\n", "dataset is not mounted"),
        ("**VUZOL_BLOCKED: no access**", "no access"),
        ("VUZOL_BLOCKED:", "no reason given"),
        ("VUZOL_BLOCKED: early guess\nThen it worked, all done.", None),
        ("I never needed `VUZOL_BLOCKED: reason`.", None),
        ("Done.", None),
        (None, None),
    ],
)
def test_only_the_final_marker_line_blocks(text, reason) -> None:
    assert executor_blocker(text) == reason
