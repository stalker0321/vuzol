"""How long a goal has waited, in the words of the morning briefing."""

from datetime import timedelta

import pytest

from vuzol.assistant.service import _age, _clipped


@pytest.mark.parametrize(
    ("waited", "text"),
    [
        (timedelta(days=5, hours=23), "5 д"),
        (timedelta(days=1), "1 д"),
        (timedelta(hours=23, minutes=59), "23 ч"),
        (timedelta(minutes=59), "меньше часа"),
        (timedelta(seconds=-1), "меньше часа"),
    ],
)
def test_age(waited: timedelta, text: str) -> None:
    assert _age(waited) == text


def test_only_a_long_text_is_clipped() -> None:
    assert _clipped("слово", 5) == "слово"
    assert _clipped("слово и ещё", 7) == "слово…"
