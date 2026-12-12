"""Unit tests for inbox comment-with-forward question detection."""
# ruff: noqa: RUF001

from __future__ import annotations

import pytest

from vuzol.inbox.service import _comment_question


@pytest.mark.parametrize(
    "comment,model_q,expected",
    [
        ("заведется на моей 4060 8гб?", None, "заведется на моей 4060 8гб?"),
        (
            "о, слушай збс моделька. а на чем такое можно запустить? и какие трейд оффы",
            None,
            "о, слушай збс моделька. а на чем такое можно запустить? и какие трейд оффы",
        ),
        (
            "посмотри плюсы и минусы для локального запуска",
            None,
            "посмотри плюсы и минусы для локального запуска",
        ),
        ("почитать на выходных", None, None),
        ("", None, None),
        ("почитать", "стоит ли читать?", "стоит ли читать?"),
    ],
)
def test_comment_question_fallback(comment: str, model_q: str | None, expected: str | None) -> None:
    assert _comment_question(comment, model_q) == expected
