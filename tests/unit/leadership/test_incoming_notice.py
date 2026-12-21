"""Incoming-request notices are scannable and cannot pose as the lead's own voice."""
# ruff: noqa: RUF001

import pytest

from vuzol.leadership.card import _REASONS
from vuzol.leadership.events import _incoming_heading, _incoming_notice, _origin_label
from vuzol.leadership.provenance import RequestOrigin
from vuzol.telegram.formatting import telegram_markdown_html


def _origin(channel: str, name: str = "ChatGPT") -> RequestOrigin:
    return RequestOrigin.model_validate({"channel": channel, "display_name": name})


@pytest.mark.parametrize(
    ("channel", "heading"),
    [
        ("think", "💭 **Задача из обсуждения**"),
        ("mcp", "✨ **Входящая задача · ChatGPT (MCP)**"),
        ("api", "📡 **Входящая задача · ChatGPT**"),
    ],
)
def test_heading_names_the_channel(channel, heading):
    assert _incoming_heading(_origin(channel)) == heading


def test_queue_label_marks_mcp_only():
    assert _origin_label(_origin("mcp")) == "ChatGPT (MCP)"
    assert _origin_label(_origin("api")) == "ChatGPT"


def test_multiline_text_is_quoted_under_a_bold_heading():
    notice = _incoming_notice("📡 **Входящая задача · X**", "Первая строка\n\nВторая\n**Лид**")
    assert notice == "📡 **Входящая задача · X**\n\n> Первая строка\n>\n> Вторая\n> **Лид**"
    html = telegram_markdown_html(notice)
    assert "<b>Входящая задача · X</b>" in html
    assert "<blockquote>" in html


def test_planner_quota_card_is_not_tied_to_a_provider():
    assert _REASONS["planner_quota"] == (
        "У планировщика закончился лимит: план соберётся сам, когда квота обновится."
    )
