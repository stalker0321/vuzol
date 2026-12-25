"""Safe CommonMark rendering for Telegram's supported HTML subset."""

from __future__ import annotations

import html
from collections.abc import Sequence
from html.parser import HTMLParser
from typing import cast
from urllib.parse import urlparse

from markdown_it import MarkdownIt
from markdown_it.token import Token

_MARKDOWN = MarkdownIt("commonmark")
_RICH_MARKDOWN = MarkdownIt("commonmark").enable(["table", "strikethrough"])
_FOLDED_QUOTE_CHARS = 400
_RICH_BLOCK_TAGS = frozenset(
    {
        "p",
        "blockquote",
        "ul",
        "ol",
        "li",
        "table",
        "tr",
        "th",
        "td",
        "h1",
        "h2",
        "h3",
        "h4",
        "h5",
        "h6",
    }
)


def telegram_rich_html(markdown: str) -> str | None:
    """Safe text-only rich post; excessive structure falls back to ordinary parts.

    Never pass model HTML, remote media or interactive buttons to Telegram.
    Raw HTML and image syntax are escaped/represented as text, as in our
    ordinary renderer. The transport's limits are not reply-schema limits.
    """
    output: list[str] = []
    blocks = 0
    for token in _RICH_MARKDOWN.parse(markdown):
        if token.level >= 16:
            return None
        if token.type == "inline":
            output.append(_render_inline(token.children or []))
        elif token.nesting and token.tag in _RICH_BLOCK_TAGS:
            if token.nesting == 1:
                blocks += 1
                attribute = ""
                if token.tag == "ol" and token.attrGet("start") is not None:
                    attribute = f' start="{int(str(token.attrGet("start")))}"'
                if token.tag in {"th", "td"}:
                    alignment = str(token.attrGet("style") or "").removeprefix("text-align:")
                    if alignment in {"left", "center", "right"}:
                        attribute = f' align="{alignment}"'
                output.append(f"<{token.tag}{attribute}>")
            else:
                output.append(f"</{token.tag}>")
        elif token.type in {"fence", "code_block"}:
            blocks += 1
            language = token.info.strip().split(maxsplit=1)[0] if token.info.strip() else ""
            attribute = f' class="language-{html.escape(language, quote=True)}"' if language else ""
            output.append(f"<pre><code{attribute}>{html.escape(token.content)}</code></pre>")
        elif token.type == "hr":
            blocks += 1
            output.append("<hr/>")
        elif token.type == "html_block":
            blocks += 1
            output.append(f"<p>{html.escape(token.content)}</p>")
        if blocks > 500:
            return None
    rendered = "".join(output)
    # A conservative wire bound also leaves room for tags/escaped entities.
    # Bigger replies still use the complete durable ordinary-message path.
    return rendered if rendered and len(rendered) <= 32_768 else None


def telegram_answer_rich_html(markdown: str) -> str | None:
    """Prefer rich answers for length or structure that ordinary HTML flattens."""
    rendered = telegram_rich_html(markdown)
    if rendered is not None and (
        len(markdown) > 300
        or any(
            f"<{tag}>" in rendered
            for tag in ("table", "ul", "ol", "h1", "h2", "h3", "h4", "h5", "h6")
        )
        or '<ol start="' in rendered
    ):
        return rendered
    return None


def telegram_markdown_parts(markdown: str, *, limit: int = 4096) -> tuple[tuple[str, str], ...]:
    """Losslessly split rendered text, keeping tags/entities valid in every part.

    Count UTF-16 units conservatively, never raw HTML length. Each tuple holds
    formatted HTML and an escaped plain-text fallback for that exact part.
    """
    if limit < 2:
        raise ValueError("message limit must accommodate a Unicode code point")
    splitter = _TelegramHtmlSplitter(limit)
    splitter.feed(telegram_markdown_html(markdown))
    splitter.close()
    return splitter.finish()


class _TelegramHtmlSplitter(HTMLParser):
    """Only consumes the safe, balanced subset emitted by our renderer."""

    def __init__(self, limit: int) -> None:
        super().__init__(convert_charrefs=False)
        self.limit = limit
        self.parts: list[tuple[str, str]] = []
        self.tags: list[tuple[str, str]] = []
        self.markup: list[str] = []
        self.plain: list[str] = []
        self.units = 0

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        opening = self.get_starttag_text()
        assert opening is not None
        self.tags.append((tag, opening))
        self.markup.append(opening)

    def handle_endtag(self, tag: str) -> None:
        assert self.tags and self.tags[-1][0] == tag
        self.tags.pop()
        self.markup.append(f"</{tag}>")

    def handle_data(self, data: str) -> None:
        offset = 0
        while offset < len(data):
            available = self.limit - self.units
            end = offset
            units = 0
            while end < len(data):
                width = 2 if ord(data[end]) > 0xFFFF else 1
                if units + width > available:
                    break
                units += width
                end += 1
            if end == offset:
                self._flush()
                continue
            if end < len(data):
                # Prefer a line/word boundary, retaining the delimiter itself.
                boundary = max(data.rfind("\n", offset, end), data.rfind(" ", offset, end))
                if boundary >= offset + (end - offset) // 2:
                    end = boundary + 1
            text = data[offset:end]
            self.markup.append(html.escape(text, quote=False))
            self.plain.append(text)
            self.units += len(text.encode("utf-16-le")) // 2
            offset = end
            if offset < len(data):
                self._flush()

    def handle_entityref(self, name: str) -> None:
        self._entity(f"&{name};")

    def handle_charref(self, name: str) -> None:
        self._entity(f"&#{name};")

    def _entity(self, escaped: str) -> None:
        decoded = html.unescape(escaped)
        width = len(decoded.encode("utf-16-le")) // 2
        if self.units + width > self.limit:
            self._flush()
        self.markup.append(escaped)
        self.plain.append(decoded)
        self.units += width

    def _flush(self) -> None:
        if not self.units:
            return
        closing = "".join(f"</{tag}>" for tag, _ in reversed(self.tags))
        self.parts.append(("".join(self.markup) + closing, html.escape("".join(self.plain))))
        self.markup = [opening for _, opening in self.tags]
        self.plain = []
        self.units = 0

    def finish(self) -> tuple[tuple[str, str], ...]:
        assert not self.tags
        self._flush()
        return tuple(self.parts) or (("", ""),)


def telegram_markdown_html(markdown: str) -> str:
    """Render untrusted CommonMark without passing arbitrary HTML to Telegram."""

    output: list[str] = []
    lists: list[list[object]] = []
    quotes: list[int] = []
    for token in _MARKDOWN.parse(markdown):
        kind = token.type
        if kind == "inline":
            output.append(_render_inline(token.children or []))
        elif kind == "heading_open":
            output.append("<b>")
        elif kind == "heading_close":
            output.append("</b>\n")
        elif kind == "paragraph_close" and not token.hidden:
            output.append("\n\n")
        elif kind == "bullet_list_open":
            lists.append(["bullet", 1])
        elif kind == "ordered_list_open":
            lists.append(["ordered", int(str(token.attrGet("start") or 1))])
        elif kind in {"bullet_list_close", "ordered_list_close"}:
            lists.pop()
            output.append("\n")
        elif kind == "list_item_open":
            indent = "  " * max(0, len(lists) - 1)
            if lists and lists[-1][0] == "ordered":
                number = cast(int, lists[-1][1])
                lists[-1][1] = number + 1
                output.append(f"{indent}{number}. ")
            else:
                output.append(f"{indent}• ")
        elif kind == "list_item_close":
            output.append("\n")
        elif kind == "blockquote_open":
            quotes.append(len(output))
            output.append("<blockquote>")
        elif kind == "blockquote_close":
            opened = quotes.pop()
            # A long quote is detail: Telegram shows its first lines and unfolds it on a tap.
            if sum(map(len, output[opened + 1 :])) > _FOLDED_QUOTE_CHARS:
                output[opened] = "<blockquote expandable>"
            output.append("</blockquote>\n")
        elif kind in {"fence", "code_block"}:
            language = token.info.strip().split(maxsplit=1)[0] if token.info.strip() else ""
            language_attr = (
                f' class="language-{html.escape(language, quote=True)}"' if language else ""
            )
            escaped_code = html.escape(token.content, quote=False)
            output.append(f"<pre><code{language_attr}>{escaped_code}</code></pre>\n")
        elif kind == "hr":
            output.append("────────\n")
        elif kind in {"html_block"}:
            output.append(html.escape(token.content, quote=False))
    return "".join(output).strip()


def _render_inline(tokens: list[Token]) -> str:
    output: list[str] = []
    link_stack: list[bool] = []
    for token in tokens:
        kind = token.type
        if kind == "text":
            output.append(html.escape(token.content, quote=False))
        elif kind == "code_inline":
            output.append(f"<code>{html.escape(token.content, quote=False)}</code>")
        elif kind in {"softbreak", "hardbreak"}:
            output.append("\n")
        elif kind == "strong_open":
            output.append("<b>")
        elif kind == "strong_close":
            output.append("</b>")
        elif kind == "em_open":
            output.append("<i>")
        elif kind == "em_close":
            output.append("</i>")
        elif kind == "s_open":
            output.append("<s>")
        elif kind == "s_close":
            output.append("</s>")
        elif kind == "link_open":
            href = str(token.attrGet("href") or "")
            allowed = _safe_link(href)
            link_stack.append(allowed)
            if allowed:
                output.append(f'<a href="{html.escape(href, quote=True)}">')
        elif kind == "link_close":
            if link_stack.pop():
                output.append("</a>")
        elif kind in {"image", "html_inline"}:
            output.append(html.escape(token.content, quote=False))
    return "".join(output)


def _safe_link(value: str) -> bool:
    parsed = urlparse(value)
    return parsed.scheme.lower() in {"http", "https", "tg", "mailto"}


def fit_lines(lines: Sequence[str], *, limit: int) -> str:
    """Join whole lines within ``limit``; what does not fit is counted, never cut mid-tag."""
    text = "\n".join(lines)
    if len(text) <= limit:
        return text
    kept: list[str] = []
    # Room for the closing note about omitted lines.
    room = limit - 40
    for index, line in enumerate(lines):
        room -= len(line) + 1
        if room < 0:
            return "\n".join([*kept, f"… не поместилось строк: {len(lines) - index}"])
        kept.append(line)
    return text
