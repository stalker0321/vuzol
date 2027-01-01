"""Email draft safety guards: block noreply/placeholders and always render the exact draft."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from vuzol.assistant import service as assistant_service
from vuzol.assistant.mail import (
    Offer,
    draft_has_placeholder,
    email_draft_block_reason,
    format_email_draft_html,
    is_noreply_address,
)
from vuzol.assistant.schemas import EmailDraft
from vuzol.assistant.service import AssistantWorker, _render_offer_html
from vuzol.config.settings import AssistantSettings


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.mark.parametrize(
    ("address", "expected"),
    [
        ("noreply@booking.com", True),
        ("no-reply@example.com", True),
        ("do-not-reply@host.org", True),
        ("notifications@service.io", True),
        ("no_reply+abc@service.io", True),
        ("legal@company.com", False),
        ("host@hotel.es", False),
    ],
)
def test_is_noreply_address(address: str, expected: bool) -> None:
    assert is_noreply_address(address) is expected


@pytest.mark.parametrize(
    ("subject", "body", "expected"),
    [
        ("Re: Booking", "My phone is [вставьте сюда ваш номер телефона].", True),
        ("Re: Booking", "Call me at [your phone number].", True),
        ("Re: Booking", "Phone: {{phone}}", True),
        ("Re: Booking", "Number: <ваш номер>", True),
        ("Re: Booking", "Send TBD later.", True),
        ("[Booking #12345] Question", "Hello, my number is +31612103531.", False),
    ],
)
def test_draft_has_placeholder(subject: str, body: str, expected: bool) -> None:
    draft = EmailDraft(to="host@hotel.es", subject=subject, body=body)
    assert draft_has_placeholder(draft) is expected


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("to", "body", "expected_reason"),
    [
        ("noreply@booking.com", "My number is +31612103531.", "noreply"),
        ("host@hotel.es", "My phone is [вставьте номер].", "placeholder"),
    ],
)
async def test_send_email_blocks_unsafe_drafts(to: str, body: str, expected_reason: str) -> None:
    draft = EmailDraft(to=to, subject="Booking", body=body)
    assert email_draft_block_reason(draft) == expected_reason
    google = SimpleNamespace(send_email=AsyncMock())
    worker = AssistantWorker(
        AsyncMock(),
        AssistantSettings(
            enabled=True,
            profile_id="test",
            chat_id=-1003950752781,
            message_thread_id=1038,
        ),
        model=AsyncMock(),
        projects=lambda: (),
        submit=AsyncMock(),
        send=AsyncMock(),
        clear_buttons=AsyncMock(),
        google=google,  # type: ignore[arg-type]
    )
    msg = await worker._send_email(draft)
    assert msg.startswith("⚠️")
    google.send_email.assert_not_awaited()


def test_usable_downgrades_unsafe_email_offers_to_notice() -> None:
    worker = AssistantWorker(
        AsyncMock(),
        AssistantSettings(
            enabled=True,
            profile_id="test",
            chat_id=-1003950752781,
            message_thread_id=1038,
        ),
        model=AsyncMock(),
        projects=lambda: (),
        submit=AsyncMock(),
        send=AsyncMock(),
        clear_buttons=AsyncMock(),
    )
    noreply_offer = Offer(
        kind="email",
        text="Хост просит номер телефона",
        label="Отправить",
        email=EmailDraft(to="noreply@booking.com", subject="Hi", body="Phone: +31612103531"),
    )
    placeholder_offer = Offer(
        kind="email",
        text="Указать номер",
        label="Отправить",
        email=EmailDraft(to="host@hotel.es", subject="Hi", body="Phone: [вставьте ваш номер]"),
    )
    valid_offer = Offer(
        kind="email",
        text="Отказ от арбитража",
        label="Отправить",
        email=EmailDraft(to="legal@company.com", subject="Opt-out", body="I opt out."),
    )
    result = worker._usable([noreply_offer, placeholder_offer, valid_offer], datetime.now(UTC))
    assert len(result) == 3
    assert result[0].kind == "notice" and result[0].email is None
    assert "```\nPhone: +31612103531\n```" in result[0].text
    assert result[1].kind == "notice" and result[1].email is None
    assert "```\nPhone: [вставьте ваш номер]\n```" in result[1].text
    assert result[2].kind == "email" and result[2].email is not None


@pytest.mark.anyio
async def test_offer_renders_exact_email_draft_preview(monkeypatch: pytest.MonkeyPatch) -> None:
    draft = EmailDraft(to="legal@company.com", subject="Opt-out <now>", body="I opt out & confirm.")
    offer = Offer(kind="email", text="Отказ от арбитража", label="Отправить", email=draft)

    preview_html = _render_offer_html(offer)
    assert "<b>Кому:</b> legal@company.com" in preview_html
    assert "<b>Тема:</b> Opt-out &lt;now&gt;" in preview_html
    assert "<pre>I opt out &amp; confirm.</pre>" in preview_html
    assert "<blockquote>" not in preview_html
    assert format_email_draft_html(draft) in preview_html

    scheduled: list[dict[str, object]] = []

    async def fake_schedule(_session: object, **kwargs: object) -> None:
        scheduled.append(kwargs)

    monkeypatch.setattr(assistant_service, "schedule", fake_schedule)
    session = SimpleNamespace(
        scalar=AsyncMock(return_value=None), add=lambda _obj: None, flush=AsyncMock()
    )
    worker = AssistantWorker(
        AsyncMock(),
        AssistantSettings(
            enabled=True,
            profile_id="test",
            chat_id=-1003950752781,
            message_thread_id=1038,
        ),
        model=AsyncMock(),
        projects=lambda: (),
        submit=AsyncMock(),
        send=AsyncMock(),
        clear_buttons=AsyncMock(),
    )
    await worker._offer(session, [offer], f"key:{uuid.uuid4()}")  # type: ignore[arg-type]
    assert len(scheduled) == 1
    payload = scheduled[0]["payload"]
    assert isinstance(payload, dict)
    html = str(payload["html"])
    assert "<b>Кому:</b> legal@company.com" in html
    assert "<b>Тема:</b> Opt-out &lt;now&gt;" in html
    assert "<pre>I opt out &amp; confirm.</pre>" in html
    assert "<blockquote>" not in html
