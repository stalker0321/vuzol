"""Unit tests for HTML mail extraction, email drafts, recurring reminders, and watches."""

from __future__ import annotations

import base64
import json
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import AsyncMock

import httpx
import pytest

from vuzol.assistant.google import GoogleAccount, GoogleError, _message_text
from vuzol.assistant.mail import MailOffers, Offer
from vuzol.assistant.schemas import EmailDraft, Reminder, Turn, WatchTask, WatchVerdict


def test_html_only_email_extracts_text_and_links() -> None:
    raw_html = (
        "<html><head><style>body{color:red}</style></head>"
        "<body><h1>GoShort Amsterdam</h1>"
        "<p>21 Dec at 19:00, EYE Film Museum. Tickets: 14 EUR.</p>"
        '<a href="https://goshort.nl/tickets">Buy tickets</a></body></html>'
    )
    encoded = base64.urlsafe_b64encode(raw_html.encode()).decode()
    payload = {"mimeType": "text/html", "body": {"data": encoded}}
    text = _message_text(payload)
    assert "GoShort Amsterdam" in text
    assert "EYE Film Museum" in text
    assert "https://goshort.nl/tickets" in text
    assert "color:red" not in text


@pytest.mark.anyio
async def test_google_send_email_success_and_missing_scope(tmp_path: Path) -> None:
    token = tmp_path / "token.json"
    token.write_text(
        json.dumps({"client_id": "cid", "client_secret": "csec", "refresh_token": "rtok"})
    )
    sent_bodies: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/token"):
            return httpx.Response(200, json={"access_token": "tok", "expires_in": 3600})
        if request.url.path.endswith("/messages/send"):
            body = json.loads(request.content.decode())
            sent_bodies.append(body)
            if len(sent_bodies) == 1:
                return httpx.Response(200, json={"id": "msg-123"})
            return httpx.Response(403, json={"error": {"message": "insufficientPermissions"}})
        return httpx.Response(404)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    account = GoogleAccount(token, timezone="Europe/Amsterdam", client=client)
    msg_id = await account.send_email(
        to="legal@roboflow.com",
        subject="ARBITRATION OPT-OUT",
        body="I opt out of arbitration.",
    )
    assert msg_id == "msg-123"
    decoded = base64.urlsafe_b64decode(sent_bodies[0]["raw"]).decode()
    assert "To: legal@roboflow.com" in decoded
    assert "Subject: ARBITRATION OPT-OUT" in decoded

    with pytest.raises(GoogleError, match="gmail_send_scope_missing"):
        await account.send_email(to="a@b.com", subject="s", body="b")
    await client.aclose()


def test_mail_offer_email_draft_and_enrichment_schemas() -> None:
    offers = MailOffers(
        offers=[
            Offer(
                kind="email",
                text="Roboflow opt-out draft",
                label="Roboflow opt-out",
                email=EmailDraft(
                    to="legal@roboflow.com",
                    subject="ARBITRATION OPT-OUT",
                    body="Hello, I hereby opt out.",
                ),
            )
        ],
        enrich_queries=["Dag van de Korte Film Amsterdam 2026 tickets"],
        enrich_urls=["https://goshort.nl/event"],
    )
    assert offers.offers[0].email is not None
    assert offers.offers[0].email.to == "legal@roboflow.com"
    assert len(offers.enrich_queries) == 1


def test_recurring_reminder_and_watch_schemas() -> None:
    turn = Turn(
        reply="Done",
        remind=[
            Reminder(
                at=datetime(2026, 12, 12, 13, 0, tzinfo=UTC),
                text="Antibiotic",
                repeat_every_hours=8,
                repeat_count=15,
            )
        ],
        watches=[
            WatchTask(
                topic="Dexter Linux port",
                condition="Working Linux support released",
                queries=["Dexter-1 0.8B Linux support Steelman Labs"],
                interval_hours=24,
            )
        ],
    )
    assert turn.remind[0].repeat_count == 15
    assert turn.watches[0].interval_hours == 24
    verdict = WatchVerdict(matched=False, summary="No release yet")
    assert not verdict.matched
    assert AsyncMock is not None
