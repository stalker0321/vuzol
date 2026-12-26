# ruff: noqa: RUF001
"""One-time codes never leave the mail, and only what cannot wait is urgent."""

from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from vuzol.assistant.mail import (
    HIDDEN_CODE,
    Offer,
    hide_codes,
    mail_view,
    merge_offers,
    urgent,
    without_codes_in_offer,
)
from vuzol.assistant.schemas import EmailDraft, NewEvent, Reminder

NOW = datetime(2026, 12, 26, 12, tzinfo=UTC)
TZ = ZoneInfo("Europe/Amsterdam")


@pytest.mark.parametrize(
    ("subject", "text", "code"),
    [
        ("Your verification code", "Enter it soon.\n\n493817\n\nThanks", "493817"),
        ("493817 is your Google verification code", "", "493817"),
        ("Sign in", "G-493817 is your verification code", "G-493817"),
        ("Код подтверждения", "Ваш код:493817", "493817"),
        ("Вход в аккаунт", "Одноразовый пароль 4938", "4938"),
        ("Slack confirmation code: QX7-K2P", "Your sign-in code is QX7-K2P", "QX7-K2P"),
        ("Login code", "Your login code: 493 817", "493 817"),
        ("Login code", "4 9 3 8 1 7", "4 9 3 8 1 7"),
        ("Hi", "Use 493817 to sign in", "493817"),
        ("Your code", "Your code is 493817", "493817"),
        ("Je verificatiecode", "Gebruik x7k9p2", "x7k9p2"),
        ("Security code", "Code: QWERTZ", "QWERTZ"),
        ("Verify", "Your login code: https://a.example/in?code=493817&x=1", "493817"),
        ("Confirm", "Your confirmation code: 493817", "493817"),
    ],
)
def test_a_one_time_code_is_hidden_from_the_model(subject, text, code):
    (seen,) = mail_view([{"from": "A", "subject": subject, "snippet": text, "text": text}])
    read = " ".join((seen["subject"], seen["snippet"], seen["text"]))
    assert code not in read and HIDDEN_CODE in read
    assert seen["from"] == "A"


@pytest.mark.parametrize(
    "text",
    [
        "Промокод SAVE2026 на 12 €, сгорает сегодня",
        "Booking confirmation code: HMAB12CD34, 12 January 2027",
        "Ваш заказ 1234567 доставлен, счёт 1250 €",
        "Встреча 2027-01-12 в 20:00",
    ],
)
def test_other_codes_and_numbers_stay(text):
    (seen,) = mail_view([{"subject": "Письмо", "text": text}])
    assert seen["text"] == text and hide_codes(text) == text


def test_only_the_line_with_the_code_is_cut():
    text = "Пришёл код подтверждения 493817 от GitHub\nСчёт 1250 €"
    assert hide_codes(text) == f"Пришёл код подтверждения {HIDDEN_CODE} от GitHub\nСчёт 1250 €"


def test_an_offer_is_checked_again():
    offer = Offer(kind="notice", text="Код подтверждения 493817", label="Код входа 493817")
    cleaned = without_codes_in_offer(offer)
    assert "493817" not in cleaned.model_dump_json()
    event = Offer(kind="event", text="Врач", label="Врач", event=NewEvent(title="a", start=NOW))
    assert without_codes_in_offer(event) is event


def _offer(kind="notice", **values):
    return Offer(kind=kind, text="x", label="x", **values)


def test_what_is_urgent():
    soon, later = NOW + timedelta(hours=23), NOW + timedelta(hours=25)
    draft = EmailDraft(to="a@b.co", subject="s", body="b")
    for offer in (
        _offer(expires_at=soon),
        _offer(needs_reply=True),
        _offer("email", email=draft),
        _offer("remind", remind=Reminder(at=soon, text="x")),
        _offer("event", event=NewEvent(title="x", start=soon)),
        _offer("event", event=NewEvent(title="x", start=date(2026, 12, 26), all_day=True)),
    ):
        assert urgent(offer, NOW, TZ)
    for offer in (
        _offer(),
        _offer(expires_at=later),
        _offer("remind", remind=Reminder(at=later, text="x")),
        _offer("event", event=NewEvent(title="x", start=date(2027, 1, 12), all_day=True)),
    ):
        assert not urgent(offer, NOW, TZ)


def test_the_newer_version_of_an_offer_replaces_the_waiting_one():
    old, new = _offer(), _offer(expires_at=NOW)
    other = Offer(kind="notice", text="y", label="y")
    assert merge_offers([old, other], [new]) == [new, other]
