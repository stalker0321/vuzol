"""Photos of browser_read jobs: the caption, and the bytes handed to the Bot API."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from telegram.error import BadRequest, RetryAfter

from vuzol.telegram.adapter import PythonTelegramClient
from vuzol.telegram.browser_photos import photo_caption
from vuzol.telegram.delivery import DeliveryAction, PreparedDelivery
from vuzol.telegram.projections import LostTelegramResponse

JPEG = b"\xff\xd8\xff\xe0jpeg"
PHOTO = {"chat_id": -100, "thread_id": 577, "photo": JPEG, "caption": "<b>x</b>"}


@pytest.fixture
def anyio_backend():
    return "asyncio"


def test_caption_names_the_page_and_marks_it_unverified():
    caption = photo_caption({"title": "Docs & <b>API</b>", "url": "https://e.com/?a=1&b=2"}, 1, 3)
    assert caption.splitlines() == [
        "Docs &amp; &lt;b&gt;API&lt;/b&gt;",
        "https://e.com/?a=1&amp;b=2",
        "Снимок 1/3 из браузера только для чтения. Содержимое страницы не проверено.",
    ]


def test_caption_stays_short_single_line_and_without_secrets():
    secret = "sk-" + "a1" * 15  # pragma: allowlist secret
    caption = photo_caption(
        {"title": "Up\u202e\ndown " + "x" * 400, "url": f"https://e.com/?q={secret}&{'y' * 900}"},
        1,
        1,
    )
    assert secret not in caption and "[REDACTED]" in caption
    assert "\u202e" not in caption and len(caption.splitlines()) == 3
    assert len(caption) < 1024
    assert len(photo_caption({}, 1, 1).splitlines()) == 1


@pytest.mark.anyio
async def test_adapter_uploads_the_exact_bytes_silently():
    bot = SimpleNamespace(send_photo=AsyncMock(return_value=SimpleNamespace(message_id=17)))
    client = PythonTelegramClient(bot)
    assert await client.send_photo(**PHOTO, disable_notification=True) == 17
    bot.send_photo.assert_awaited_once()
    sent = bot.send_photo.call_args.kwargs
    assert sent["photo"].getvalue() == JPEG
    assert (sent["chat_id"], sent["message_thread_id"]) == (-100, 577)
    assert (sent["caption"], sent["parse_mode"]) == ("<b>x</b>", "HTML")
    assert sent["disable_notification"] is True


@pytest.mark.anyio
async def test_adapter_reports_an_unconfirmed_send_and_passes_refusals_on():
    bot = SimpleNamespace(send_photo=AsyncMock(return_value=SimpleNamespace(message_id=0)))
    client = PythonTelegramClient(bot)
    with pytest.raises(LostTelegramResponse):
        await client.send_photo(**PHOTO)
    for error in (BadRequest("PHOTO_INVALID_DIMENSIONS"), RetryAfter(5)):
        bot.send_photo.side_effect = error
        with pytest.raises(type(error)):
            await client.send_photo(**PHOTO)


def test_the_image_is_not_in_the_repr():
    prepared = PreparedDelivery(DeliveryAction.SEND_PHOTO, 1, 2, photo=JPEG)
    assert "jpeg" not in repr(prepared)
