import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, call

from scalper.strategy import Candle, D
from scalper.telegram import Telegram, volume_alert


class TelegramSendTests(unittest.IsolatedAsyncioTestCase):
    async def test_styled_and_plain_messages_use_the_existing_sender_queue(self):
        telegram = Telegram(None, SimpleNamespace(token="dummy", chat_id=1, user_id=1))
        sent = asyncio.Event()

        async def send_message(*args, **kwargs):
            if telegram.api.await_count == 2:
                sent.set()

        telegram.api = AsyncMock(side_effect=send_message)
        candle = Candle(0, D("52010"), D("52020"), D("52000"), D("52005"), D(2143))
        alert = volume_alert(candle, D(2000))
        self.assertEqual(alert, "<b>🟢 롱 신호 · BTCUSDT</b>\n"
                                "📊 1분봉 음봉 · <b>2,143 BTC</b> / 기준 2,000 BTC")
        plain_text = "설정 키 없음: <unknown>"
        telegram.notify(alert)
        telegram.notify(plain_text)
        self.assertEqual(telegram.api.await_count, 0)

        sender = asyncio.create_task(telegram.send())
        try:
            await asyncio.wait_for(sent.wait(), timeout=2)
        finally:
            sender.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await sender

        self.assertEqual(telegram.api.await_args_list, [
            call("sendMessage", chat_id=1, text=alert, parse_mode="HTML"),
            call("sendMessage", chat_id=1, text=plain_text),
        ])
