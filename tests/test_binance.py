import asyncio
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp

from scalper.binance import stream_signals
from scalper.strategy import Candle, D


class BinanceSignalTests(unittest.IsolatedAsyncioTestCase):
    async def test_public_in_progress_candle_needs_no_credentials(self):
        start = 1796373180000
        event = {"e": "kline", "E": start + 200, "k": {
            "t": start, "o": "50000", "h": "50100", "l": "49980", "c": "50050",
            "v": "2005", "x": False,
        }}
        session = MagicMock()
        socket = session.ws_connect.return_value.__aenter__.return_value
        socket.__aiter__.return_value = [
            SimpleNamespace(type=aiohttp.WSMsgType.TEXT, data=json.dumps(event))
        ]
        signal, connection = AsyncMock(), AsyncMock()
        with patch("scalper.binance.asyncio.sleep", side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await stream_signals(session, signal, connection)

        self.assertIn("btcusdt@kline_1m", session.ws_connect.call_args.args[0])
        self.assertEqual([call.args for call in connection.await_args_list], [(True,), (False,)])
        signal.assert_awaited_once_with(
            Candle(start, D(50000), D(50100), D(49980), D(50050), D(2005)), start + 200
        )
