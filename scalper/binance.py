import asyncio
import json
import logging

import aiohttp

from .strategy import Candle, SYMBOL


log = logging.getLogger(__name__)


async def stream_signals(session, callback, connection):
    url = f"wss://fstream.binance.com/market/ws/{SYMBOL.lower()}@kline_1m"
    while True:
        try:
            async with session.ws_connect(url, heartbeat=30,
                                          timeout=aiohttp.ClientWSTimeout(ws_receive=10)) as socket:
                await connection(True)
                async for message in socket:
                    if message.type == aiohttp.WSMsgType.TEXT:
                        event = json.loads(message.data)
                        if event.get("e") == "kline":
                            await callback(Candle.from_event(event), int(event["E"]))
        except (aiohttp.ClientError, TimeoutError, ValueError, KeyError, ArithmeticError) as exc:
            log.warning("Binance signal stream reconnect: %s", type(exc).__name__)
        finally:
            await connection(False)
        await asyncio.sleep(2)
