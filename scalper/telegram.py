import asyncio
import logging

import aiohttp


log = logging.getLogger(__name__)


class Telegram:
    def __init__(self, session, env):
        self.session = session
        self.url = "https://api.telegram.org/bot" + env.token
        self.chat = env.chat_id
        self.user = env.user_id
        self.outgoing = asyncio.Queue(maxsize=128)

    def notify(self, text):
        try:
            self.outgoing.put_nowait(text)
        except asyncio.QueueFull:
            log.warning("Telegram outbound queue full")

    async def api(self, method, **payload):
        timeout = aiohttp.ClientTimeout(total=35 if method == "getUpdates" else 8)
        async with self.session.post(f"{self.url}/{method}", json=payload, timeout=timeout) as res:
            data = await res.json()
            if res.status >= 300 or not data.get("ok"):
                raise ValueError(f"Telegram HTTP {res.status}, code {data.get('error_code')}")
            return data["result"]

    async def send(self):
        while True:
            text = await self.outgoing.get()
            try:
                await self.api("sendMessage", chat_id=self.chat, text=text)
            except (aiohttp.ClientError, ValueError, TimeoutError) as e:
                log.warning("Telegram delivery failed: %s", type(e).__name__)

    async def receive(self, on_command):
        offset = None
        while True:
            try:
                updates = await self.api("getUpdates", offset=offset, timeout=25,
                                         allowed_updates=["message"])
                for item in updates:
                    offset = item["update_id"] + 1
                    message = item.get("message", {})
                    chat = message.get("chat", {})
                    sender = message.get("from", {})
                    text = message.get("text", "")
                    if (chat.get("type") == "private" and chat.get("id") == self.chat
                            and sender.get("id") == self.user and text.startswith("/")):
                        self.notify(await on_command(text))
            except (aiohttp.ClientError, ValueError, TimeoutError) as e:
                log.warning("Telegram command connection retry: %s", type(e).__name__)
                await asyncio.sleep(3)
