import asyncio
import logging

import aiohttp

from .strategy import D, SYMBOL


log = logging.getLogger(__name__)


class TelegramHTML(str):
    """A Telegram message with trusted HTML styling."""


HELP_MESSAGE = TelegramHTML("""🤖 <b>BTCUSDT 봇 도움말</b>

📋 <b>조회</b>
<code>/settings</code> — 현재 모드, 연결 상태, 적용 중인 설정 확인
<code>/help</code> — 명령어 목록 보기

🎛️ <b>매매 모드</b>
<code>/mode auto</code> — 진입부터 재진입까지 자동
<code>/mode entry_only</code> — 최초 진입만 자동, 청산은 직접. 기존 보호 손절 유지

📊 <b>진입과 비중</b>
<code>/set volume 2000</code> — 1분봉 거래량 기준 2,000 BTC
<code>/set entry_pct 0.6</code> — 첫 진입 증거금 0.6%
<code>/set weights 0.6 8 1</code> — 첫 비중 0.6%, 최대 8%, 멘징 후 잔량 1%를 한 번에 변경
<code>/set max_margin_pct 8</code> — 최대 비중 8%
<code>/set recovery_keep_pct 1</code> — 멘징 후 남길 비중 1%

🎯 <b>익절과 손절</b>
<code>/set first_roe 40</code> — 첫 비중 익절 +40% ROE
<code>/set rotation_roe 10</code> — 순환매 익절 +10% ROE
<code>/set gap_pct 0.4</code> — 5봉 예외 기준 0.4%
<code>/set runner_extra_roe 10</code> — 멘징 후 잔량의 추가 익절 목표 +10%p
<code>/set stop_roe -100</code> — 손절 −100% ROE
<code>/set stop_kind limit</code> — 지정가 손절. 시장가는 <code>market</code>
<code>/set slippage_bps 2</code> — 멘징 목표가에 반영할 슬리피지 여유 2bp

💡 숫자는 % 기호 없이 입력해. 모드는 보유 중에도 전환할 수 있고, 수치 변경은 진행 중인 타점이 끝난 뒤 다음 신규 진입부터 적용돼.""")


def volume_alert(candle, threshold):
    title, candle_type = ("🔴 숏 신호", "양봉") if candle.signal > 0 else (
        "🟢 롱 신호", "음봉"
    )
    return TelegramHTML(
        f"<b>{title} · {SYMBOL}</b>\n"
        f"📊 1분봉 {candle_type} · <b>{candle.volume:,.0f} BTC</b> / 기준 {threshold.normalize():,f} BTC"
    )


def settings_message(active, saved, *, mode, ready):
    def display(key, unit="", *, signed=False):
        def format_value(value):
            if key == "stop_kind":
                return {"limit": "지정가", "market": "시장가"}[value]
            number = D(value).normalize()
            return format(number, "+,f" if signed else ",f").replace("-", "−") + unit

        current = format_value(active[key])
        if active[key] != saved[key]:
            return f"{current} → {format_value(saved[key])} · 다음 타점부터"
        return current

    status = "🟢 거래소 연결 완료" if ready else "🟡 거래소 동기화 대기"
    mode_label = "자동매매" if mode == "auto" else "자동 진입 · 수동 청산"
    return TelegramHTML(
        f"⚙️ <b>{SYMBOL} 봇 설정</b>\n"
        f"{status} · {mode_label}\n\n"
        "📊 <b>진입과 비중</b>\n"
        f"거래량 기준 {display('volume', ' BTC')} · 1분봉\n"
        f"첫 진입 <b>{display('entry_pct', '%')}</b> · 최대 <b>{display('max_margin_pct', '%')}</b>\n\n"
        "🎯 <b>익절과 손절</b>\n"
        f"첫 비중 {display('first_roe', '%', signed=True)} ROE · "
        f"순환매 {display('rotation_roe', '%', signed=True)} ROE\n"
        f"5봉 괴리율 {display('gap_pct', '%')} · "
        f"손절 {display('stop_roe', '%', signed=True)} ROE {display('stop_kind')}\n"
        f"멘징 후 {display('recovery_keep_pct', '%')} 유지 · "
        f"추가 목표 {display('runner_extra_roe', '%p', signed=True)} ROE\n"
        f"멘징 슬리피지 여유 {display('slippage_bps', 'bp')}"
    )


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
                formatting = {"parse_mode": "HTML"} if isinstance(text, TelegramHTML) else {}
                await self.api("sendMessage", chat_id=self.chat, text=text, **formatting)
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
