import asyncio
import logging

import aiohttp

from .settings import PROFIT_BOOST_ROUNDS
from .strategy import D, LEVERAGE, SYMBOL, roe_at


log = logging.getLogger(__name__)


class TelegramHTML(str):
    """A Telegram message with trusted HTML styling."""


HELP_MESSAGE = TelegramHTML("""🤖 <b>BTCUSDT 봇 도움말</b>

📋 <b>조회</b>
<code>/status</code> — 비트겟 선물 잔고와 현재 BTCUSDT 포지션 조회
<code>/settings</code> — 현재 모드, 연결 상태, 적용 중인 설정 확인
<code>/help</code> — 명령어 목록 보기

🎛️ <b>매매 모드</b>
<code>/mode auto</code> — 설정에 따라 진입·물타기·청산 자동
<code>/mode entry_only</code> — 최초 진입만 자동, 청산은 직접. 기존 보호 손절 유지

📊 <b>진입과 비중</b>
<code>/set volume 2000</code> — 1분봉 거래량 기준 2,000 BTC
<code>/set add_loss_roe -105</code> — 손실 ROE −105% 이하에서 물타기
<code>/set max_adds 5</code> — 최대 물타기 횟수 0~10회. 0이면 물타기 없이 첫 진입부터 손절 적용
<code>/set entry_pct 0.3</code> — 첫 진입 증거금 0.3%
<code>/set weights 0.3 10 1</code> — 첫 비중 0.3%, 상한 10%, 멘징 후 잔량 1%를 한 번에 변경
<code>/set max_margin_pct 10</code> — 최대 비중 상한 10%
<code>/set recovery_keep_pct 1</code> — 멘징 후 남길 비중 1%
<code>/set profit_boost on</code> / <code>/set profit_boost off</code> — 직전 순이익을 다음 첫 진입 증거금에 최대 3회 반영
순손익이 0 이하면 기본 비중으로 진입. 3회 완료 또는 완전손절 시 기본 비중으로 초기화.

🎯 <b>익절과 손절</b>
<code>/set first_roe 40</code> — 첫 비중 익절 +40% ROE
<code>/set rotation_roe 10</code> — 순환매 익절 +10% ROE
<code>/set gap_pct 0.4</code> — 진입 후 고점·저점 대비 평단 괴리율 0.4%
<code>/set runner_extra_roe 10</code> — 멘징 후 잔량의 추가 익절 목표 +10%p
<code>/set stop_roe -100</code> — 손절 −100% ROE
<code>/set stop_kind limit_market</code> — 지정가 후 잔량 시장가. 단독은 <code>limit</code> 또는 <code>market</code>
<code>/set market_stop_roe -105</code> — 최대 물타기 또는 비중 한도 도달 후 잔량 시장가 손절 기준
<code>/set max_reentries 0</code> — 손절 후 즉시 재진입 0~3회. 기본 0회면 손절 체결 봉을 건너뛰고 새 신호에 첫 비중으로 진입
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


def fill_alert(event):
    action = event["action"]
    reason = event["reason"]
    remaining = abs(event["remaining_qty"])
    direction = "롱" if event["direction"] == 1 else "숏"
    target = reason.get("target_roe", D(0))
    roe = f"{D(target):+f}".replace("-", "−")
    if action == "add":
        title = f"➕ 물타기 {event['adds']}/{event['max_adds']}회 체결"
        detail = "📊 반대 방향 1분봉 거래량 조건 충족"
        if reason.get("rule") == "loss_roe":
            observed = f"{D(reason['observed_roe']):.1f}".replace("-", "−")
            detail = f"📉 손실 ROE {observed}% · 물타기 기준 {roe}%"
        elif "volume" in reason:
            candle = "양봉" if reason["candle_direction"] > 0 else "음봉"
            detail = (f"📊 1분봉 {candle} · {D(reason['volume']):,.0f} BTC / "
                      f"기준 {D(reason['volume_threshold']):,.0f} BTC")
    elif action == "rotation_exit":
        title = "🔄 순환매 부분익절"
        detail = f"🎯 추가 진입분 익절 기준 {roe}% ROE"
    elif action == "recovery_exit":
        title = "💰 멘징 부분청산"
        detail = f"🎯 회수 목표 {event['loss_before']:.2f} USDT"
        if event["recovery_pnl"] is not None:
            detail += f" · 회수 계산액 {event['recovery_pnl']:+.2f} USDT"
    elif action == "stop_exit":
        method = "지정가" if event["stop_execution"] == "limit" else "시장가"
        partial = remaining or event["filled_qty"] < D(event["requested_qty"])
        title = f"🛑 {method} 손절 " + ("부분 체결" if partial else "체결")
        position_stage = {"recovery_stop": "재진입 ", "protective_stop": "최대 비중 "}
        detail = f"🎯 {position_stage.get(reason.get('rule'), '')}손절 기준 · {roe}% ROE"
    else:
        title = "✅ 익절 부분 체결" if remaining else "✅ 전량 익절"
        rule = reason.get("rule")
        if rule == "runner_tp":
            detail = f"🎯 멘징 잔량 익절 기준 · 멘징 체결 대비 {roe}%p"
        elif rule in {"range_gap_tp", "five_bar_tp"}:
            extreme = "고점" if event["direction"] == -1 else "저점"
            detail = f"🎯 {extreme} 대비 평단 {D(reason['gap_pct']):.2f}% 불리 · {roe}% ROE"
        elif rule == "first_tp":
            detail = f"🎯 첫 비중 익절 기준 {roe}% ROE"
        else:
            detail = "🎯 첫 비중 익절 조건 충족"

    price = event["price"]
    filled = f"{event['filled_qty'].normalize():f} BTC"
    fill = f"체결 {filled} @ {price:,.2f}" if price else f"체결 {filled}"
    gross = event["gross_pnl"]
    lines = [f"<b>{title} · {SYMBOL} {direction}</b>", detail, fill]
    if gross is not None:
        lines.append(f"실현손익(수수료 전) <b>{gross:+.2f} USDT</b>")
    if event["remaining_pct"] is not None:
        if action == "add" and event["before_pct"] is not None:
            lines.append(f"비중 {event['before_pct']:.2f}% → <b>{event['remaining_pct']:.2f}%</b>")
        elif remaining:
            lines.append(f"잔여 {remaining.normalize():f} BTC · 비중 <b>{event['remaining_pct']:.2f}%</b>")
    elif remaining:
        lines.append(f"잔여 {remaining.normalize():f} BTC")
    return TelegramHTML("\n".join(lines))


def account_status_message(wallet, available, position, quote):
    lines = [
        f"📊 <b>Bitget {SYMBOL} 상태</b>",
        "",
        "💰 <b>USDT 선물 잔고</b>",
        f"지갑 잔고 <b>{wallet:,.4f} USDT</b>",
        f"주문 가능 증거금 <b>{available:,.4f} USDT</b>",
        "",
        "📌 <b>현재 포지션</b>",
    ]
    if not position.size:
        lines.append("보유 포지션 없음")
    else:
        direction = "🟢 롱" if position.direction == 1 else "🔴 숏"
        lines.extend((f"<b>{direction} · {position.size.normalize():f} BTC</b> · 크로스 {LEVERAGE}배",
                      f"평균 진입가 {position.entry:,.2f} USDT"))
        if position.liquidation > 0:
            lines.append(f"청산가 {position.liquidation:,.2f} USDT")
        if quote is not None:
            roe = roe_at(position.entry, position.direction, quote)
            pnl = (quote - position.entry) * position.qty
            lines.extend((f"청산 호가 {quote:,.2f} USDT",
                          f"예상 미실현 손익 <b>{pnl:+.4f} USDT</b> · ROE {roe:+.2f}% (수수료 전)"))
        else:
            lines.append("실시간 호가 대기 중")
    return TelegramHTML("\n".join(lines))


def settings_message(active, saved, *, mode, ready, boost_enabled=False, boost_round=0, boost_pnl=None,
                     boost_in_progress=False):
    def display(key, unit="", *, signed=False):
        def format_value(value):
            if key == "stop_kind":
                return {"limit": "지정가", "market": "시장가", "limit_market": "지정가 + 잔량 시장가"}[value]
            number = D(value).normalize()
            return format(number, "+,f" if signed else ",f").replace("-", "−") + unit

        current = format_value(active[key])
        if active[key] != saved[key]:
            return f"{current} → {format_value(saved[key])} · 다음 타점부터"
        return current

    status = "🟢 거래소 연결 완료" if ready else "🟡 거래소 동기화 대기"
    mode_label = "자동매매" if mode == "auto" else "자동 진입 · 수동 청산"
    fallback = ""
    if "limit_market" in (active["stop_kind"], saved["stop_kind"]):
        fallback = f"잔량 시장가 {display('market_stop_roe', '%', signed=True)} ROE 이하 · 청산 호가 기준\n"
    boost = "수익금 증액 꺼짐"
    if boost_enabled:
        boost = "수익금 증액 켜짐"
        if boost_in_progress:
            if boost_round:
                boost += f" · {boost_round}/{PROFIT_BOOST_ROUNDS}회차 진행 중"
            boost += " · 다음 진입 증액은 정산 후 계산"
        elif boost_round:
            pnl = D(boost_pnl) if boost_pnl is not None else None
            pnl_label = f"{pnl:+.4f} USDT" if pnl is not None else "미확인"
            bonus = max(D(0), pnl or D(0))
            boost += (f" · 다음 {boost_round}/{PROFIT_BOOST_ROUNDS}회차\n"
                      f"직전 순손익 {pnl_label} · 가산 예정 +{bonus:.4f} USDT")
        else:
            boost += " · 다음 진입 기본 비중"
    return TelegramHTML(
        f"⚙️ <b>{SYMBOL} 봇 설정</b>\n"
        f"{status} · {mode_label}\n"
        "타점 Binance · 주문 Bitget\n\n"
        "📊 <b>진입과 비중</b>\n"
        f"거래량 기준 {display('volume', ' BTC')} · 1분봉\n"
        f"손실 물타기 {display('add_loss_roe', '%', signed=True)} ROE 이하 · 최대 {display('max_adds', '회')}\n"
        f"첫 진입 <b>{display('entry_pct', '%')}</b> · 최대 <b>{display('max_margin_pct', '%')}</b>\n"
        f"{boost}\n\n"
        "🎯 <b>익절과 손절</b>\n"
        f"첫 비중 {display('first_roe', '%', signed=True)} ROE · "
        f"순환매 {display('rotation_roe', '%', signed=True)} ROE\n"
        f"진입 후 고점·저점 괴리율 {display('gap_pct', '%')} · "
        f"손절 {display('stop_roe', '%', signed=True)} ROE {display('stop_kind')}\n{fallback}"
        f"손절 후 즉시 재진입 {display('max_reentries', '회')}\n"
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
