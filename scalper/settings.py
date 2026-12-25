import os
import sqlite3
from dataclasses import asdict, dataclass, replace
from decimal import Decimal, InvalidOperation, getcontext
import json
from pathlib import Path


D = Decimal


@dataclass(frozen=True)
class Settings:
    volume: Decimal = D("2000")
    entry_pct: Decimal = D("0.3")
    max_margin_pct: Decimal = D("10")
    recovery_keep_pct: Decimal = D("1")
    first_roe: Decimal = D("40")
    rotation_roe: Decimal = D("10")
    gap_pct: Decimal = D("0.4")
    runner_extra_roe: Decimal = D("10")
    add_loss_roe: Decimal = D("-105")
    max_adds: int = 5
    stop_roe: Decimal = D("-100")
    market_stop_roe: Decimal = D("-105")
    slippage_bps: Decimal = D("2")
    stop_kind: str = "limit_market"
    max_reentries: int = 0
    entry_mode: str = "fixed"
    entry_usdt: Decimal = D("1.5")

    def entry_margin(self, seed):
        return self.entry_usdt if self.entry_mode == "fixed" else seed * self.entry_pct / 100

    def margin_cap(self, seed):
        return min(seed * self.max_margin_pct / 100, self.entry_margin(seed) * (2 ** self.max_adds))

    @property
    def margin_cap_pct(self):
        # The effective fixed-mode cap in percent isn't known until entry.
        return self.margin_cap(D(100)) if self.entry_mode == "pct" else None

    @classmethod
    def restore(cls, values, *, active=False):
        # A running cycle must retain the old four-add cap across the upgrade.
        if "max_adds" not in values:
            if active:
                values = {"max_adds": 4, "entry_pct": "0.6", "max_margin_pct": "8",
                          "add_loss_roe": "-90", "stop_kind": "limit", **values}
            else:
                defaults = cls().dump()
                values = {**values, **{k: defaults[k] for k in (
                    "entry_pct", "add_loss_roe", "max_adds", "stop_kind",
                    "stop_roe", "market_stop_roe")}}
        # Legacy open trades were sized by percentage. Upgrade only future entries.
        if "entry_mode" not in values:
            values = {**values, "entry_mode": "pct" if active else cls().entry_mode}
        return cls().update(values)

    def update(self, changes):
        parsed = {}
        for key, raw in changes.items():
            if key not in self.__dataclass_fields__:
                raise ValueError(f"설정 키 없음: {key}")
            if key in {"max_adds", "max_reentries"}:
                maximum = 10 if key == "max_adds" else 3
                if str(raw) not in {str(n) for n in range(maximum + 1)}:
                    raise ValueError(f"{key}는 0~{maximum} 사이의 정수로 입력해")
                parsed[key] = int(raw)
                continue
            if key == "entry_mode":
                if raw not in {"fixed", "pct"}:
                    raise ValueError("entry_mode는 fixed 또는 pct로 입력해")
                parsed[key] = raw
                continue
            if key == "stop_kind":
                if raw not in {"limit", "market", "limit_market"}:
                    raise ValueError("stop_kind는 limit, market, limit_market 중 하나로 입력해")
                parsed[key] = raw
                continue
            try:
                value = D(raw)
            except InvalidOperation:
                raise ValueError(f"잘못된 숫자: {key}") from None
            if not value.is_finite() or value.as_tuple().exponent < -8:
                raise ValueError(f"지원하지 않는 숫자: {key}")
            if key == "entry_usdt" and (value <= 0 or value.adjusted() >= getcontext().prec):
                raise ValueError("고정 증거금은 0보다 큰 USDT 금액으로 입력해")
            parsed[key] = value
        # A single sizing command sets both the value and mode. Snapshots carry both values.
        if "entry_usdt" in parsed:
            parsed.setdefault("entry_mode", "fixed")
        elif "entry_pct" in parsed:
            parsed.setdefault("entry_mode", "pct")
        updated = replace(self, **parsed)
        if not (0 < updated.recovery_keep_pct < updated.max_margin_pct <= 100):
            raise ValueError("비중은 0 < 멘징 잔량 < 최대 비중 상한 ≤ 100 범위")
        if not 0 < updated.entry_pct <= 100:
            raise ValueError("첫 비중은 0보다 크고 100 이하여야 해")
        if updated.entry_mode == "pct" and updated.entry_pct > updated.recovery_keep_pct:
            raise ValueError("비중은 0 < 첫 비중 ≤ 멘징 잔량 < 최대 비중 상한 ≤ 100 범위")
        if (updated.max_reentries and updated.margin_cap_pct is not None
                and updated.recovery_keep_pct >= updated.margin_cap_pct):
            raise ValueError("재진입을 쓰려면 멘징 잔량이 물타기 후 최대 비중보다 작아야 해")
        if min(updated.volume, updated.first_roe, updated.rotation_roe,
               updated.runner_extra_roe) <= 0:
            raise ValueError("거래량과 익절 기준은 양수여야 해")
        if not (0 <= updated.gap_pct < 100
                and -1000 <= updated.add_loss_roe < 0
                and -1000 <= updated.stop_roe < 0
                and -1000 <= updated.market_stop_roe < 0
                and 0 <= updated.slippage_bps < 1000):
            raise ValueError("괴리율·물타기 및 손절 ROE·슬리피지 범위를 확인해")
        if updated.stop_kind == "limit_market" and updated.market_stop_roe >= updated.stop_roe:
            raise ValueError("시장가 손절 ROE는 지정가 손절 ROE보다 낮아야 해")
        return updated

    def dump(self):
        return {key: str(value) for key, value in asdict(self).items()}


@dataclass(frozen=True)
class Environment:
    mode: str
    key: str
    secret: str
    passphrase: str
    token: str
    user_id: int
    chat_id: int
    state_path: Path

    @classmethod
    def read(cls):
        mode = os.getenv("BITGET_ENV", "testnet")
        if mode not in {"testnet", "live"}:
            raise ValueError("BITGET_ENV는 testnet 또는 live")
        required = ("BITGET_API_KEY", "BITGET_API_SECRET", "BITGET_API_PASSPHRASE", "TELEGRAM_BOT_TOKEN",
                    "TELEGRAM_USER_ID")
        missing = [name for name in required if not os.getenv(name)]
        if missing:
            raise ValueError(f"필수 환경변수 누락: {', '.join(missing)}")
        user_id = int(os.environ["TELEGRAM_USER_ID"])
        chat_id = int(os.getenv("TELEGRAM_CHAT_ID") or user_id)
        if user_id <= 0 or chat_id <= 0:
            raise ValueError("텔레그램 개인 채팅과 숫자 ID를 사용해")
        return cls(mode, os.environ["BITGET_API_KEY"], os.environ["BITGET_API_SECRET"],
                   os.environ["BITGET_API_PASSPHRASE"], os.environ["TELEGRAM_BOT_TOKEN"],
                   user_id, chat_id, Path(os.getenv("STATE_DB", f"data/state-bitget-{mode}.sqlite3")))


class Store:
    def __init__(self, path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT)")

    def load(self, key, default=None):
        row = self.db.execute("SELECT value FROM state WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def save(self, key, value):
        with self.db:
            self.db.execute("INSERT OR REPLACE INTO state VALUES (?, ?)",
                            (key, json.dumps(value, default=str)))
