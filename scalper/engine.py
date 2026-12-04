import asyncio
from dataclasses import asdict, dataclass
import logging
import time
from uuid import uuid4

import aiohttp

from .binance import ExchangeError
from .settings import Settings
from .strategy import (Candle, D, LEVERAGE, Position, down, price_at_roe, roe_at,
                       recovery_price, unfavorable_gap)


log = logging.getLogger(__name__)
FINAL = {"FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"}
NETWORK = (aiohttp.ClientError, asyncio.TimeoutError, ExchangeError)


def client_id():
    return "sc_" + uuid4().hex[:26]


@dataclass
class Trade:
    settings: dict
    seed: str
    direction: int
    anchor: int
    base_qty: str = "0"
    known_qty: str = "0"
    adds: int = 0
    retries: int = 0
    loss: str = "0"
    recovery_budget: str = "0"
    phase: str = "rotation"
    runner_anchor: str = "0"


@dataclass
class WorkingOrder:
    id: str
    kind: str
    side: str
    qty: D
    price: D
    role: str
    submitted: bool = False
    filled: D = D(0)
    entry: D = D(0)
    created: float = 0

    @classmethod
    def load(cls, data):
        return cls(**{**data, **{key: D(data.get(key, 0))
                               for key in ("qty", "price", "filled", "entry")}})

    @property
    def algo(self):
        return self.kind in {"stop_limit", "stop_market", "recovery"}


class Engine:
    def __init__(self, exchange, store, notify):
        self.exchange = exchange
        self.store = store
        self.notify = notify
        saved = store.load("engine", {})
        self.settings = Settings().update(saved.get("settings", {}))
        self.mode = saved.get("mode", "auto")
        self.trade = Trade(**saved["trade"]) if saved.get("trade") else None
        self.pending = saved.get("pending")
        self.orders = {role: WorkingOrder.load(data)
                       for role, data in saved.get("orders", {}).items()}
        self.consumed = saved.get("consumed", -1)
        self.position = Position()
        self.candles = {}
        self.loaded_anchor = None
        self.bid = self.ask = D(0)
        self.book_at = 0.0
        self.alerted = -1
        self.queue = asyncio.Queue()
        self.queued = set()
        self.ready = False
        self.user_online = False
        self.validated = False

    def save(self):
        self.store.save("engine", {"settings": self.settings.dump(), "mode": self.mode,
                                   "trade": asdict(self.trade) if self.trade else None,
                                   "pending": self.pending, "consumed": self.consumed,
                                   "orders": {k: asdict(v) for k, v in self.orders.items()}})

    @property
    def config(self):
        return Settings().update(self.trade.settings) if self.trade else self.settings

    @property
    def can_order(self):
        return self.ready and self.user_online and self.validated and not self.pending

    @property
    def exit_side(self):
        return "SELL" if self.position.direction == 1 else "BUY"

    def signal(self, event_type):
        if event_type not in self.queued:
            self.queued.add(event_type)
            self.queue.put_nowait((event_type, None))

    async def on_connection(self, connected):
        self.user_online = connected
        self.ready = False
        if connected:
            self.signal("sync")

    async def on_account(self, event):
        if event.get("e") in {"ORDER_TRADE_UPDATE", "ACCOUNT_UPDATE", "ALGO_UPDATE",
                             "CONDITIONAL_ORDER_TRIGGER_REJECT"}:
            self.signal("sync")

    async def on_book(self, event):
        if event.get("e") == "bookTicker":
            self.bid, self.ask = D(event["b"]), D(event["a"])
            self.book_at = time.monotonic()
            if self.trade and self.position.size:
                self.signal("check_exit")
            elif self.trade and self.trade.phase == "reenter":
                self.signal("reenter")

    async def on_candle(self, event):
        if event.get("e") == "kline":
            self.queue.put_nowait(("candle", (Candle.from_event(event), event["E"])))

    async def command(self, message):
        result = asyncio.get_running_loop().create_future()
        self.queue.put_nowait(("command", (message, result)))
        return await result

    async def timer(self):
        while True:
            await asyncio.sleep(15)
            self.signal("sync")

    async def run(self):
        while True:
            action, data = await self.queue.get()
            self.queued.discard(action)
            try:
                if action == "sync":
                    await self.reconcile()
                elif action == "candle":
                    await self.handle_candle(*data)
                elif action == "check_exit":
                    await self.check_exit()
                elif action == "reenter":
                    await self.reenter()
                elif action == "command":
                    message, result = data
                    reply = await self.handle_command(message)
                    if not result.done():
                        result.set_result(reply)
            except (ValueError, ArithmeticError, *NETWORK) as e:
                log.warning("%s: %s", action, str(e) if isinstance(e, (ValueError, ExchangeError))
                            else type(e).__name__)
                if action == "sync" or isinstance(e, NETWORK):
                    self.ready = False
                if action == "command" and not data[1].done():
                    data[1].set_result(f"변경 확인 필요: {e}" if isinstance(e, ValueError)
                                       else "거래소 응답을 확인할 수 없어. /settings로 상태를 확인해")

    async def handle_command(self, message):
        args = message.strip().split()
        if not args:
            return "명령: /settings, /set, /mode"
        verb = args[0].split("@", 1)[0]
        if verb in {"/start", "/settings"}:
            applied, saved = self.config.dump(), self.settings.dump()
            lines = [f"모드 {self.mode} · 거래소 동기화 {'완료' if self.ready else '대기'}"]
            for key, value in applied.items():
                suffix = f" → {saved[key]} (다음 타점)" if saved[key] != value else ""
                lines.append(f"{key} {value}{suffix}")
            return "\n".join(lines)
        if verb == "/set":
            if len(args) == 5 and args[1] == "weights":
                changes = dict(zip(("entry_pct", "max_margin_pct", "recovery_keep_pct"), args[2:]))
            elif len(args) == 3:
                changes = {args[1]: args[2]}
            else:
                return "/set 설정 값 또는 /set weights 첫비중 최대비중 멘징잔량"
            self.settings = self.settings.update(changes)
            self.save()
            return "저장했어. 다음 독립 타점부터 적용해" if self.trade else "저장했어. 바로 적용해"
        if verb == "/mode" and len(args) == 2 and args[1] in {"auto", "entry_only"}:
            if self.mode != args[1]:
                self.mode = args[1]
                self.save()
                await self.reconcile()
            if not self.ready or (self.mode == "entry_only" and "profit" in self.orders):
                return f"{self.mode} 저장. 거래소 주문 확인 대기 중"
            return f"{self.mode} 적용 완료"
        return "명령: /settings, /set 설정 값, /mode auto|entry_only"

    async def inspect(self, order, *, cancel=False):
        """Resolve one tracked order, including the exchange child of an algo order."""
        report = await self.exchange.lookup(order.id, order.algo)
        if report is None:
            if not order.submitted:
                return time.time() - order.created > 30, None
            raise ValueError(f"기존 주문 조회 대기: {order.id}")
        order.submitted = True
        if not order.algo:
            order.filled = D(report["executedQty"])
            return report["status"] in FINAL, report
        child_id = report.get("actualOrderId")
        if child_id and str(child_id) != "0":
            child = await self.exchange.child(child_id)
            order.filled = D(child["executedQty"])
            if cancel and child["status"] not in FINAL:
                close = WorkingOrder(child["clientOrderId"], "profit_limit", order.side,
                                     order.qty, order.price, order.role, True)
                await self.exchange.cancel(close)
                child = await self.exchange.child(child_id)
                order.filled = D(child["executedQty"])
            return child["status"] in FINAL, child
        return report["algoStatus"] in {"CANCELED", "EXPIRED", "REJECTED", "FINISHED"}, None

    async def cancel_order(self, role):
        order = self.orders.get(role)
        if not order:
            return True
        terminal, report = await self.inspect(order, cancel=True)
        if not terminal:
            reply = await self.exchange.cancel(order)
            if reply is None and not order.submitted:
                # An uncertain submission stays tracked for a later query.
                return False
            terminal, report = await self.inspect(order, cancel=True)
        if terminal:
            await self.finish_order(order, report)
        return terminal

    async def finish_order(self, order, report):
        if order.filled:
            self.position = await self.exchange.position()
        trade = self.trade
        if trade and order.filled and report:
            if order.role == "stop" or order.kind == "recovery":
                await self.book_recovery_pnl(report, order.entry)
            if order.role == "stop":
                self.schedule_reentry_if_flat()
            elif order.kind == "recovery":
                self.set_runner_if_sized(report)
            elif order.role == "profit" and self.position.size <= D(trade.base_qty):
                trade.adds = 0
            trade.known_qty = str(self.position.size)
        if self.orders.get(order.role) is order:
            del self.orders[order.role]
        self.save()

    async def book_recovery_pnl(self, report, entry):
        filled = D(report["executedQty"])
        fills = await self.exchange.trades(report["orderId"])
        if sum((D(fill["qty"]) for fill in fills), D(0)) < filled:
            raise ValueError("청산 체결 상세가 반영되기를 기다리는 중")
        pnl = D(0)
        for fill in fills:
            commission = (D(fill["commission"]) if fill["commissionAsset"] == "USDT"
                          else D(fill["quoteQty"]) * self.exchange.taker)
            pnl += D(fill["realizedPnl"]) - commission
        pnl -= filled * entry * self.exchange.taker
        self.trade.loss = str(max(D(0), D(self.trade.loss) - pnl))

    def recovery_keep_qty(self):
        return down(D(self.trade.seed) * self.config.recovery_keep_pct / 100
                    * LEVERAGE / self.position.entry, self.exchange.market_step)

    def set_runner_if_sized(self, report):
        if self.position.size and self.position.size <= self.recovery_keep_qty():
            self.trade.phase = "runner"
            self.trade.runner_anchor = str(report["avgPrice"])
            self.trade.adds = 1

    def schedule_reentry_if_flat(self):
        trade = self.trade
        if (not self.position.size and self.mode == "auto" and trade.retries < 3
                and D(trade.loss) > 0):
            trade.phase = "reenter"

    async def reconcile(self):
        if not self.user_online:
            return
        if not self.validated:
            await self.exchange.initialize(configure_leverage=True)
            if not (self.trade or self.pending or self.orders) and await self.exchange.open_bot_orders():
                raise ValueError("상태 파일에 없는 기존 봇 주문을 거래소에서 확인해")
            self.validated = True
        self.position = await self.exchange.position()
        if self.pending and not await self.resolve_market():
            return

        for role in ("stop", "profit"):
            order = self.orders.get(role)
            if order:
                terminal, report = await self.inspect(order)
                if terminal:
                    await self.finish_order(order, report)
        if self.trade:
            if not self.position.size:
                if not await self.cancel_order("profit") or not await self.cancel_order("stop"):
                    return
                if self.trade.phase != "reenter" or self.mode != "auto":
                    self.trade = None
            elif self.position.direction != self.trade.direction:
                self.mode = "entry_only"
                self.trade = None
            elif self.position.size != D(self.trade.known_qty):
                if self.position.size > D(self.trade.known_qty):
                    self.mode = "entry_only"
                self.trade.known_qty = str(self.position.size)
                if self.trade.phase == "rotation" and self.position.size <= D(self.trade.base_qty):
                    self.trade.adds = 0
        self.ready = self.user_online
        self.save()
        if self.trade and self.trade.phase == "reenter":
            await self.reenter()
        elif self.trade and self.position.size:
            await self.load_window()
            await self.plan_orders()
        elif self.orders:
            await self.cancel_order("profit")
            await self.cancel_order("stop")

    async def load_window(self):
        if self.loaded_anchor == self.trade.anchor:
            return
        for candle in await self.exchange.candles(self.trade.anchor):
            self.candles.setdefault(candle.start, candle)
        self.loaded_anchor = self.trade.anchor

    async def resolve_market(self, report=None):
        pending = self.pending
        report = report or await self.exchange.lookup(pending["id"])
        if report is None:
            if time.time() - pending.get("created", time.time()) > 30:
                self.position = await self.exchange.position()
                if self.position.qty == D(pending["before"]):
                    self.pending = None
                    if pending["kind"] == "entry":
                        self.trade = None
                    self.save()
                    return True
            return False
        if report["status"] not in FINAL:
            return False
        filled = D(report["executedQty"])
        expected = D(pending["before"]) + (1 if pending["side"] == "BUY" else -1) * filled
        self.position = await self.exchange.position()
        if self.position.qty != expected:
            return False
        kind = pending["kind"]
        if kind in {"recovery_exit", "stop_exit"} and filled:
            await self.book_recovery_pnl(report, D(pending["entry"]))
            if kind == "recovery_exit":
                self.set_runner_if_sized(report)
            else:
                self.schedule_reentry_if_flat()
        self.pending = None
        if not filled:
            if kind in {"entry", "reentry"}:
                self.trade = None
        elif kind == "entry":
            self.trade.base_qty = str(self.position.size)
        elif kind == "add":
            self.trade.adds += 1
            self.trade.anchor = pending["candle"]
            self.trade.phase = "rotation"
        elif kind == "reentry":
            self.trade.retries += 1
            self.trade.phase = "recovery"
            self.trade.anchor = pending["candle"]
        if self.trade:
            self.trade.known_qty = str(self.position.size)
        self.save()
        return True

    async def market(self, kind, qty, side, reduce, candle=None):
        if not self.can_order:
            return
        if candle is not None:
            self.consumed = max(self.consumed, candle)
        self.pending = {"id": client_id(), "before": str(self.position.qty), "side": side,
                        "kind": kind, "candle": candle, "created": time.time(),
                        "entry": str(self.position.entry)}
        self.save()
        try:
            result = await self.exchange.submit_market(self.pending["id"], side, qty, reduce)
        except ExchangeError as e:
            if not e.uncertain:
                self.pending = None
                if kind in {"entry", "reentry"}:
                    self.trade = None
                self.save()
            raise
        if await self.resolve_market(result):
            self.signal("sync")

    async def working(self, role, kind, price, qty):
        previous = self.orders.get(role)
        if previous and (previous.kind, previous.price, previous.qty - previous.filled) == (
                kind, price, qty):
            return
        if not await self.cancel_order(role):
            return
        if previous and previous.filled:
            self.signal("sync")
            return
        order = WorkingOrder(client_id(), kind, self.exit_side, qty, price, role,
                             created=time.time(), entry=self.position.entry)
        self.orders[role] = order
        self.save()
        try:
            await self.exchange.submit_working(order)
        except ExchangeError as e:
            if not e.uncertain:
                del self.orders[role]
                self.save()
                if e.code == -2021:
                    if kind == "stop_limit":
                        await self.working(role, "stop_triggered_limit", price, qty)
                        return
                    if kind == "stop_market":
                        await self.market("stop_exit", qty, self.exit_side, True)
                        return
                    if kind == "recovery" and self.fresh_quote():
                        quote = self.bid if self.position.direction == 1 else self.ask
                        if self.position.direction * (quote - price) >= 0:
                            await self.market("recovery_exit", qty, self.exit_side, True)
                            return
            raise
        order.submitted = True
        self.save()

    async def plan_orders(self):
        if not self.can_order:
            return
        if self.mode == "entry_only":
            await self.cancel_order("profit")
            stop = self.orders.get("stop")
            if stop and self.position.size and stop.qty - stop.filled != self.position.size:
                await self.working("stop", stop.kind, stop.price, self.position.size)
            return
        pos, trade, cfg = self.position, self.trade, self.config
        cap = D(trade.seed) * min(cfg.max_margin_pct, cfg.entry_pct * 16) / 100
        maxed = trade.adds >= 4 or cap - pos.margin < self.exchange.market_step * pos.entry / LEVERAGE
        if trade.phase == "recovery" or maxed:
            if not D(trade.recovery_budget):
                trade.recovery_budget = str(pos.margin)
                self.save()
            stop = price_at_roe(pos.entry, pos.direction, cfg.stop_roe)
            stop = self.exchange.exit_price(pos.direction, stop)
            if pos.liquidation and pos.direction * (stop - pos.liquidation) <= 0:
                raise ValueError("손절 트리거가 청산가 너머야. Binance 앱에서 포지션 확인 필요")
            if stop > 0:
                previous = self.orders.get("stop")
                kind = ("stop_triggered_limit" if previous and previous.kind == "stop_triggered_limit"
                        else f"stop_{cfg.stop_kind}")
                await self.working("stop", kind, stop, pos.size)
        elif not await self.cancel_order("stop"):
            return
        if self.position != pos or self.pending:
            return

        if trade.phase == "recovery":
            keep = self.recovery_keep_qty()
            close = down(pos.size - keep, self.exchange.market_step)
            if keep < self.exchange.market_min or close < self.exchange.market_min:
                raise ValueError("멘징 잔량 또는 청산 수량이 최소 주문 수량보다 작아")
            price = recovery_price(pos.entry, pos.direction, close, D(trade.loss),
                                   pos.entry * close * self.exchange.taker,
                                   self.exchange.taker, cfg.slippage_bps)
            kind = "recovery"
        elif trade.phase == "runner":
            close = pos.size
            anchor = D(trade.runner_anchor)
            price = anchor + pos.direction * (pos.entry * cfg.runner_extra_roe / LEVERAGE / 100)
            if D(trade.loss):
                floor = recovery_price(pos.entry, pos.direction, close, D(trade.loss),
                                       pos.entry * close * self.exchange.taker,
                                       self.exchange.taker, cfg.slippage_bps)
                price = max(price, floor) if pos.direction > 0 else min(price, floor)
            kind = "profit_limit"
        elif pos.size > D(trade.base_qty):
            close = down(pos.size - D(trade.base_qty), self.exchange.step)
            price = price_at_roe(pos.entry, pos.direction, cfg.rotation_roe)
            kind = "profit_limit"
        else:
            await self.cancel_order("profit")
            return
        price = self.exchange.exit_price(pos.direction, price)
        if price <= 0 or close < self.exchange.limit_min:
            raise ValueError("익절 주문이 거래소 가격 또는 수량 범위를 벗어나")
        if kind == "recovery" and "profit" not in self.orders and self.fresh_quote():
            quote = self.bid if pos.direction == 1 else self.ask
            if pos.direction * (quote - price) >= 0:
                await self.market("recovery_exit", close, self.exit_side, True)
                return
        await self.working("profit", kind, price, close)

    def fresh_quote(self):
        return self.bid > 0 and self.ask > 0 and time.monotonic() - self.book_at < 3

    async def handle_candle(self, candle, event_at):
        self.candles[candle.start] = candle
        keep_after = candle.start - 600_000
        anchor = self.trade.anchor if self.trade else -10**8
        self.candles = {start: row for start, row in self.candles.items()
                        if start >= keep_after or anchor <= start < anchor + 300_000}
        cfg = self.config
        now = int(time.time() * 1000) + self.exchange.clock_offset
        if now - event_at > 3500 or not candle.signal or candle.volume < cfg.volume:
            return
        if candle.start > self.alerted:
            self.alerted = candle.start
            direction = "양봉 → 숏 신호" if candle.signal > 0 else "음봉 → 롱 신호"
            self.notify(f"BTCUSDT 1분봉 거래량 {candle.volume:,.0f} BTC · {direction}")
        if not self.can_order or candle.start <= self.consumed:
            return
        if not self.trade and not self.position.size and not self.orders:
            await self.enter(candle)
        elif (self.mode == "auto" and self.trade and self.position.size
              and self.trade.phase in {"rotation", "runner"} and self.trade.adds < 4
              and self.position.direction == -candle.signal):
            await self.add(candle)

    async def enter(self, candle):
        seed, available = await self.exchange.balance()
        margin = seed * self.settings.entry_pct / 100
        if margin <= 0 or margin > available:
            return
        direction = -candle.signal
        estimate = self.ask if self.fresh_quote() else candle.close
        qty = self.exchange.opening_quantity(margin, estimate)
        if qty * estimate > self.exchange.max_notional:
            raise ValueError("100배 허용 명목가 한도 초과")
        self.trade = Trade(self.settings.dump(), str(seed), direction, candle.start)
        await self.market("entry", qty, "BUY" if direction == 1 else "SELL", False, candle.start)

    async def add(self, candle):
        seed, cfg, pos = D(self.trade.seed), self.config, self.position
        cap = seed * min(cfg.max_margin_pct, cfg.entry_pct * 16) / 100
        margin = min(pos.margin, cap - pos.margin)
        if margin <= 0 or "stop" in self.orders:
            return
        estimate = self.ask if self.fresh_quote() else candle.close
        qty = self.exchange.opening_quantity(margin, estimate)
        _, available = await self.exchange.balance()
        if margin > available or (pos.size + qty) * estimate > self.exchange.max_notional:
            return
        if not await self.cancel_order("profit"):
            return
        if pos != self.position:
            self.signal("sync")
            return
        await self.market("add", qty, "BUY" if pos.direction == 1 else "SELL", False, candle.start)

    async def check_exit(self):
        pos = self.position
        if (not self.can_order or self.mode != "auto" or not self.trade or not pos.size
                or self.trade.phase != "rotation" or pos.size > D(self.trade.base_qty)
                or not self.fresh_quote()):
            return
        gap = unfavorable_gap(self.candles.values(), self.trade.anchor, pos, self.config.gap_pct)
        threshold = self.config.rotation_roe if gap else self.config.first_roe
        quote = self.bid if pos.direction == 1 else self.ask
        if roe_at(pos.entry, pos.direction, quote) > threshold:
            if await self.cancel_order("profit") and await self.cancel_order("stop"):
                if self.position == pos:
                    await self.market("exit", pos.size, self.exit_side, True)

    async def reenter(self):
        trade = self.trade
        if (not self.can_order or self.mode != "auto" or not trade
                or trade.phase != "reenter" or self.position.size or self.orders
                or not self.fresh_quote()):
            return
        margin = D(trade.recovery_budget)
        _, available = await self.exchange.balance()
        if margin > available:
            raise ValueError("재진입 증거금 부족")
        estimate = self.ask
        qty = self.exchange.opening_quantity(margin, estimate)
        if qty * estimate > self.exchange.max_notional:
            raise ValueError("재진입이 100배 허용 명목가 한도를 넘어")
        minute = ((int(time.time() * 1000) + self.exchange.clock_offset) // 60000) * 60000
        await self.market("reentry", qty, "BUY" if trade.direction == 1 else "SELL", False, minute)
