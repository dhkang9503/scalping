import asyncio
from dataclasses import asdict, dataclass, field
import json
import logging
import time
from uuid import uuid4

import aiohttp

from .exchange import ExchangeError
from .settings import PROFIT_BOOST_ROUNDS, Settings
from .strategy import (D, LEVERAGE, SYMBOL, Position, down, price_at_roe, roe_at,
                       recovery_price, unfavorable_gap_pct)
from .telegram import HELP_MESSAGE, account_status_message, fill_alert, settings_message, volume_alert


log = logging.getLogger(__name__)
FINAL = {"FILLED", "CANCELED", "EXPIRED", "EXPIRED_IN_MATCH", "REJECTED"}
NETWORK = (aiohttp.ClientError, asyncio.TimeoutError, ExchangeError)
FILL_ALERTS = {"add", "rotation_exit", "exit", "stop_exit", "recovery_exit"}


def client_id():
    return "sc_" + uuid4().hex[:26]


def audit(event, **details):
    log.info("trade_event %s", json.dumps({"event": event, "symbol": SYMBOL, **details},
                                         default=str, ensure_ascii=False))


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
    range_high: str = "0"
    range_low: str = "0"
    range_through: int | None = None
    market_stop: dict = field(default_factory=dict)
    stop_partial: bool = False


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
    before: D = D(0)
    reason: dict = field(default_factory=dict)
    observed: str = ""

    @classmethod
    def load(cls, data):
        return cls(**{**data, **{key: D(data.get(key, 0))
                               for key in ("qty", "price", "filled", "entry", "before")}})

    @property
    def algo(self):
        return self.kind in {"stop_limit", "stop_market", "recovery"}


class Engine:
    def __init__(self, exchange, store, notify):
        self.exchange = exchange
        self.store = store
        self.notify = notify
        saved = store.load("engine", {})
        self.settings = Settings.restore(saved.get("settings", {}))
        self.mode = saved.get("mode", "auto")
        self.trade = Trade(**saved["trade"]) if saved.get("trade") else None
        if self.trade:
            self.trade.settings = Settings.restore(self.trade.settings, active=True).dump()
        self.pending = saved.get("pending")
        self.orders = {role: WorkingOrder.load(data)
                       for role, data in saved.get("orders", {}).items()}
        self.consumed = saved.get("consumed", -1)
        boost = saved.get("profit_boost", {})
        self.profit_boost_enabled = boost.get("enabled", False)
        self.profit_boost_round = boost.get("round", 0)
        self.profit_boost_pnl = boost.get("pnl")
        self.profit_boost_orders = boost.get("orders") if self.trade else None
        self.profit_boost_full_stop = bool(self.trade and boost.get("full_stop"))
        self.position = Position()
        self.candles = {}
        self.range_dirty = True
        self.signal_online = self.signal_received = self.range_online = False
        self.bid = self.ask = D(0)
        self.book_at = 0.0
        self.quote_timestamp = 0
        self.book_minute = -1
        self.loss_add_attempt = -1
        self.alerted = -1
        self.last_skip = {}
        self.queue = asyncio.Queue()
        self.queued = set()
        self.ready = False
        self.user_online = False
        self.validated = False

    def save(self):
        self.store.save("engine", {"settings": self.settings.dump(), "mode": self.mode,
                                   "trade": asdict(self.trade) if self.trade else None,
                                   "pending": self.pending, "consumed": self.consumed,
                                   "profit_boost": {
                                       "enabled": self.profit_boost_enabled,
                                       "round": self.profit_boost_round, "pnl": self.profit_boost_pnl,
                                       "orders": self.profit_boost_orders if self.trade else None,
                                       "full_stop": self.profit_boost_full_stop if self.trade else False,
                                   },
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

    def order_skipped(self, action, trigger, reason, **details):
        signature = (trigger, reason)
        if self.last_skip.get(action) != signature:
            self.last_skip[action] = signature
            audit("order_skipped", action=action, trigger=trigger, reason=reason, **details)

    async def on_connection(self, connected):
        if not connected and self.user_online:
            audit("sync_paused", reason="user_stream_disconnected")
        self.user_online = connected
        self.ready = False
        if connected:
            self.signal("sync")

    async def on_account(self):
        self.signal("sync")

    async def on_book(self, bid, ask, event_at):
        now = int(time.time() * 1000) + self.exchange.clock_offset
        if bid <= 0 or ask < bid or event_at < self.quote_timestamp or now - event_at > 3000:
            return
        self.bid, self.ask = bid, ask
        self.book_at = time.monotonic()
        self.quote_timestamp = event_at
        self.book_minute = event_at // 60_000 * 60_000
        if self.trade and self.position.size:
            # Never lose a brief breach when multiple ticker events are coalesced.
            self.latch_market_stop()
            self.signal("check_position")
        elif self.trade and self.trade.phase == "reenter":
            self.signal("reenter")

    async def on_candle(self, candle, event_at):
        self.signal_received = True
        self.queue.put_nowait(("candle", (candle, event_at)))

    async def on_signal_connection(self, connected):
        self.signal_online = connected
        if not connected:
            self.signal_received = False

    async def on_range_candle(self, candle):
        self.queue.put_nowait(("range", candle))

    async def on_range_connection(self, connected):
        self.range_online = connected
        self.range_dirty = True
        if not connected:
            self.bid = self.ask = D(0)
            self.book_at = 0.0
            self.quote_timestamp = 0
        if self.trade:
            self.signal("sync")

    async def command(self, message):
        args = message.split(maxsplit=1)
        if args and args[0].split("@", 1)[0] == "/status":
            return await self.account_status()
        result = asyncio.get_running_loop().create_future()
        self.queue.put_nowait(("command", (message, result)))
        return await result

    async def account_status(self):
        try:
            (wallet, available), position = await asyncio.gather(
                self.exchange.balance(), self.exchange.position()
            )
        except (ValueError, ArithmeticError, KeyError, *NETWORK) as exc:
            log.warning("Bitget account status unavailable: %s", type(exc).__name__)
            return "⚠️ Bitget 잔고와 포지션을 조회할 수 없어. 잠시 뒤 /status를 다시 입력해."
        quote = None
        if position.size and position.entry > 0 and self.fresh_quote():
            quote = self.bid if position.direction == 1 else self.ask
        return account_status_message(wallet, available, position, quote)

    async def timer(self):
        last_sync = time.monotonic()
        while True:
            await asyncio.sleep(0.5)
            if (self.trade and self.trade.market_stop) or time.monotonic() - last_sync >= 15:
                self.signal("sync")
                last_sync = time.monotonic()

    async def run(self):
        while True:
            action, data = await self.queue.get()
            self.queued.discard(action)
            try:
                if action == "sync":
                    await self.reconcile()
                elif action == "candle":
                    await self.handle_candle(*data)
                elif action == "range":
                    self.handle_range_candle(data)
                elif action == "check_position":
                    await self.check_position()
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
                    if self.ready:
                        audit("sync_paused", reason=type(e).__name__, action=action)
                    self.ready = False
                if action == "command" and not data[1].done():
                    data[1].set_result(f"변경 확인 필요: {e}" if isinstance(e, ValueError)
                                       else "거래소 응답을 확인할 수 없어. /settings로 상태를 확인해")

    async def handle_command(self, message):
        args = message.strip().split()
        if not args:
            return "🤖 전체 명령어는 /help에서 확인해."
        verb = args[0].split("@", 1)[0]
        if verb == "/help":
            return HELP_MESSAGE
        if verb in {"/start", "/settings"}:
            return settings_message(self.config.dump(), self.settings.dump(),
                                    mode=self.mode, ready=self.ready,
                                    boost_enabled=self.profit_boost_enabled,
                                    boost_round=self.profit_boost_round,
                                    boost_pnl=self.profit_boost_pnl,
                                    boost_in_progress=bool(self.trade))
        if verb == "/set":
            if len(args) == 3 and args[1] == "profit_boost":
                if args[2] not in {"on", "off"}:
                    raise ValueError("profit_boost는 on 또는 off")
                enabled = args[2] == "on"
                if enabled != self.profit_boost_enabled:
                    self.profit_boost_enabled = enabled
                    self.profit_boost_round = 0
                    self.profit_boost_pnl = self.profit_boost_orders = None
                    self.profit_boost_full_stop = False
                    self.save()
                    audit("profit_boost_changed", enabled=enabled)
                return ("수익금 증액 켰어. 다음 기본 비중 진입부터 계산해" if enabled
                        else "수익금 증액 껐어. 다음 진입은 기본 비중으로 들어가")
            if len(args) == 5 and args[1] == "weights":
                changes = dict(zip(("entry_pct", "max_margin_pct", "recovery_keep_pct"), args[2:]))
            elif len(args) == 3:
                changes = {args[1]: args[2]}
            else:
                return "/set 설정 값 또는 /set weights 첫비중 최대비중 멘징잔량"
            previous = self.settings.dump()
            self.settings = self.settings.update(changes)
            self.save()
            updated = self.settings.dump()
            audit("settings_changed", previous={key: previous[key] for key in changes},
                  current={key: updated[key] for key in changes}, pending=bool(self.trade))
            return "저장했어. 다음 독립 타점부터 적용해" if self.trade else "저장했어. 바로 적용해"
        if verb == "/mode" and len(args) == 2 and args[1] in {"auto", "entry_only"}:
            if self.mode != args[1]:
                previous = self.mode
                self.mode = args[1]
                self.save()
                audit("mode_changed", previous=previous, mode=self.mode, reason="telegram_command")
                await self.reconcile()
            if not self.ready or (self.mode == "entry_only" and "profit" in self.orders):
                return f"{self.mode} 저장. 거래소 주문 확인 대기 중"
            return f"{self.mode} 적용 완료"
        return "🤖 전체 명령어는 /help에서 확인해."

    def record_fill(self, action, source, report, trade, *, loss_before=None, recovery_pnl=None):
        filled = D(report["executedQty"])
        price = D(report.get("avgPrice") or 0)
        before = abs(D(source.get("before", 0)))
        entry = D(source.get("entry", 0))
        opening = action in {"entry", "add", "reentry"}
        direction = trade.direction if trade else (1 if source["side"] == "BUY" else -1)
        if not trade and not opening:
            direction = -direction
        cfg = Settings().update(trade.settings) if trade else self.settings
        reason = source.get("reason") or {}
        if not reason:
            fallback = {
                "stop_exit": cfg.stop_roe,
                "rotation_exit": cfg.rotation_roe,
            }
            reason = {"target_roe": fallback[action]} if action in fallback else {}
        seed = D(trade.seed) if trade else D(0)
        event = {
            "action": action, "client_id": source["id"], "order_id": report.get("orderId"),
            "status": report["status"], "side": source["side"], "direction": direction,
            "requested_qty": source.get("qty"), "before_qty": before,
            "filled_qty": filled, "price": price, "remaining_qty": self.position.qty,
            "gross_pnl": (price - entry) * filled * direction if not opening and price and entry else None,
            "before_pct": before * entry / LEVERAGE / seed * 100 if seed and before else None,
            "remaining_pct": self.position.margin / seed * 100 if seed else None,
            "adds": trade.adds if trade else 0, "max_adds": cfg.max_adds,
            "retries": trade.retries if trade else 0,
            "loss_before": loss_before, "recovery_pnl": recovery_pnl,
            "reason": reason,
        }
        if action == "stop_exit":
            event["stop_execution"] = ("limit" if source["kind"] in
                                       {"stop_limit", "stop_triggered_limit"} else "market")
        audit("order_filled", **event)
        if action in FILL_ALERTS:
            self.notify(fill_alert(event))

    def stop_remaining(self, order, report):
        status = report["status"]
        if order.filled >= order.qty or status in FINAL:
            return
        observation = f"{status}:{order.filled}"
        if order.observed != observation:
            order.observed = observation
            audit("stop_unfilled", client_id=order.id, order_id=report.get("orderId"),
                  status=status, filled_qty=order.filled, unfilled_qty=order.qty - order.filled)

    def observe_fill(self, order, report):
        previous = order.filled
        order.filled = D(report["executedQty"])
        if order.role == "stop":
            if self.trade and order.filled:
                self.trade.stop_partial = True
            if order.algo or order.kind == "stop_triggered_limit":
                self.stop_remaining(order, report)
        elif report["status"] not in FINAL and order.filled > previous:
            audit("order_partially_filled", client_id=order.id, order_id=report.get("orderId"),
                  filled_qty=order.filled, unfilled_qty=order.qty - order.filled,
                  avg_price=report.get("avgPrice"), status=report["status"])

    async def inspect(self, order, *, cancel=False):
        """Resolve one tracked order, including the exchange child of an algo order."""
        report = await self.exchange.lookup(order.id, order.algo)
        if report is None:
            if not order.submitted:
                return time.time() - order.created > 30, None
            raise ValueError(f"기존 주문 조회 대기: {order.id}")
        order.submitted = True
        if not order.algo:
            self.observe_fill(order, report)
            return report["status"] in FINAL, report
        child_id = report.get("actualOrderId")
        if child_id and str(child_id) != "0":
            child = await self.exchange.child(child_id)
            if cancel and child["status"] not in FINAL:
                await self.exchange.cancel_child(child_id)
                child = await self.exchange.child(child_id)
            self.observe_fill(order, child)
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
            if (order.role == "stop" and order.before and self.position.size
                    and order.filled >= max(order.qty, abs(order.before))):
                raise ValueError("전량 손절 체결의 포지션 반영을 기다리는 중")
        trade = self.trade
        pnl = None
        loss_before = D(trade.loss) if trade else D(0)
        action = "rotation_exit"
        if trade and order.filled and report:
            if order.role == "stop" or order.kind == "recovery":
                pnl = await self.book_recovery_pnl(report, order.entry)
            self.track_profit_boost_fill(report, order.side)
            if order.role == "stop":
                self.schedule_reentry_if_flat(report.get("updateTime"))
            elif order.kind == "recovery":
                self.set_runner_if_sized(report)
            elif order.role == "profit" and self.position.size <= D(trade.base_qty):
                trade.adds = 0
            trade.known_qty = str(self.position.size)
        if order.role == "stop":
            action = "stop_exit"
        elif order.kind == "recovery":
            action = "recovery_exit"
        elif (order.reason.get("rule") == "runner_tp"
              or (not order.reason and trade and trade.phase == "runner")):
            action = "exit"
            if not order.reason:
                order.reason = {"rule": "runner_tp", "target_roe": self.config.runner_extra_roe}
        if self.orders.get(order.role) is order:
            del self.orders[order.role]
        self.save()
        if order.filled and report:
            if action == "stop_exit" and self.position.size:
                audit("stop_unfilled", client_id=order.id, order_id=report["orderId"],
                      status=report["status"], remaining_qty=self.position.size)
            self.record_fill(action, asdict(order), report, trade,
                             loss_before=loss_before, recovery_pnl=pnl)
        else:
            audit("order_closed_unfilled", client_id=order.id, role=order.role, kind=order.kind,
                  status=report["status"] if report else "ALGO_TERMINAL")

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
        return pnl

    def track_profit_boost_fill(self, report, side):
        orders = self.profit_boost_orders
        if orders is not None:
            qty = D(report["executedQty"])
            order_id = str(report.get("orderId") or "")
            orders[order_id] = str(qty if side == "BUY" else -qty)

    async def profit_boost_cycle_pnl(self, orders):
        if not orders or "" in orders or sum(map(D, orders.values())):
            return None, "unmatched_fills"
        pnl = D(0)
        try:
            async with asyncio.timeout(5):
                for order_id, signed_qty in orders.items():
                    fills = await self.exchange.trades(order_id)
                    if sum(D(fill["qty"]) for fill in fills) != abs(D(signed_qty)):
                        return None, "incomplete_fills"
                    for fill in fills:
                        if fill["commissionAsset"] != "USDT":
                            return None, "unverified_usdt_fee"
                        pnl += D(fill["realizedPnl"]) - D(fill["commission"])
        except (ValueError, ArithmeticError, KeyError, *NETWORK):
            return None, "fill_lookup_failed"
        return pnl, "settled"

    async def finish_profit_boost_cycle(self):
        if self.profit_boost_orders is None:
            return
        pnl, pnl_status = await self.profit_boost_cycle_pnl(self.profit_boost_orders)
        self.profit_boost_orders = None
        completed_round = self.profit_boost_round
        full_stop = self.profit_boost_full_stop
        if full_stop or completed_round == PROFIT_BOOST_ROUNDS:
            self.profit_boost_round = 0
            reason = "full_stop" if full_stop else "rounds_completed"
        else:
            self.profit_boost_round += 1
            reason = "next_round"
        self.profit_boost_pnl = str(pnl) if pnl is not None else None
        audit("profit_boost_cycle_closed", round=completed_round, net_pnl_usdt=pnl,
              pnl_status=pnl_status, full_stop=full_stop, reason=reason,
              next_round=self.profit_boost_round,
              next_bonus_usdt=max(D(0), pnl or D(0)) if self.profit_boost_round else D(0))

    def recovery_keep_qty(self):
        return down(D(self.trade.seed) * self.config.recovery_keep_pct / 100
                    * LEVERAGE / self.position.entry, self.exchange.market_step)

    def set_runner_if_sized(self, report):
        if self.position.size and self.position.size <= self.recovery_keep_qty():
            self.trade.phase = "runner"
            self.trade.runner_anchor = str(report["avgPrice"])
            self.trade.adds = 1

    def schedule_reentry_if_flat(self, filled_at=None):
        if self.position.size:
            return
        trade = self.trade
        trade.market_stop.clear()
        trade.stop_partial = False
        if trade.phase == "stopped":
            return
        limit = self.config.max_reentries
        if trade.retries >= limit:
            # Do not reuse a running Binance candle after the final stop, even on restart.
            timestamp = int(filled_at or 0) or int(time.time() * 1000) + self.exchange.clock_offset
            self.consumed = max(self.consumed, timestamp // 60_000 * 60_000)
            trade.phase = "stopped"
            self.profit_boost_full_stop = True
            reason = "retry_limit" if limit else "reentry_disabled"
        elif self.mode == "auto" and D(trade.loss) > 0:
            trade.phase = "reenter"
            audit("reentry_scheduled", attempt=trade.retries + 1, max_reentries=limit,
                  recovery_loss=trade.loss)
            return
        else:
            reason = "manual_exit_mode" if self.mode != "auto" else "no_loss_to_recover"
        audit("reentry_finished", attempts=trade.retries, max_reentries=limit,
              reason=reason, recovery_loss=trade.loss)

    async def reconcile(self):
        if not self.user_online:
            return
        if not self.validated:
            await self.exchange.initialize(configure_leverage=True)
            if not (self.trade or self.pending or self.orders):
                position, orders = await asyncio.gather(self.exchange.position(), self.exchange.open_bot_orders())
                if position.size or orders:
                    raise ValueError("상태 파일에 없는 Bitget BTCUSDT 포지션 또는 기존 봇 주문을 확인해")
            self.validated = True
        self.position = await self.exchange.position()
        if self.pending and not await self.resolve_market():
            return

        # A lagging plan/child lookup must not block an emergency reduction.
        if (self.trade and self.position.size and self.position.direction == self.trade.direction
                and self.position.size <= D(self.trade.known_qty)
                and self.user_online and self.latch_market_stop()):
            self.ready = True
            await self.check_market_stop(verified=self.position)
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
                # A legacy snapshot can contain a queued retry without a configured limit.
                if self.trade.phase == "reenter" and self.trade.retries >= self.config.max_reentries:
                    self.schedule_reentry_if_flat()
                if self.trade.phase != "reenter" or self.mode != "auto":
                    if D(self.trade.known_qty):
                        audit("external_position_closed", previous_qty=self.trade.known_qty)
                    await self.finish_profit_boost_cycle()
                    self.trade = None
            elif self.position.direction != self.trade.direction:
                self.mode = "entry_only"
                audit("external_position_detected", reason="direction_changed",
                      previous_qty=self.trade.known_qty, new_qty=self.position.qty, mode=self.mode)
                self.profit_boost_round = 0
                self.profit_boost_pnl = None
                self.trade = None
            elif self.position.size != D(self.trade.known_qty):
                previous_qty = D(self.trade.known_qty)
                if self.position.size > D(self.trade.known_qty):
                    self.mode = "entry_only"
                    audit("external_position_detected", reason="size_increased",
                          previous_qty=previous_qty, new_qty=self.position.qty, mode=self.mode)
                else:
                    audit("position_size_reconciled", previous_qty=previous_qty,
                          new_qty=self.position.qty, mode=self.mode)
                self.trade.known_qty = str(self.position.size)
                if (self.trade.phase == "rotation" and not self.trade.stop_partial
                        and self.position.size <= D(self.trade.base_qty)):
                    self.trade.adds = 0
        if self.trade and self.position.size and self.trade.phase == "rotation" and not self.latch_market_stop():
            await self.load_window()
        if not self.ready and self.user_online:
            audit("sync_ready", position_qty=self.position.qty, mode=self.mode)
        self.ready = self.user_online
        self.save()
        if self.trade and self.trade.phase == "reenter":
            await self.reenter()
        elif self.trade and self.position.size:
            await self.plan_orders()
        elif self.orders:
            await self.cancel_order("profit")
            await self.cancel_order("stop")

    def observe_range(self, candle):
        trade = self.trade
        if candle.start < trade.anchor:
            return
        trade.range_high = str(max(D(trade.range_high), candle.high))
        low = D(trade.range_low)
        trade.range_low = str(min(low, candle.low) if low else candle.low)
        previous = trade.range_through
        next_start = trade.anchor if previous is None else previous + 60_000
        if candle.start > next_start:
            self.range_dirty = True
        elif previous is None or candle.start > previous:
            trade.range_through = candle.start

    async def load_window(self):
        if not self.range_dirty and self.range_online:
            return
        trade = self.trade
        start = trade.anchor if trade.range_through is None else trade.range_through
        self.range_dirty = False
        try:
            candles = await self.exchange.candles(start)
        except NETWORK:
            self.range_dirty = True
            raise
        for candle in candles:
            self.observe_range(candle)
        if not candles and trade.range_through is None:
            self.range_dirty = True
        audit("position_range_restored", anchor=trade.anchor, through=trade.range_through,
              high=trade.range_high, low=trade.range_low, incomplete=self.range_dirty)

    def range_gap(self):
        trade = self.trade
        gap = unfavorable_gap_pct(self.position, D(trade.range_high), D(trade.range_low))
        return gap if gap > 0 and gap >= self.config.gap_pct else D(0)

    def reset_range(self, report, pending):
        trade = self.trade
        update_time = report.get("updateTime")
        trade.anchor = int(update_time) // 60_000 * 60_000 if update_time else pending["candle"]
        trade.range_high = trade.range_low = "0"
        trade.range_through = None
        self.range_dirty = True
        for candle in sorted(self.candles.values(), key=lambda row: row.start):
            self.observe_range(candle)

    async def resolve_market(self, report=None):
        pending = self.pending
        fallback = pending["kind"] == "stop_exit" and (pending.get("reason") or {}).get("rule") == "market_stop"
        report = report or await self.exchange.lookup(pending["id"])
        if report is None:
            if fallback:
                # A lost acknowledgement is not proof of a fill or a rejection.
                # An independently verified full limit fill can settle the race.
                stop = self.orders.get("stop")
                if stop and not self.position.size:
                    terminal, limit = await self.inspect(stop)
                    if terminal and limit and stop.filled >= stop.qty:
                        await self.finish_order(stop, limit)
                        self.pending = None
                        self.save()
                        return True
                # Retain the existing timeout policy only when the position
                # is unchanged and there is no live order with this client ID.
                if (time.time() - pending["created"] <= 30
                        or self.position.qty != D(pending["before"])
                        or pending["id"] in await self.exchange.open_bot_orders()):
                    return False
            if time.time() - pending.get("created", time.time()) > 30:
                self.position = await self.exchange.position()
                if self.position.qty == D(pending["before"]):
                    audit("order_unconfirmed_closed", client_id=pending["id"],
                          action=pending["kind"], remaining_qty=self.position.qty)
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
        # A simultaneous reduce-only limit fill can leave less than expected.
        if self.position.qty != expected and not (
                fallback and expected * self.position.qty >= 0 and self.position.size < abs(expected)):
            return False
        kind = pending["kind"]
        trade = self.trade
        pnl = None
        loss_before = D(trade.loss) if trade else D(0)
        if kind in {"recovery_exit", "stop_exit"} and filled:
            pnl = await self.book_recovery_pnl(report, D(pending["entry"]))
            if kind == "recovery_exit":
                self.set_runner_if_sized(report)
            else:
                self.schedule_reentry_if_flat(report.get("updateTime"))
        if trade and filled:
            self.track_profit_boost_fill(report, pending["side"])
        self.pending = None
        if not filled:
            if kind in {"entry", "reentry"}:
                if kind == "reentry" and trade:
                    await self.finish_profit_boost_cycle()
                self.trade = None
        elif kind == "entry":
            self.trade.base_qty = str(self.position.size)
            self.reset_range(report, pending)
        elif kind == "add":
            self.trade.adds += 1
            self.reset_range(report, pending)
            self.trade.phase = "rotation"
        elif kind == "reentry":
            self.trade.retries += 1
            self.trade.phase = "recovery"
            self.reset_range(report, pending)
        if self.trade:
            self.trade.known_qty = str(self.position.size)
        self.save()
        if filled:
            if kind == "stop_exit" and self.position.size:
                audit("stop_unfilled", client_id=pending["id"], order_id=report["orderId"],
                      status=report["status"], remaining_qty=self.position.qty)
            self.record_fill(kind, pending, report, trade, loss_before=loss_before, recovery_pnl=pnl)
        else:
            audit("order_closed_unfilled", client_id=pending["id"], action=kind,
                  order_id=report.get("orderId"), status=report["status"])
        return True

    async def market(self, kind, qty, side, reduce, candle=None, *, reason=None):
        if not self.can_order:
            return
        if candle is not None:
            self.consumed = max(self.consumed, candle)
        self.pending = {"id": client_id(), "before": str(self.position.qty), "side": side,
                        "kind": kind, "candle": candle, "created": time.time(),
                        "entry": str(self.position.entry), "qty": str(qty), "reason": reason or {}}
        self.save()
        oid = self.pending["id"]
        audit("order_requested", client_id=oid, action=kind, kind="market", qty=qty, side=side,
              before_qty=self.position.qty, reason=reason)
        try:
            result = await self.exchange.submit_market(oid, side, qty, reduce)
        except NETWORK as e:
            rejected = isinstance(e, ExchangeError) and not e.uncertain
            audit("order_rejected" if rejected else "order_result_pending", client_id=oid,
                  action=kind, code=getattr(e, "code", None),
                  reason=str(e) if isinstance(e, ExchangeError) else type(e).__name__)
            if rejected:
                self.pending = None
                if kind in {"entry", "reentry"}:
                    if kind == "reentry" and self.trade:
                        await self.finish_profit_boost_cycle()
                    self.trade = None
                self.save()
            raise
        if await self.resolve_market(result):
            self.signal("sync")
        else:
            audit("order_result_pending", client_id=oid, order_id=result.get("orderId"),
                  action=kind, status=result.get("status"))

    async def working(self, role, kind, price, qty, *, reason=None):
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
                             created=time.time(), entry=self.position.entry,
                             before=self.position.qty, reason=reason or {})
        self.orders[role] = order
        self.save()
        audit("order_requested", client_id=order.id, role=role, kind=kind, qty=qty, price=price,
              side=order.side, before_qty=order.before, reason=reason)
        try:
            result = await self.exchange.submit_working(order)
        except NETWORK as e:
            rejected = isinstance(e, ExchangeError) and not e.uncertain
            audit("order_rejected" if rejected else "order_result_pending", client_id=order.id,
                  role=role, kind=kind, code=getattr(e, "code", None),
                  reason=str(e) if isinstance(e, ExchangeError) else type(e).__name__)
            if rejected:
                del self.orders[role]
                self.save()
                if e.trigger_crossed:
                    if kind == "stop_limit":
                        await self.working(role, "stop_triggered_limit", price, qty, reason=reason)
                        return
                    if kind == "stop_market":
                        await self.market("stop_exit", qty, self.exit_side, True, reason=reason)
                        return
                    if kind == "recovery" and self.fresh_quote():
                        quote = self.bid if self.position.direction == 1 else self.ask
                        if self.position.direction * (quote - price) >= 0:
                            await self.market("recovery_exit", qty, self.exit_side, True, reason=reason)
                            return
            raise
        order.submitted = True
        self.save()
        result = result or {}
        audit("order_registered", client_id=order.id, role=role, kind=kind,
              order_id=result.get("orderId"), algo_id=result.get("algoId"),
              qty=qty, price=price)

    def at_add_limit(self, cfg):
        if self.trade.stop_partial or self.trade.adds >= cfg.max_adds:
            return True
        estimate = self.ask if self.fresh_quote() else self.position.entry
        minimum = self.exchange.minimum_opening_quantity(estimate) * estimate / LEVERAGE
        return D(self.trade.seed) * cfg.margin_cap_pct / 100 - self.position.margin < minimum

    def latch_market_stop(self):
        trade, pos = self.trade, self.position
        if not trade or not pos.size or pos.direction != trade.direction:
            return False
        if trade.market_stop:
            return True
        if self.pending or not self.fresh_quote() or pos.entry <= 0 or pos.size > D(trade.known_qty):
            return False
        if self.mode != "auto" and "stop" not in self.orders:
            return False
        cfg = self.config
        if (cfg.stop_kind != "limit_market" or trade.phase not in {"rotation", "recovery", "runner"}
                or (trade.phase != "recovery" and not self.at_add_limit(cfg))):
            return False
        quote = self.bid if pos.direction == 1 else self.ask
        observed = roe_at(pos.entry, pos.direction, quote)
        if observed > cfg.market_stop_roe:
            return False
        trade.market_stop = {"rule": "market_stop", "target_roe": str(cfg.market_stop_roe),
                             "observed_roe": str(observed), "quote": str(quote)}
        if not D(trade.recovery_budget):
            trade.recovery_budget = str(pos.margin)
        self.save()
        audit("market_stop_triggered", **trade.market_stop)
        return True

    async def check_market_stop(self, *, verified=None):
        if not self.latch_market_stop():
            return False
        if not self.can_order:
            return True
        # Do not remove exchange protection while waiting for REST. One-way
        # reduceOnly prevents a late fill from opening a reversed position.
        live = verified or await self.exchange.position()
        if (not live.size or live.direction != self.trade.direction
                or live.size > self.position.size or live.entry != self.position.entry):
            self.signal("sync")
            return True
        self.position = live
        await self.market("stop_exit", live.size, self.exit_side, True,
                          reason=dict(self.trade.market_stop))
        return True

    async def plan_orders(self):
        if not self.can_order:
            return
        if await self.check_market_stop():
            return
        if self.mode == "entry_only":
            await self.cancel_order("profit")
            stop = self.orders.get("stop")
            if stop and self.position.size and stop.qty - stop.filled != self.position.size:
                await self.working("stop", stop.kind, stop.price, self.position.size,
                                   reason=stop.reason)
            return
        pos, trade, cfg = self.position, self.trade, self.config
        gap_exit = trade.phase == "rotation" and self.range_gap()
        if gap_exit and await self.check_exit():
            return
        maxed = self.at_add_limit(cfg)
        if trade.phase == "recovery" or maxed:
            if not D(trade.recovery_budget):
                trade.recovery_budget = str(pos.margin)
                self.save()
            stop = price_at_roe(pos.entry, pos.direction, cfg.stop_roe)
            stop = self.exchange.exit_price(pos.direction, stop)
            if pos.liquidation and pos.direction * (stop - pos.liquidation) <= 0:
                self.order_skipped("stop", trade.anchor, "trigger_beyond_liquidation",
                                   trigger_price=stop, liquidation_price=pos.liquidation)
                raise ValueError("손절 트리거가 청산가 너머야. Bitget 앱에서 포지션 확인 필요")
            if stop > 0:
                previous = self.orders.get("stop")
                kind = ("stop_triggered_limit" if previous and previous.kind == "stop_triggered_limit"
                        else "stop_market" if cfg.stop_kind == "market" else "stop_limit")
                rule = "recovery_stop" if trade.phase == "recovery" else "protective_stop"
                await self.working("stop", kind, stop, pos.size,
                                   reason={"rule": rule, "target_roe": cfg.stop_roe})
        elif not await self.cancel_order("stop"):
            return
        if self.position != pos or self.pending:
            return
        if gap_exit:
            await self.cancel_order("profit")
            return

        if trade.phase == "recovery":
            keep = self.recovery_keep_qty()
            close = down(pos.size - keep, self.exchange.market_step)
            if keep < self.exchange.market_min or close < self.exchange.market_min:
                self.order_skipped("recovery_exit", trade.anchor, "quantity_below_minimum",
                                   keep_qty=keep, close_qty=close, minimum_qty=self.exchange.market_min)
                raise ValueError("멘징 잔량 또는 청산 수량이 최소 주문 수량보다 작아")
            price = recovery_price(pos.entry, pos.direction, close, D(trade.loss),
                                   pos.entry * close * self.exchange.taker,
                                   self.exchange.taker, cfg.slippage_bps)
            kind = "recovery"
            reason = {"rule": "recover_losses", "target_loss": trade.loss, "keep_qty": keep}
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
            reason = {"rule": "runner_tp", "target_roe": cfg.runner_extra_roe, "anchor_price": anchor}
        elif pos.size > D(trade.base_qty):
            close = down(pos.size - D(trade.base_qty), self.exchange.step)
            price = price_at_roe(pos.entry, pos.direction, cfg.rotation_roe)
            kind = "profit_limit"
            reason = {"rule": "rotation_tp", "target_roe": cfg.rotation_roe}
        else:
            await self.cancel_order("profit")
            return
        price = self.exchange.exit_price(pos.direction, price)
        if price <= 0 or close < self.exchange.limit_min:
            self.order_skipped("profit", trade.anchor, "invalid_price_or_quantity",
                               price=price, close_qty=close, minimum_qty=self.exchange.limit_min)
            raise ValueError("익절 주문이 거래소 가격 또는 수량 범위를 벗어나")
        if kind == "recovery" and "profit" not in self.orders and self.fresh_quote():
            quote = self.bid if pos.direction == 1 else self.ask
            if pos.direction * (quote - price) >= 0:
                await self.market("recovery_exit", close, self.exit_side, True, reason=reason)
                return
        await self.working("profit", kind, price, close, reason=reason)

    def fresh_quote(self):
        return self.bid > 0 and self.ask > 0 and time.monotonic() - self.book_at < 3

    def can_add(self, candle_start):
        trade = self.trade
        return (self.can_order and self.mode == "auto" and trade and self.position.size
                and trade.phase in {"rotation", "runner"} and trade.adds < self.config.max_adds
                and not trade.market_stop and not trade.stop_partial
                and candle_start > self.consumed and "stop" not in self.orders)

    def candle_context(self, candle):
        return {"rule": "volume_signal", "candle_time": candle.start,
                "candle_direction": candle.signal, "volume": candle.volume,
                "volume_threshold": self.config.volume, "candle_price": candle.close}

    def opening_qty(self, action, trigger, margin, estimate):
        try:
            return self.exchange.opening_quantity(margin, estimate)
        except ValueError as exc:
            self.order_skipped(action, trigger, "exchange_quantity_filter",
                               margin=margin, estimate=estimate, detail=str(exc))
            raise

    def handle_range_candle(self, candle):
        self.candles[candle.start] = candle
        keep_after = candle.start - 600_000
        self.candles = {start: row for start, row in self.candles.items()
                        if start >= keep_after}
        if self.trade and self.trade.phase == "rotation" and self.position.size:
            was_dirty, old_gap = self.range_dirty, self.range_gap()
            self.observe_range(candle)
            if (self.range_dirty and not was_dirty) or (not old_gap and self.range_gap()):
                self.signal("sync")

    async def handle_candle(self, candle, event_at):
        cfg = self.config
        now = int(time.time() * 1000) + self.exchange.clock_offset
        if (not self.signal_online or now - event_at > 3500 or not candle.signal
                or candle.volume < cfg.volume):
            return
        if candle.start > self.alerted:
            self.alerted = candle.start
            audit("volume_signal", **self.candle_context(candle))
            self.notify(volume_alert(candle, cfg.volume))
        if not self.can_order and candle.start > self.consumed:
            self.order_skipped("signal", candle.start, "order_pending" if self.pending else "sync_wait")
        if not self.can_order or candle.start <= self.consumed:
            return
        if not self.trade and not self.position.size and not self.orders:
            await self.enter(candle)
        elif self.can_add(candle.start) and self.position.direction == -candle.signal:
            if not (self.trade.phase == "rotation" and self.range_gap() and await self.check_exit()):
                await self.add(candle.start, reason=self.candle_context(candle))

    async def enter(self, candle):
        if not self.fresh_quote():
            self.order_skipped("entry", candle.start, "stale_execution_quote")
            return
        seed, available = await self.exchange.balance()
        if not self.signal_online or not self.fresh_quote():
            self.order_skipped("entry", candle.start, "execution_feed_unavailable")
            return
        estimate = self.ask
        base_margin = seed * self.settings.entry_pct / 100
        margin = base_margin
        if margin <= 0 or margin > available:
            self.order_skipped("entry", candle.start, "insufficient_margin",
                               required=margin, available=available)
            return
        context = self.candle_context(candle)
        if self.profit_boost_enabled:
            previous_pnl = D(self.profit_boost_pnl) if self.profit_boost_pnl is not None else None
            bonus = max(D(0), previous_pnl or D(0))
            cap = seed * self.settings.margin_cap_pct / 100
            if not self.profit_boost_round:
                boost_reason = "base_round"
            elif previous_pnl is None:
                boost_reason = "unverified_pnl"
            elif not bonus:
                boost_reason = "nonpositive_pnl"
            elif base_margin + bonus > min(cap, self.exchange.max_notional / LEVERAGE):
                boost_reason = "margin_cap"
            elif base_margin + bonus > available:
                boost_reason = "insufficient_margin"
            else:
                boost_reason = "applied"
                margin += bonus
            context["profit_boost"] = {
                "round": self.profit_boost_round, "previous_net_pnl_usdt": previous_pnl,
                "base_margin_usdt": base_margin, "bonus_usdt": margin - base_margin,
                "order_margin_usdt": margin, "reason": boost_reason,
            }
        direction = -candle.signal
        qty = self.opening_qty("entry", candle.start, margin, estimate)
        if qty * estimate > self.exchange.max_notional:
            self.order_skipped("entry", candle.start, "max_notional",
                               requested=qty * estimate, maximum=self.exchange.max_notional)
            raise ValueError("100배 허용 명목가 한도 초과")
        self.trade = Trade(self.settings.dump(), str(seed), direction, candle.start)
        self.profit_boost_orders = {} if self.profit_boost_enabled else None
        self.profit_boost_full_stop = False
        await self.market("entry", qty, "BUY" if direction == 1 else "SELL", False, candle.start,
                          reason=context)

    async def add(self, candle_start, *, reason):
        seed, cfg, pos = D(self.trade.seed), self.config, self.position
        cap = seed * cfg.margin_cap_pct / 100
        remaining_margin = cap - pos.margin
        margin = min(pos.margin, remaining_margin)
        if margin <= 0 or "stop" in self.orders or self.trade.adds >= cfg.max_adds:
            return
        if not self.fresh_quote():
            self.order_skipped("add", candle_start, "stale_execution_quote")
            return
        estimate = self.ask
        minimum_margin = self.exchange.minimum_opening_quantity(estimate) * estimate / LEVERAGE
        if minimum_margin > remaining_margin:
            self.order_skipped("add", candle_start, "margin_cap",
                               required=minimum_margin, remaining_margin=remaining_margin)
            return
        margin = max(margin, minimum_margin)
        qty = self.opening_qty("add", candle_start, margin, estimate)
        _, available = await self.exchange.balance()
        if margin > available:
            self.order_skipped("add", candle_start, "insufficient_margin",
                               required=margin, available=available)
            return
        if (pos.size + qty) * estimate > self.exchange.max_notional:
            self.order_skipped("add", candle_start, "max_notional",
                               requested=(pos.size + qty) * estimate, maximum=self.exchange.max_notional)
            return
        if not await self.cancel_order("profit"):
            self.order_skipped("add", candle_start, "profit_cancel_pending")
            return
        if pos != self.position:
            self.order_skipped("add", candle_start, "position_changed_during_cancel",
                               before_qty=pos.qty, remaining_qty=self.position.qty)
            self.signal("sync")
            return
        if (self.trade.market_stop or not self.fresh_quote()
                or (reason["rule"] == "volume_signal" and not self.signal_online)):
            self.order_skipped("add", candle_start, "execution_feed_unavailable")
            self.signal("sync")
            return
        await self.market("add", qty, "BUY" if pos.direction == 1 else "SELL", False, candle_start,
                          reason=reason)

    async def check_position(self):
        if await self.check_market_stop():
            return
        if await self.check_exit():
            return
        minute = self.book_minute
        if (minute <= self.loss_add_attempt or not self.fresh_quote()
                or not self.can_add(minute)):
            return
        pos = self.position
        quote = self.bid if pos.direction == 1 else self.ask
        observed = roe_at(pos.entry, pos.direction, quote)
        threshold = self.config.add_loss_roe
        if observed <= threshold:
            self.loss_add_attempt = minute
            reason = {"rule": "loss_roe", "target_roe": threshold, "observed_roe": observed,
                      "quote": quote, "candle_time": minute}
            audit("loss_roe_add_signal", **reason)
            await self.add(minute, reason=reason)

    async def check_exit(self):
        pos = self.position
        if (not self.can_order or self.mode != "auto" or not self.trade or not pos.size
                or self.trade.phase != "rotation" or not self.fresh_quote()):
            return False
        gap = self.range_gap()
        if not gap and pos.size > D(self.trade.base_qty):
            return False
        cfg = self.config
        threshold = cfg.rotation_roe if gap else cfg.first_roe
        quote = self.bid if pos.direction == 1 else self.ask
        observed = roe_at(pos.entry, pos.direction, quote)
        if observed < threshold or (not gap and observed == threshold):
            return False
        if (await self.cancel_order("profit") and self.position == pos
                and await self.cancel_order("stop") and self.position == pos):
            quote = self.bid if pos.direction == 1 else self.ask
            observed = roe_at(pos.entry, pos.direction, quote)
            if (self.trade.market_stop or not self.fresh_quote()
                    or observed < threshold or (not gap and observed == threshold)):
                self.signal("sync")
                return True
            reason = {"rule": "range_gap_tp" if gap else "first_tp", "target_roe": threshold,
                      "observed_roe": observed, "quote": quote}
            if gap:
                reason.update(gap_pct=gap, gap_threshold=cfg.gap_pct, anchor=self.trade.anchor)
            await self.market("exit", pos.size, self.exit_side, True, reason=reason)
        elif self.position != pos:
            self.signal("sync")
        return True

    async def reenter(self):
        trade = self.trade
        if (not self.can_order or self.mode != "auto" or not trade
                or trade.phase != "reenter" or self.position.size or self.orders
                or trade.retries >= self.config.max_reentries or not self.fresh_quote()):
            return
        margin = D(trade.recovery_budget)
        _, available = await self.exchange.balance()
        trigger = (trade.anchor, trade.retries + 1)
        if margin > available:
            self.order_skipped("reentry", trigger, "insufficient_margin",
                               required=margin, available=available)
            raise ValueError("재진입 증거금 부족")
        estimate = self.ask
        qty = self.opening_qty("reentry", trigger, margin, estimate)
        if qty * estimate > self.exchange.max_notional:
            self.order_skipped("reentry", trigger, "max_notional",
                               requested=qty * estimate, maximum=self.exchange.max_notional)
            raise ValueError("재진입이 100배 허용 명목가 한도를 넘어")
        minute = ((int(time.time() * 1000) + self.exchange.clock_offset) // 60000) * 60000
        await self.market("reentry", qty, "BUY" if trade.direction == 1 else "SELL", False, minute,
                          reason={"rule": "after_stop", "attempt": trade.retries + 1,
                                  "recovery_loss": trade.loss})
