import asyncio
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from scalper.__main__ import import_binance_settings, main, notify_when_ready
from scalper.exchange import ExchangeError
from scalper.engine import Engine
from scalper.settings import Settings, Store
from scalper.strategy import Candle, D, LEVERAGE, Position, down, up, recovery_price


class Exchange:
    market_step = step = limit_min = market_min = D(".001")
    max_notional = D("100000")
    taker = D(".0005")
    clock_offset = 0

    def __init__(self):
        self.pos = Position()
        self.orders = {}
        self.market_calls = []
        self.fill_details = {}
        self.pin = D(100000)
        self.market_fee = D(0)
        self.market_exit_pnl = D(0)

    async def position(self):
        return self.pos

    async def balance(self):
        return D(1000), D(1000)

    async def candles(self, start):
        return []

    def minimum_opening_quantity(self, estimate):
        return self.market_min

    def opening_quantity(self, margin, estimate):
        return down(margin * LEVERAGE / estimate, self.market_step)

    def exit_price(self, direction, price):
        tick = D(".1")
        return up(price, tick) if direction == 1 else down(price, tick)

    async def submit_market(self, oid, side, qty, reduce):
        self.market_calls.append((side, qty, reduce))
        new = self.pos.qty + (qty if side == "BUY" else -qty)
        self.pos = Position(new, self.pos.entry if reduce and new else self.pin if new else D(0))
        result = {"status": "FILLED", "executedQty": str(qty), "orderId": oid,
                  "avgPrice": str(self.pin)}
        self.orders[oid] = result
        self.fill_details[oid] = [{"qty": str(qty),
                                  "realizedPnl": self.market_exit_pnl if reduce else D(0),
                                  "commission": self.market_fee, "commissionAsset": "USDT"}]
        return result

    async def submit_working(self, order):
        data = {"algoStatus": "NEW", "actualOrderId": ""} if order.algo else {
            "status": "NEW", "executedQty": "0", "orderId": order.id}
        self.orders[order.id] = data

    async def lookup(self, oid, algo=False):
        return self.orders.get(oid)

    async def cancel(self, order):
        data = self.orders[order.id]
        data["algoStatus" if order.algo else "status"] = "CANCELED"
        return data

    async def cancel_child(self, order_id):
        self.orders[order_id]["status"] = "CANCELED"

    async def child(self, order_id):
        return self.orders[order_id]

    async def trades(self, order_id):
        return self.fill_details[order_id]

    def fill(self, order, qty, remaining, price, pnl="0"):
        child_id = order.id if not order.algo else order.id + "_child"
        report = {"status": "FILLED", "executedQty": str(qty), "orderId": child_id,
                  "avgPrice": str(price), "clientOrderId": child_id}
        self.orders[child_id] = report
        if order.algo:
            self.orders[order.id] = {"algoStatus": "FINISHED", "actualOrderId": child_id}
        self.fill_details[child_id] = [{"qty": str(qty), "realizedPnl": pnl,
                                        "commission": "1", "commissionAsset": "USDT"}]
        self.pos = Position(remaining, self.pos.entry if remaining else D(0))


class EngineFixture(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = Store(Path(self.temp.name) / "state.db")
        self.addCleanup(self.store.db.close)
        self.exchange = Exchange()
        self.alerts = []
        self.engine = Engine(self.exchange, self.store, self.alerts.append)
        self.engine.user_online = self.engine.validated = self.engine.ready = True
        self.engine.signal_online = self.engine.range_online = True
        self.engine.bid = self.engine.ask = D(100000)
        self.engine.book_at = time.monotonic()
        self.minute = 60_000

    async def feed_candle(self, candle):
        self.engine.handle_range_candle(candle)
        await self.engine.handle_candle(candle, int(time.time() * 1000))

    async def candle(self, offset=0, *, high="100100", volume=2000):
        t = self.minute + offset * 60_000
        await self.feed_candle(Candle(t, D(99900), D(high), D(99800), D(100000), D(volume)))
        await self.engine.reconcile()


class EntrySizingTests(EngineFixture):
    def setUp(self):
        super().setUp()
        self.exchange.market_step = self.exchange.market_min = D(".0001")

    async def test_fixed_default_across_wallet_sizes_and_directions(self):
        self.assertIn("고정 1.5 USDT", await self.engine.handle_command("/settings"))
        self.exchange.balance = AsyncMock(return_value=(D(100), D(100)))
        await self.candle()
        self.assertEqual(self.exchange.pos.margin, D("1.5"))
        self.exchange.pos = Position()
        await self.engine.reconcile()
        self.exchange.balance.return_value = (D(2000), D(2000))
        await self.feed_candle(Candle(120000, D(100100), D(100200), D(99900), D(100000), D(2000)))
        self.assertEqual(self.exchange.market_calls, [
            ("SELL", D(".0015"), False), ("BUY", D(".0015"), False)])

    async def test_default_fixed_five_adds_stop_and_no_reentry(self):
        for i in range(6):
            await self.candle(i)
            self.assertEqual(self.exchange.pos.margin, D("1.5") * 2 ** i)
            self.assertEqual("stop" in self.engine.orders, i == 5)
        self.assertEqual(self.engine.config.margin_cap(D(1000)), D(48))
        stop = self.engine.orders["stop"]
        self.assertEqual(stop.qty, D(".048"))
        self.exchange.fill(stop, stop.qty, D(0), stop.price, "-48")
        await self.engine.reconcile()
        await self.engine.reconcile()
        self.assertIsNone(self.engine.trade)
        self.assertEqual(len(self.exchange.market_calls), 6)

    async def test_profitable_exits_do_not_increase_next_order_in_either_mode(self):
        self.exchange.market_exit_pnl = D(2)
        self.exchange.market_fee = D(".1")
        self.exchange.trades = AsyncMock()
        for index, expected in enumerate(("1.5", "1.5", "3", "3")):
            if index == 2:
                await self.engine.handle_command("/set entry_pct 0.3")
            await self.candle(index)
            self.assertEqual(self.exchange.pos.margin, D(expected))
            await self.engine.market("exit", self.exchange.pos.size, "BUY", True)
            await self.engine.reconcile()
        self.exchange.trades.assert_not_awaited()

    async def test_wallet_ceiling_uses_original_seed_for_adds_and_stop(self):
        self.exchange.balance = AsyncMock(return_value=(D(100), D(100)))
        await self.candle()
        self.exchange.balance.return_value = (D(1000), D(1000))
        for i in range(1, 5):
            await self.candle(i)
        self.assertEqual(self.exchange.pos.margin, D(10))
        self.assertEqual(self.engine.trade.adds, 3)
        self.assertEqual(self.engine.orders["stop"].qty, D(".010"))

    async def test_switch_commands_preserve_values_and_active_snapshot(self):
        command = self.engine.handle_command
        self.assertIn("0.4%", await command("/set entry_pct 0.4"))
        self.assertIn("고정 2 USDT", await command("/set entry_usdt 2"))
        await self.candle()
        self.assertEqual(self.exchange.pos.margin, D(2))
        await command("/set entry_mode pct")
        restored = Engine(self.exchange, self.store, self.alerts.append)
        self.assertIn("고정 2 USDT → 0.4% · 다음 타점부터", await restored.handle_command("/settings"))
        self.assertEqual(restored.config.margin_cap(D(1000)), D(64))
        self.assertEqual(restored.settings.entry_margin(D(1000)), D(4))
        self.exchange.pos = Position()
        await self.engine.reconcile()
        await self.candle(1)
        self.assertEqual(self.exchange.pos.margin, D(4))
        self.assertIn("고정 2 USDT", await command("/set entry_mode fixed"))
        await command("/set weights 0.5 12 1")
        self.assertEqual(self.engine.settings.entry_mode, "pct")
        self.assertEqual(self.engine.settings.entry_margin(D(200)), D(1))

    async def test_upgrade_preserves_running_pct_and_drops_old_profit_state(self):
        await self.engine.handle_command("/set entry_pct 0.4")
        await self.candle()
        old = self.store.load("engine")
        for values in (old["settings"], old["trade"]["settings"]):
            del values["entry_mode"], values["entry_usdt"]
        old["profit_boost"] = {"enabled": True, "round": 1, "pnl": "20", "orders": {}}
        self.store.save("engine", old)
        restored = Engine(self.exchange, self.store, self.alerts.append)
        self.assertIn("0.4% → 고정 1.5 USDT", await restored.handle_command("/settings"))
        self.assertEqual(restored.config.margin_cap(D(1000)), D(100))
        self.assertEqual(restored.settings.entry_margin(D(1000)), D("1.5"))
        self.assertNotIn("증액", await restored.handle_command("/settings"))
        self.assertNotIn("profit_boost", await restored.handle_command("/help"))
        with self.assertRaises(ValueError):
            await restored.handle_command("/set profit_boost on")
        restored.save()
        self.assertNotIn("profit_boost", self.store.load("engine"))
        await restored.handle_command("/set entry_mode pct")
        again = Engine(self.exchange, self.store, self.alerts.append)
        self.assertEqual(again.settings.entry_mode, "pct")
        self.assertEqual(again.settings.entry_pct, D("0.4"))

    async def test_invalid_commands_leave_settings_unchanged(self):
        original = self.engine.settings
        values = ("0", "-1", "NaN", "Infinity", "1e-9", "1e999999", "abc")
        for arg in ["entry_usdt " + v for v in values] + ["entry_mode auto", "entry_pct 0"]:
            with self.subTest(arg=arg), self.assertRaises(ValueError):
                await self.engine.handle_command("/set " + arg)
            self.assertEqual(self.engine.settings, original)

    async def test_skip_when_fixed_margin_exceeds_wallet_cap_or_available(self):
        for seed, available, reason in ((10, 10, "margin_cap"), (100, 1, "insufficient_margin")):
            self.exchange.balance = AsyncMock(return_value=(D(seed), D(available)))
            await self.candle()
            self.assertEqual(self.engine.last_skip["entry"][1], reason)
            self.assertIsNone(self.engine.trade)
        self.assertFalse(self.exchange.market_calls)

    async def test_recovery_keep_is_checked_against_fixed_cap_only_with_reentry(self):
        await self.engine.handle_command("/set max_reentries 1")
        self.exchange.balance = AsyncMock(return_value=(D(5000), D(5000)))
        await self.candle()
        self.assertEqual(self.engine.last_skip["entry"][1], "recovery_keep_too_large")
        self.assertFalse(self.exchange.market_calls)
        await self.engine.handle_command("/set max_reentries 0")
        await self.candle(1)
        self.assertEqual(self.exchange.pos.margin, D("1.5"))


class EngineTests(EngineFixture):
    def setUp(self):
        super().setUp()
        # Retain the original four-add scenario for the legacy regression suite.
        self.engine.settings = Settings.restore({}, active=True)

    async def max_position(self):
        for i in range(5):
            await self.candle(i)
        self.assertEqual(self.exchange.pos.size, D(".08"))
        self.assertIn("stop", self.engine.orders)

    async def test_intrabar_duplicate_and_rotation_fill(self):
        await self.candle()
        await self.candle()
        self.assertEqual(self.exchange.market_calls, [("SELL", D(".006"), False)])
        self.assertEqual(self.alerts, [
            "<b>🔴 숏 신호 · BTCUSDT</b>\n📊 1분봉 양봉 · <b>2,000 BTC</b> / 기준 2,000 BTC"
        ])
        await self.candle(1)
        self.assertIn("물타기 1/4회 체결", self.alerts[-1])
        self.assertIn("1분봉 양봉", self.alerts[-1])
        profit = self.engine.orders["profit"]
        self.assertEqual(profit.qty, D(".006"))
        self.assertEqual(profit.price, D("99900"))
        self.exchange.fill(profit, D(".006"), D("-.006"), D(99900))
        await self.engine.reconcile()
        self.assertEqual(self.engine.trade.adds, 0)
        self.assertIn("순환매 부분익절", self.alerts[-1])
        self.assertIn("실현손익(수수료 전) <b>+0.60 USDT</b>", self.alerts[-1])
        alert_count = len(self.alerts)
        await self.engine.reconcile()
        self.assertEqual(len(self.alerts), alert_count)
        await self.candle(2)
        self.assertEqual(self.engine.trade.adds, 1)

    async def test_weights_snapshot_and_restart(self):
        await self.candle()
        self.assertIn("다음", await self.engine.handle_command("/set weights 0.75 12 1.5"))
        self.assertEqual(self.engine.config.entry_pct, D(".6"))
        self.assertEqual(self.engine.settings.entry_pct, D(".75"))
        settings_message = await self.engine.handle_command("/settings")
        self.assertIn("🟢 거래소 연결 완료 · 자동매매", settings_message)
        self.assertIn("0.6% → 0.75% · 다음 타점부터", settings_message)
        saved = Engine(self.exchange, self.store, self.alerts.append)
        self.assertEqual(saved.config.entry_pct, D(".6"))
        self.assertEqual(saved.settings.max_margin_pct, D(12))
        self.assertEqual(saved.settings.recovery_keep_pct, D("1.5"))
        self.exchange.pos = Position()
        await self.engine.reconcile()
        self.assertIsNone(self.engine.trade)
        self.assertEqual(self.engine.config.entry_pct, D(".75"))
        await self.candle(1)
        self.assertEqual(self.exchange.pos.size, D(".007"))

    async def test_help_lists_commands_without_changing_settings(self):
        original = self.engine.settings
        reply = await self.engine.handle_command("/help")
        self.assertIn("BTCUSDT 봇 도움말", reply)
        self.assertIn("<code>/status</code>", reply)
        self.assertIn("<code>/set weights 0.3 10 1</code>", reply)
        for name in original.dump():
            self.assertIn(f"<code>/set {name} ", reply)
        self.assertEqual(self.engine.settings, original)
        self.assertEqual(await self.engine.handle_command("/start"),
                         await self.engine.handle_command("/settings"))

    async def test_status_fetches_account_and_position_without_entering_order_queue(self):
        self.exchange.balance = AsyncMock(return_value=(D(100), D("98.25")))
        self.exchange.pos = Position(D("-.002"), D(51000), D(55000))
        self.engine.bid, self.engine.ask = D(50923), D(50949)

        message = await asyncio.wait_for(self.engine.command("/status@scalper_bot"), 1)

        self.assertIn("100.0000 USDT", message)
        self.assertIn("98.2500 USDT", message)
        self.assertIn("숏 · 0.002 BTC", message)
        self.assertIn("51,000.00 USDT", message)
        self.assertIn("55,000.00 USDT", message)
        self.assertIn("50,949.00 USDT", message)
        self.assertIn("+0.1020 USDT", message)
        self.assertIn("ROE +10.00%", message)
        self.assertTrue(self.engine.queue.empty())
        self.assertEqual(self.engine.position, Position())
        self.assertEqual(self.exchange.market_calls, [])

    async def test_status_distinguishes_flat_from_a_position_with_no_recent_quote(self):
        self.assertIn("보유 포지션 없음", await self.engine.command("/status"))
        self.exchange.pos = Position(D(".001"), D(51000))
        self.engine.book_at = float("-inf")
        message = await self.engine.command("/status")
        self.assertIn("롱 · 0.001 BTC", message)
        self.assertIn("실시간 호가 대기 중", message)
        self.assertNotIn("ROE", message)

    async def test_status_query_failure_does_not_suspend_order_processing(self):
        self.exchange.balance = AsyncMock(side_effect=ExchangeError(500, "timeout", "unavailable"))
        with self.assertLogs("scalper.engine", "WARNING"):
            self.assertIn("조회할 수 없어", await self.engine.command("/status"))
        self.assertTrue(self.engine.can_order)
        self.assertTrue(self.engine.queue.empty())

    async def test_mode_changes_while_open(self):
        await self.max_position()
        stop_id = self.engine.orders["stop"].id
        self.assertIn("완료", await self.engine.handle_command("/mode entry_only"))
        self.assertNotIn("profit", self.engine.orders)
        self.assertEqual(self.engine.orders["stop"].id, stop_id)
        await self.candle(5)
        self.assertEqual(len(self.exchange.market_calls), 5)
        self.assertIn("완료", await self.engine.handle_command("/mode auto"))
        self.assertIn("profit", self.engine.orders)
        self.assertEqual(self.engine.orders["stop"].id, stop_id)

    async def test_reentry_command_validation_and_snapshot(self):
        command = self.engine.handle_command
        self.assertIn("즉시 재진입 0회", await command("/settings"))
        for invalid in ("-1", "1.5", "4", "NaN", "on"):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "max_reentries"):
                await command("/set max_reentries " + invalid)
        self.assertEqual(self.engine.settings.max_reentries, 0)
        await command("/set max_reentries 2")
        await self.max_position()
        self.assertIn("다음", await command("/set max_reentries 0"))
        restored = Engine(self.exchange, self.store, self.alerts.append)
        self.assertIn("2회 → 0회 · 다음 타점부터", await restored.handle_command("/settings"))
        self.assertEqual(restored.config.max_reentries, 2)
        self.assertEqual(restored.settings.max_reentries, 0)
        for attempt in range(3):
            self.exchange.fill(self.engine.orders["stop"], D(".08"), D(0), D(101000), "-80")
            await self.engine.reconcile()
            await self.engine.reconcile()
            if attempt < 2:
                self.assertEqual(self.engine.trade.retries, attempt + 1)
        self.assertIsNone(self.engine.trade)
        self.assertEqual(self.engine.config.max_reentries, 0)
        self.assertEqual(len(self.exchange.market_calls), 7)

    async def test_default_stop_waits_for_fresh_signal_at_new_wallet_base_after_restart(self):
        await self.max_position()
        self.assertEqual(self.exchange.market_calls[0], ("SELL", D(".006"), False))
        stop = self.engine.orders["stop"]
        self.exchange.fill(stop, stop.qty, D(0), stop.price, "-80")
        stop_minute = self.minute + 6 * 60_000
        self.exchange.orders[stop.id + "_child"]["updateTime"] = str(stop_minute + 59999)
        with self.assertLogs("scalper.engine", "INFO") as logs:
            await self.engine.reconcile()
            await self.engine.reconcile()
        self.assertIn('"reason": "reentry_disabled"', " ".join(logs.output))
        self.assertNotIn("reentry_scheduled", " ".join(logs.output))
        self.assertIsNone(self.engine.trade)
        self.assertFalse(self.engine.orders)
        self.assertEqual(self.engine.consumed, stop_minute)

        self.engine = Engine(self.exchange, self.store, self.alerts.append)
        self.engine.user_online = self.engine.validated = self.engine.signal_online = True
        self.engine.ask = self.engine.bid = D(100000)
        self.engine.book_at = time.monotonic()
        self.exchange.balance = AsyncMock(return_value=(D(900), D(900)))
        await self.engine.reconcile()
        await self.candle(6)
        await self.candle(7, volume=1999)
        self.assertEqual(len(self.exchange.market_calls), 5)
        # A new bearish candle signals a long, independently of the stopped short.
        signal = Candle(stop_minute + 60_000, D(100100), D(100100), D(99900), D(100000), D(2000))
        await self.feed_candle(signal)
        await self.engine.reconcile()
        await self.feed_candle(signal)
        self.assertEqual(len(self.exchange.market_calls), 6)
        self.assertEqual(self.exchange.market_calls[-1], ("BUY", D(".005"), False))
        self.assertEqual(self.engine.trade.phase, "rotation")
        self.assertEqual(self.engine.trade.loss, "0")
        self.assertEqual(self.engine.trade.retries, 0)
        self.assertEqual(self.engine.trade.adds, 0)
        self.assertFalse(self.engine.orders)

    async def test_market_stop_after_crossed_trigger_uses_same_zero_limit(self):
        await self.engine.handle_command("/set stop_kind market")
        submit = self.exchange.submit_working

        async def crossed(order):
            if order.kind == "stop_market":
                raise ExchangeError(400, "stop_crossed", "Already triggered", trigger_crossed=True)
            await submit(order)

        self.exchange.submit_working = crossed
        self.exchange.market_exit_pnl = D("-80")
        for offset in range(5):
            await self.candle(offset)
        await self.engine.reconcile()
        self.assertIsNone(self.engine.trade)
        self.assertFalse(self.engine.orders)
        self.assertEqual(self.exchange.market_calls[-1], ("BUY", D(".08"), True))
        self.assertEqual(len(self.exchange.market_calls), 6)
        self.minute = self.engine.consumed
        await self.candle()
        self.assertIsNone(self.engine.trade)
        await self.candle(1)
        self.assertEqual(self.exchange.market_calls[-1], ("SELL", D(".006"), False))

    async def test_partial_stop_keeps_protection_until_flat(self):
        await self.max_position()
        stop = self.engine.orders["stop"]
        self.exchange.fill(stop, D(".03"), D("-.05"), stop.price, "-30")
        self.exchange.orders[stop.id + "_child"]["status"] = "CANCELED"
        await self.engine.reconcile()
        self.assertEqual(self.engine.orders["stop"].qty, D(".05"))
        self.assertIsNotNone(self.engine.trade)
        self.assertEqual(self.engine.trade.phase, "rotation")
        remaining = self.engine.orders["stop"]
        self.exchange.fill(remaining, D(".05"), D(0), remaining.price, "-50")
        await self.engine.reconcile()
        self.assertIsNone(self.engine.trade)
        self.assertFalse(self.engine.orders)
        self.assertEqual(len(self.exchange.market_calls), 5)

    async def test_upgrade_does_not_send_queued_legacy_reentry(self):
        await self.engine.handle_command("/set max_reentries 3")
        await self.max_position()
        self.engine.book_at = 0
        self.exchange.fill(self.engine.orders["stop"], D(".08"), D(0), D(101000), "-80")
        await self.engine.reconcile()
        state = self.store.load("engine")
        self.assertEqual(state["trade"]["phase"], "reenter")
        del state["settings"]["max_reentries"]
        del state["trade"]["settings"]["max_reentries"]
        self.store.save("engine", state)
        restarted = Engine(self.exchange, self.store, self.alerts.append)
        restarted.user_online = restarted.validated = True
        restarted.ask = restarted.bid = D(100000)
        restarted.book_at = time.monotonic()
        await restarted.reconcile()
        await restarted.reenter()
        self.assertIsNone(restarted.trade)
        self.assertEqual(len(self.exchange.market_calls), 5)
        self.assertEqual(restarted.settings.max_reentries, 0)

    async def test_recovery_trims_to_one_percent_and_resumes_rotation(self):
        await self.engine.handle_command("/set max_reentries 1")
        await self.max_position()
        alert_count = len(self.alerts)
        self.exchange.fill(self.engine.orders["stop"], D(".08"), D(0), D(101000), "-80")
        with self.assertLogs("scalper.engine", "INFO") as logs:
            await self.engine.reconcile()
            await self.engine.reconcile()
        self.assertEqual(len(self.alerts), alert_count + 1)
        self.assertIn("손절 체결", self.alerts[-1])
        self.assertIn('"action": "reentry"', "\n".join(logs.output))
        self.assertEqual(self.engine.trade.retries, 1)
        self.assertEqual(self.engine.trade.phase, "recovery")
        recovery = self.engine.orders["profit"]
        self.assertEqual(recovery.kind, "recovery")
        self.assertEqual(recovery.qty, D(".07"))
        self.exchange.fill(recovery, D(".07"), D("-.01"), recovery.price, "100")
        await self.engine.reconcile()
        self.assertIn("멘징 부분청산", self.alerts[-1])
        self.assertIn("회수 계산액 +95.50 USDT", self.alerts[-1])
        self.assertEqual(self.engine.trade.phase, "runner")
        self.assertEqual(self.engine.trade.adds, 1)
        self.assertEqual(self.exchange.pos.size, D(".01"))
        self.assertEqual(self.engine.orders["profit"].price, recovery.price - 100)
        self.minute = self.engine.consumed + 60_000
        await self.candle()
        self.assertEqual(self.exchange.pos.size, D(".02"))
        self.assertEqual(self.engine.trade.phase, "rotation")
        self.assertEqual(self.engine.trade.adds, 2)

    async def test_fourth_full_stop_ends_trade(self):
        await self.engine.handle_command("/set max_reentries 3")
        await self.max_position()
        for retry in range(4):
            self.exchange.fill(self.engine.orders["stop"], D(".08"), D(0), D(101000), "-80")
            await self.engine.reconcile()
            await self.engine.reconcile()
            if retry < 3:
                self.assertEqual(self.engine.trade.retries, retry + 1)
        self.assertIsNone(self.engine.trade)
        self.assertEqual(len(self.exchange.market_calls), 8)

    async def test_stop_waiting_for_fill_is_logged_once(self):
        await self.max_position()
        count = len(self.alerts)
        order = self.engine.orders["stop"]
        child = "triggered-stop"
        self.exchange.orders[order.id] = {"algoStatus": "TRIGGERED", "actualOrderId": child}
        self.exchange.orders[child] = {"status": "NEW", "executedQty": "0", "orderId": child}
        with self.assertLogs("scalper.engine", "INFO") as logs:
            await self.engine.reconcile()
            await self.engine.reconcile()
        self.assertEqual(sum('"event": "stop_unfilled"' in line for line in logs.output), 1)
        self.assertEqual(len(self.alerts), count)

    async def test_legacy_working_order_still_alerts_after_restart(self):
        await self.candle()
        await self.candle(1)
        state = self.store.load("engine")
        for field in ("before", "reason", "observed"):
            del state["orders"]["profit"][field]
        self.store.save("engine", state)
        restarted = Engine(self.exchange, self.store, self.alerts.append)
        restarted.user_online = restarted.validated = True
        order = restarted.orders["profit"]
        self.exchange.fill(order, D(".006"), D("-.006"), D(99900))
        await restarted.reconcile()
        self.assertIn("순환매 부분익절", self.alerts[-1])
        self.assertIn("+10% ROE", self.alerts[-1])

    async def test_first_position_exit_uses_high_after_five_bars(self):
        await self.candle()
        for minute in range(1, 8):
            await self.candle(minute, high="100600" if minute == 7 else "100100", volume=0)
        for minute in range(8, 20):
            await self.candle(minute, volume=0)
        self.engine.ask = D("99800")
        self.exchange.pin = D("99800")
        with self.assertLogs("scalper.engine", "INFO") as logs:
            await self.engine.check_exit()
        self.assertIn("전량 익절", self.alerts[-1])
        self.assertIn("고점 대비 평단 0.60% 불리 · +10% ROE", self.alerts[-1])
        self.assertIn('"observed_roe": "20.000"', "\n".join(logs.output))

    async def test_new_range_resets_on_add_and_closes_entire_size_at_ten_roe(self):
        await self.candle(high="100800")
        self.assertTrue(self.engine.range_gap())
        await self.candle(1)
        self.assertFalse(self.engine.range_gap())
        self.assertEqual(self.engine.trade.range_high, "100100")
        partial = self.engine.orders["profit"]
        await self.candle(2, high="100600", volume=0)
        self.assertEqual(self.exchange.orders[partial.id]["status"], "CANCELED")
        self.assertNotIn("profit", self.engine.orders)
        self.engine.ask = self.exchange.pin = D(99900)
        self.assertTrue(await self.engine.check_exit())
        self.assertEqual(self.exchange.market_calls[-1], ("BUY", D(".012"), True))
        self.assertIn("전량 익절", self.alerts[-1])

    async def test_restart_recovers_range_and_cancels_legacy_partial_order(self):
        await self.candle()
        await self.candle(1)
        state = self.store.load("engine")
        for name in ("range_high", "range_low", "range_through"):
            del state["trade"][name]
        self.store.save("engine", state)
        partial = self.engine.orders["profit"]
        anchor = self.minute + 60_000
        self.exchange.candles = AsyncMock(return_value=[
            Candle(anchor + minute * 60_000, D(100000), D(100600 if minute == 6 else 100100),
                   D(99900), D(100000), D(0))
            for minute in range(7)
        ])
        restarted = Engine(self.exchange, self.store, self.alerts.append)
        restarted.user_online = restarted.validated = True
        await restarted.reconcile()
        self.exchange.candles.assert_awaited_once_with(anchor)
        self.assertTrue(restarted.range_gap())
        self.assertEqual(self.exchange.orders[partial.id]["status"], "CANCELED")
        self.assertEqual(restarted.trade.range_high, "100600")

    async def test_full_exit_uses_residual_when_partial_fills_during_cancel(self):
        await self.candle()
        await self.candle(1)
        order = self.engine.orders["profit"]
        cancel = self.exchange.cancel

        async def cancel_with_race(target):
            if target.id == order.id:
                self.exchange.fill(order, D(".006"), D("-.006"), D(99900))
                return self.exchange.orders[order.id]
            return await cancel(target)

        self.exchange.cancel = cancel_with_race
        self.engine.ask = self.exchange.pin = D(99900)
        await self.candle(2, high="100600", volume=0)
        await self.engine.reconcile()
        self.assertEqual(self.exchange.market_calls[-1], ("BUY", D(".006"), True))
        self.assertEqual(len(self.exchange.market_calls), 3)
        self.assertEqual(self.exchange.pos, Position())

    async def test_long_uses_running_low_to_close_at_ten_roe(self):
        await self.feed_candle(
            Candle(self.minute, D("100200"), D("100300"), D("99400"), D(100000), D(2000))
        )
        self.engine.bid = self.exchange.pin = D(100100)
        await self.engine.reconcile()
        self.assertEqual(self.exchange.market_calls[-1], ("SELL", D(".006"), True))
        self.assertIn("저점 대비 평단 0.60% 불리", self.alerts[-1])

    async def test_fill_candle_anchor_uses_exchange_update_time(self):
        submit = self.exchange.submit_market

        async def fills_in_next_candle(*args):
            result = await submit(*args)
            result["updateTime"] = self.minute + 60_000
            return result

        self.exchange.submit_market = fills_in_next_candle
        await self.candle(high="100800")
        self.assertEqual(self.engine.trade.anchor, self.minute + 60_000)
        self.assertEqual(self.engine.trade.range_high, "0")

    async def test_volume_add_uses_market_minimum_when_funded(self):
        entry, ask = D("51201.8"), D("51416.9")
        self.exchange.balance = AsyncMock(return_value=(D(100), D(100)))
        self.exchange.pin = self.engine.bid = self.engine.ask = entry
        await self.engine.handle_candle(
            Candle(self.minute, D(51000), entry, D(51000), entry, D(2010)),
            int(time.time() * 1000),
        )
        self.assertEqual(self.engine.position.qty, D("-.001"))

        self.engine.bid, self.engine.ask = ask - D(".1"), ask
        candle = Candle(self.minute + 60_000, entry, ask, entry, ask, D(2007))
        self.exchange.balance.return_value = D(100), D(".513")
        with self.assertLogs("scalper.engine", "INFO") as logs:
            await self.engine.handle_candle(candle, int(time.time() * 1000))
        self.assertIn('"reason": "insufficient_margin"', "\n".join(logs.output))
        self.assertEqual(len(self.exchange.market_calls), 1)

        self.exchange.balance.return_value = D(100), D(1)
        await self.engine.handle_candle(candle, int(time.time() * 1000))
        self.assertEqual(self.exchange.market_calls[-1], ("SELL", D(".001"), False))
        self.assertEqual(self.engine.position.qty, D("-.002"))
        self.assertEqual(self.engine.trade.adds, 1)

    async def test_volume_add_skips_when_market_minimum_would_exceed_cap(self):
        await self.engine.handle_command("/set weights 0.6 0.7 0.65")
        await self.candle()
        self.engine.ask = D("100500")
        with self.assertLogs("scalper.engine", "INFO") as logs:
            await self.candle(1)
        self.assertIn('"reason": "margin_cap"', "\n".join(logs.output))
        self.assertEqual(len(self.exchange.market_calls), 1)

    async def test_binance_signal_uses_only_the_bitget_quote_and_range(self):
        candle = Candle(self.minute, D(49000), D(55000), D(48800), D(50000), D(2000))
        self.engine.book_at = float("-inf")
        with self.assertLogs("scalper.engine", "INFO") as logs:
            await self.engine.handle_candle(candle, int(time.time() * 1000))
        self.assertIn('"reason": "stale_execution_quote"', "\n".join(logs.output))
        self.assertEqual(self.exchange.market_calls, [])

        self.engine.book_at = time.monotonic()
        await self.engine.handle_candle(candle, int(time.time() * 1000))
        self.assertEqual(self.exchange.market_calls, [("SELL", D(".006"), False)])
        self.assertEqual(self.engine.trade.range_high, "0")
        self.engine.handle_range_candle(Candle(self.minute, D(100000), D(100600), D(99800),
                                               D(100200), D(1)))
        self.assertEqual(self.engine.trade.range_high, "100600")
        self.assertTrue(self.engine.range_gap())

    async def test_loss_roe_triggers_without_volume_and_uses_same_candle_limit(self):
        await self.candle()
        await self.engine.on_signal_connection(False)
        minute = self.minute + 60_000
        with patch("scalper.engine.time.time", return_value=minute / 1000):
            await self.engine.on_book(D(100898), D(100899), minute)
        await self.engine.check_position()
        self.assertEqual(len(self.exchange.market_calls), 1)

        with patch("scalper.engine.time.time", return_value=minute / 1000):
            await self.engine.on_book(D(100898), D(100900), minute)
        await self.engine.check_position()
        self.assertEqual(self.exchange.market_calls[-1], ("SELL", D(".005"), False))
        self.assertIn("손실 ROE −90.0% · 물타기 기준 −90%", self.alerts[-1])
        self.assertEqual(self.engine.consumed, minute)
        await self.engine.check_position()
        await self.engine.on_signal_connection(True)
        await self.candle(1)
        self.assertEqual(len(self.exchange.market_calls), 2)

    async def test_loss_roe_uses_existing_mode_and_max_add_limit(self):
        await self.candle()
        event_at = self.minute + 60_000
        with patch("scalper.engine.time.time", return_value=event_at / 1000):
            await self.engine.on_book(D(100899), D(100900), event_at)
        self.engine.mode = "entry_only"
        await self.engine.check_position()
        self.engine.mode = "auto"
        self.engine.trade.adds = 4
        await self.engine.check_position()
        self.assertEqual(len(self.exchange.market_calls), 1)

    async def test_loss_roe_does_not_retry_minimum_quantity_on_each_book_update(self):
        await self.candle()

        def reject_minimum_quantity(margin, price):
            raise ValueError("minimum quantity")

        self.exchange.opening_quantity = reject_minimum_quantity
        event_at = self.minute + 60_000
        with patch("scalper.engine.time.time", return_value=event_at / 1000):
            await self.engine.on_book(D(100899), D(100900), event_at)
        with self.assertRaisesRegex(ValueError, "minimum quantity"):
            await self.engine.check_position()
        await self.engine.check_position()
        self.assertEqual(len(self.exchange.market_calls), 1)

    async def test_eligible_signal_with_no_margin_logs_skip_only(self):
        self.exchange.balance = AsyncMock(return_value=(D(1000), D(0)))
        with self.assertLogs("scalper.engine", "INFO") as logs:
            await self.candle()
            await self.candle()
        self.assertEqual(len(self.alerts), 1)
        self.assertEqual(len(self.exchange.market_calls), 0)
        self.assertEqual(sum('"reason": "insufficient_margin"' in line for line in logs.output), 1)

    async def test_market_already_past_stop_places_equivalent_resting_limit(self):
        submit = self.exchange.submit_working

        async def crossed(order):
            if order.kind == "stop_limit":
                raise ExchangeError(400, "stop_crossed", "Already triggered", trigger_crossed=True)
            return await submit(order)

        self.exchange.submit_working = crossed
        await self.max_position()
        stop = self.engine.orders["stop"]
        self.assertFalse(stop.algo)
        self.assertEqual(stop.kind, "stop_triggered_limit")
        self.assertEqual(stop.price, D("101000"))
        self.assertEqual(stop.qty, D(".08"))
        await self.engine.reconcile()
        self.assertEqual(self.engine.orders["stop"].id, stop.id)
        self.exchange.fill(stop, stop.qty, D(0), stop.price, "-80")
        await self.engine.reconcile()
        self.assertIsNone(self.engine.trade)
        self.assertFalse(self.engine.orders)
        self.assertEqual(len(self.exchange.market_calls), 5)

    async def test_manual_close_cancels_linked_orders_without_reentry(self):
        await self.max_position()
        self.exchange.pos = Position()
        await self.engine.reconcile()
        self.assertIsNone(self.engine.trade)
        self.assertFalse(self.engine.orders)
        self.assertEqual(len(self.exchange.market_calls), 5)

    async def test_uncertain_market_resolved_without_second_submission(self):
        oid = "sc_pending"
        self.engine.pending = {"id": oid, "before": "0", "side": "SELL", "kind": "entry",
                               "candle": self.minute, "entry": "0", "created": time.time()}
        self.exchange.lookup = AsyncMock(return_value=None)
        self.assertFalse(await self.engine.resolve_market())
        self.assertEqual(len(self.exchange.market_calls), 0)
        self.assertIsNotNone(self.engine.pending)


class RecoveryPriceTests(unittest.TestCase):
    def test_partial_exit_recovers_net_loss_both_directions(self):
        for direction in [-1, 1]:
            entry, qty, loss, fee = D(100000), D(".07"), D(100), D(".0005")
            target = recovery_price(entry, direction, qty, loss, entry * qty * fee, fee, D(0))
            net = direction * qty * (target - entry) - (target + entry) * qty * fee
            self.assertAlmostEqual(net, loss, places=12)


class ServiceTests(unittest.IsolatedAsyncioTestCase):
    def test_imports_binance_settings_and_mode_into_a_separate_bitget_database(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = Store(root / "state-live.sqlite3")
            original = {"settings": {"first_roe": "45"}, "mode": "entry_only",
                        "trade": {"direction": 1}, "pending": {"id": "binance-order"}}
            source.save("engine", original)
            target = Store(root / "state-bitget-live.sqlite3")
            self.addCleanup(source.db.close)
            self.addCleanup(target.db.close)
            env = SimpleNamespace(state_path=root / "state-bitget-live.sqlite3", mode="live")
            import_binance_settings(env, target)
            self.assertEqual(target.load("engine"), {"settings": {"first_roe": "45"}, "mode": "entry_only"})
            self.assertEqual(source.load("engine"), original)

            target.save("engine", {"settings": {"first_roe": "50"}})
            import_binance_settings(env, target)
            self.assertEqual(target.load("engine"), {"settings": {"first_roe": "50"}})

    async def test_systemd_notification_waits_for_feeds(self):
        engine = type("EngineState", (), {"ready": False, "signal_received": True,
                                          "fresh_quote": lambda self: True})()
        with patch.dict(os.environ, {"NOTIFY_SOCKET": "@notify"}):
            with patch("scalper.__main__.socket.socket") as client:
                task = asyncio.create_task(notify_when_ready(engine))
                await asyncio.sleep(0)
                client.assert_not_called()
                engine.ready = True
                await asyncio.wait_for(task, 2)
                client.return_value.__enter__.return_value.sendto.assert_called_once_with(
                    b"READY=1", "\0notify"
                )

    def test_service_refuses_unexpected_venue_before_connecting(self):
        dummy = {"BITGET_ENV": "live", "BITGET_API_KEY": "unused",
                 "BITGET_API_SECRET": "unused", "BITGET_API_PASSPHRASE": "unused",
                 "TELEGRAM_BOT_TOKEN": "unused",
                 "TELEGRAM_USER_ID": "1"}
        with patch.dict(os.environ, dummy, clear=True):
            for flag in ("--check-env", "--require-env"):
                with patch("sys.argv", ["scalper", flag, "testnet"]):
                    with self.assertRaisesRegex(SystemExit, "환경 불일치"):
                        main()


class HybridStopTests(EngineFixture):
    def setUp(self):
        super().setUp()
        # Keep the original 0.3% scenario for the percentage-mode regression suite.
        self.engine.settings = Settings(entry_mode="pct")

    async def full_short(self):
        for i in range(6):
            await self.candle(i)
            self.assertEqual(self.exchange.pos.size, D(".003") * 2 ** i)
            self.assertEqual("stop" in self.engine.orders, i == 5)
        stop = self.engine.orders["stop"]
        self.assertEqual(stop.qty, D(".096"))
        self.assertEqual(stop.price, D(101000))
        self.assertEqual(stop.kind, "stop_limit")
        self.assertIn("5/5회 체결", self.alerts[-1])
        return stop

    async def tick(self, price):
        await self.engine.on_book(D(price), D(price), int(time.time() * 1000))
        await self.engine.check_position()

    async def test_five_doublings_then_market_at_exact_boundary(self):
        await self.full_short()
        await self.candle(6)
        await self.tick("101049.9")
        self.assertEqual(len(self.exchange.market_calls), 6)
        await self.tick(101050)
        self.assertEqual(self.exchange.market_calls[-1], ("BUY", D(".096"), True))
        self.assertIn("시장가 손절 체결", self.alerts[-1])
        self.assertIn("−105% ROE", self.alerts[-1])
        await self.engine.reconcile()
        self.assertIsNone(self.engine.trade)
        self.assertFalse(self.engine.orders)
        self.assertEqual(len(self.exchange.market_calls), 7)

    async def test_same_roe_is_an_add_before_limit(self):
        await self.candle()
        await self.tick("101049.9")
        self.assertEqual(self.engine.trade.adds, 0)
        await self.tick(101050)
        self.assertEqual(self.engine.trade.adds, 1)
        self.assertFalse(self.exchange.market_calls[-1][2])
        self.assertFalse(self.engine.trade.market_stop)
        self.assertNotIn("stop", self.engine.orders)

    async def test_limit_first_no_second_close(self):
        stop = await self.full_short()
        self.exchange.fill(stop, stop.qty, D(0), stop.price, "-96")
        await self.tick(101055)
        await self.engine.reconcile()
        self.assertEqual(len(self.exchange.market_calls), 6)
        self.assertIsNone(self.engine.trade)
        self.assertIn("지정가 손절 체결", self.alerts[-1])
        self.assertIn("−100% ROE", self.alerts[-1])

    async def test_limit_partial_and_reduce_only_remainder(self):
        stop = await self.full_short()
        self.exchange.fill(stop, D(".045"), D("-.051"), stop.price, "-45")
        self.exchange.orders[stop.id + "_child"]["status"] = "PARTIALLY_FILLED"
        await self.tick(101050)
        await self.engine.reconcile()
        self.assertEqual(self.exchange.market_calls[-1], ("BUY", D(".051"), True))
        self.assertIsNone(self.engine.trade)
        self.assertFalse(self.engine.orders)
        self.assertEqual(sum("지정가 손절 부분 체결" in a for a in self.alerts), 1)
        self.assertEqual(sum("시장가 손절 체결" in a for a in self.alerts), 1)
        self.assertIn("0.045 BTC", self.alerts[-1])

    async def test_crossed_plan_resting_limit_also_has_fallback(self):
        submit = self.exchange.submit_working

        async def crossed(order):
            if order.kind == "stop_limit":
                raise ExchangeError(400, "stop_crossed", "trigger crossed", trigger_crossed=True)
            return await submit(order)

        self.exchange.submit_working = crossed
        for i in range(6):
            await self.candle(i)
        self.assertEqual(self.engine.orders["stop"].kind, "stop_triggered_limit")
        await self.tick(101060)
        await self.engine.reconcile()
        self.assertIsNone(self.engine.trade)
        self.assertIn("시장가 손절 체결", self.alerts[-1])

    async def test_lost_ack_persists_and_no_duplicate_after_restart(self):
        await self.full_short()
        submit = self.exchange.submit_market

        async def lost(*args):
            await submit(*args)
            raise asyncio.TimeoutError()

        self.exchange.submit_market = lost
        with self.assertRaises(asyncio.TimeoutError):
            await self.tick(101061)
        await self.tick(101071)
        restarted = Engine(self.exchange, self.store, self.alerts.append)
        restarted.validated = restarted.user_online = True
        self.assertIsNotNone(restarted.pending)
        await restarted.reconcile()
        self.assertIsNone(restarted.pending)
        self.assertIsNone(restarted.trade)
        self.assertEqual(len(self.exchange.market_calls), 7)
        self.assertEqual(sum("시장가 손절" in a for a in self.alerts), 1)

    async def test_market_rejected_is_not_a_fill_retry_after_rebound(self):
        await self.full_short()
        original = self.exchange.submit_market
        self.exchange.submit_market = AsyncMock(side_effect=ExchangeError(400, "rejected", "reject"))
        with self.assertRaises(ExchangeError):
            await self.tick(101060)
        self.assertNotIn("손절", self.alerts[-1])
        self.assertIsNone(self.engine.pending)
        self.exchange.submit_market = original
        restarted = Engine(self.exchange, self.store, self.alerts.append)
        restarted.validated = restarted.user_online = True
        await restarted.on_book(D(100000), D(100001), int(time.time() * 1000))
        await restarted.reconcile()
        await restarted.reconcile()
        self.assertIsNone(restarted.trade)
        self.assertIn("시장가 손절 체결", self.alerts[-1])

    async def test_competing_fills_between_position_read_and_market_ack(self):
        stop = await self.full_short()
        submit = self.exchange.submit_market

        async def race(oid, side, qty, reduce):
            self.exchange.fill(stop, D(".046"), D("-.05"), stop.price, "-46")
            self.exchange.orders[stop.id + "_child"]["status"] = "CANCELED"
            return await submit(oid, side, D(".05"), reduce)

        self.exchange.submit_market = race
        await self.tick(101050)
        await self.engine.reconcile()
        self.assertIsNone(self.engine.pending)
        self.assertIsNone(self.engine.trade)
        self.assertIn("지정가 손절", self.alerts[-1])
        self.assertIn("시장가 손절", self.alerts[-2])
        self.assertEqual(len(self.exchange.market_calls), 7)

    async def test_limit_wins_after_market_request_without_ack(self):
        stop = await self.full_short()

        async def race(*args):
            self.exchange.fill(stop, stop.qty, D(0), stop.price, "-96")
            raise asyncio.TimeoutError()

        self.exchange.submit_market = AsyncMock(side_effect=race)
        with self.assertRaises(asyncio.TimeoutError):
            await self.tick(101050)
        await self.engine.reconcile()
        self.assertIsNone(self.engine.trade)
        self.assertIsNone(self.engine.pending)
        self.assertIn("지정가 손절", self.alerts[-1])
        self.assertFalse(any("시장가 손절" in a for a in self.alerts))

    async def test_uncertain_order_waits_for_open_order_and_position_check(self):
        await self.full_short()
        submit = self.exchange.submit_market
        self.exchange.submit_market = AsyncMock(side_effect=asyncio.TimeoutError())
        with self.assertRaises(asyncio.TimeoutError):
            await self.tick(101050)
        self.exchange.submit_market = submit
        self.engine.pending["created"] -= 31
        self.exchange.open_bot_orders = AsyncMock(side_effect=[{self.engine.pending["id"]}, set()])
        await self.engine.reconcile()
        self.assertEqual(len(self.exchange.market_calls), 6)
        await self.engine.reconcile()
        await self.engine.reconcile()
        self.assertEqual(len(self.exchange.market_calls), 7)
        self.assertIsNone(self.engine.trade)

    async def test_fifth_fill_beyond_both_stops_closes_without_waiting_for_plan(self):
        for i in range(5):
            await self.candle(i)
        await self.feed_candle(Candle(self.minute * 6, D(99900), D(100100), D(99800), D(100000), D(2000)))
        self.engine.bid = self.engine.ask = D(101100)
        self.exchange.lookup = AsyncMock(side_effect=AssertionError("no blocking plan lookup"))
        await self.engine.reconcile()
        self.assertEqual(self.exchange.market_calls[-1], ("BUY", D(".096"), True))
        self.assertIn("시장가 손절 체결", self.alerts[-1])

    async def test_partial_market_only_retries_outstanding_quantity(self):
        await self.full_short()
        submit = self.exchange.submit_market

        async def partial(oid, side, qty, reduce):
            report = await submit(oid, side, D(".04"), reduce)
            report["status"] = "CANCELED"
            return report

        self.exchange.submit_market = partial
        await self.tick(101050)
        self.assertIn("시장가 손절 부분 체결", self.alerts[-1])
        self.exchange.submit_market = submit
        await self.tick(100900)
        self.assertEqual(self.exchange.market_calls[-1], ("BUY", D(".056"), True))
        await self.engine.reconcile()
        self.assertIsNone(self.engine.trade)

    async def test_zero_add_long_and_transient_breach(self):
        await self.engine.handle_command("/set max_adds 0")
        await self.feed_candle(Candle(self.minute, D(100100), D(100200), D(99900), D(100000), D(2000)))
        await self.engine.reconcile()
        self.assertEqual(self.engine.orders["stop"].price, D(99000))
        await self.tick("98950.1")
        self.assertEqual(len(self.exchange.market_calls), 1)
        now = int(time.time() * 1000)
        await self.engine.on_book(D(98950), D(98951), now)
        await self.engine.on_book(D(99000), D(99001), now)
        await self.engine.check_position()
        self.assertEqual(self.exchange.market_calls[-1], ("SELL", D(".003"), True))

    async def test_settings_command_is_scoped_and_persistent(self):
        await self.candle()
        for raw in ("-1", "2.5", "11", "NaN", "on"):
            with self.assertRaises(ValueError):
                await self.engine.handle_command("/set max_adds " + raw)
        with self.assertRaises(ValueError):
            await self.engine.handle_command("/set market_stop_roe -100")
        await self.engine.handle_command("/set max_adds 3")
        restored = Engine(self.exchange, self.store, self.alerts.append)
        self.assertEqual(restored.config.max_adds, 5)
        self.assertEqual(restored.settings.max_adds, 3)
        self.assertEqual(restored.settings.margin_cap_pct, D("2.4"))
        status = await restored.handle_command("/settings")
        self.assertIn("5회 → 3회 · 다음 타점부터", status)
        self.assertIn("잔량 시장가 −105%", status)

    async def test_live_upgrade_migrates_only_next_cycle_once(self):
        legacy = Settings.restore({"first_roe": "45", "rotation_roe": "13", "max_margin_pct": "10",
                                   "add_loss_roe": "-80"}, active=True)
        self.engine.settings = legacy
        await self.candle()
        saved = self.store.load("engine")
        for cfg in (saved["settings"], saved["trade"]["settings"]):
            del cfg["max_adds"], cfg["market_stop_roe"], cfg["entry_mode"], cfg["entry_usdt"]
        self.store.save("engine", saved)
        restored = Engine(self.exchange, self.store, self.alerts.append)
        self.assertEqual(restored.config, legacy)
        self.assertEqual(restored.settings, Settings(first_roe=D(45), rotation_roe=D(13)))
        await restored.handle_command("/set entry_pct 0.25")
        self.assertEqual(Engine(self.exchange, self.store, self.alerts.append).settings.entry_pct, D(".25"))
