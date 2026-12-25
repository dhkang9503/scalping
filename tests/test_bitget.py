import base64
import hashlib
import hmac
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from scalper.bitget import ACCOUNT, MARKET, MIX, Bitget
from scalper.engine import WorkingOrder
from scalper.exchange import ExchangeError
from scalper.strategy import D, Position


class BitgetTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.env = SimpleNamespace(key="key", secret="secret", passphrase="phrase", mode="testnet")
        self.bitget = Bitget(MagicMock(), self.env)

    async def test_signed_rest_uses_same_serialized_body_and_demo_header(self):
        response = self.bitget.session.request.return_value.__aenter__.return_value
        response.status = 200
        response.text = AsyncMock(return_value=json.dumps({"code": "00000", "data": {"orderId": "42"}}))
        path = MIX + "/order/place-order"
        with patch("scalper.bitget.time.time", return_value=123):
            await self.bitget.req("POST", path, **ACCOUNT, size="0.001")
        call = self.bitget.session.request.call_args
        body, headers = call.kwargs["data"], call.kwargs["headers"]
        expected = base64.b64encode(
            hmac.new(b"secret", ("123000POST" + path + body).encode(), hashlib.sha256).digest()
        ).decode()
        self.assertEqual(headers["ACCESS-SIGN"], expected)
        self.assertEqual(headers["ACCESS-PASSPHRASE"], "phrase")
        self.assertEqual(headers["paptrading"], "1")
        self.assertEqual(json.loads(body), {**ACCOUNT, "size": "0.001"})

    async def test_market_order_ack_never_counts_as_a_fill(self):
        self.bitget.req = AsyncMock(return_value={"clientOid": "sc_exit", "orderId": None})
        reply = await self.bitget.submit_market("sc_exit", "BUY", D(".001"), True)
        self.assertEqual(reply, {"status": "NEW", "orderId": None})
        self.bitget.req.assert_awaited_once_with(
            "POST", MIX + "/order/place-order", **ACCOUNT, marginMode="crossed",
            clientOid="sc_exit", side="buy", size="0.001", reduceOnly="YES", orderType="market",
        )

    async def test_stop_and_recovery_use_native_plan_types_and_trigger_prices(self):
        self.bitget.req = AsyncMock(return_value={"orderId": "123"})
        self.bitget.stop_crossed = AsyncMock(return_value=False)
        stop = WorkingOrder("sc_stop", "stop_limit", "BUY", D(".002"), D("51500"), "stop")
        await self.bitget.submit_working(stop)
        self.bitget.req.assert_awaited_once_with(
            "POST", MIX + "/order/place-tpsl-order", **ACCOUNT, clientOid="sc_stop",
            planType="loss_plan", holdSide="sell", size="0.002", triggerPrice="51500",
            triggerType="mark_price", executePrice="51500",
        )
        recovery = WorkingOrder("sc_tp", "recovery", "BUY", D(".001"), D("50100"), "profit")
        await self.bitget.submit_working(recovery)
        self.assertEqual(self.bitget.req.call_args.kwargs["triggerType"], "fill_price")
        self.assertEqual(self.bitget.req.call_args.kwargs["executePrice"], "0")

    async def test_cancel_uses_native_plan_type_for_working_order(self):
        for kind, role, plan_type in (("stop_limit", "stop", "loss_plan"),
                                      ("stop_market", "stop", "loss_plan"),
                                      ("recovery", "profit", "profit_plan")):
            with self.subTest(kind=kind):
                reply = {"successList": [{"clientOid": "sc_plan"}], "failureList": []}
                self.bitget.req = AsyncMock(return_value=reply)
                order = WorkingOrder("sc_plan", kind, "SELL", D(".002"), D("43100"), role)
                self.assertEqual(await self.bitget.cancel(order), reply)
                self.bitget.req.assert_awaited_once_with(
                    "POST", MIX + "/order/cancel-plan-order", **ACCOUNT,
                    planType=plan_type, orderIdList=[{"clientOid": "sc_plan"}],
                )

    async def test_cancel_plan_reports_order_level_failure(self):
        self.bitget.req = AsyncMock(return_value={
            "successList": [],
            "failureList": [{"clientOid": "sc_stop", "errorMsg": "order cannot be cancelled"}],
        })
        stop = WorkingOrder("sc_stop", "stop_limit", "SELL", D(".002"), D("42000"), "stop")
        with self.assertLogs("scalper.bitget", "WARNING") as logs:
            self.assertIsNone(await self.bitget.cancel(stop))
        self.assertIn("order cannot be cancelled", logs.output[0])

    async def test_triggered_stop_requires_child_status_and_child_cancel_by_exchange_id(self):
        self.bitget.req = AsyncMock(side_effect=[
            {"entrustedList": []},
            {"entrustedList": [{"clientOid": "sc_stop", "planStatus": "executed", "executeOrderId": "child"}]},
            {"state": "partially_filled", "orderId": "child", "baseVolume": ".001",
             "priceAvg": "51500", "uTime": "1796373360000"},
            {"orderId": "child"},
        ])
        plan = await self.bitget.lookup("sc_stop", algo=True)
        self.assertEqual(plan, {"algoStatus": "TRIGGERED", "actualOrderId": "child"})
        child = await self.bitget.child(plan["actualOrderId"])
        self.assertEqual(child["status"], "PARTIALLY_FILLED")
        self.assertEqual(child["executedQty"], ".001")
        await self.bitget.cancel_child(plan["actualOrderId"])
        self.bitget.req.assert_awaited_with("POST", MIX + "/order/cancel-order", **ACCOUNT,
                                           orderId="child")

    async def test_missing_order_detail_waits_for_same_client_order_id(self):
        self.bitget.req = AsyncMock(side_effect=ExchangeError(400, "43001", "not found"))
        self.assertIsNone(await self.bitget.lookup("sc_pending"))
        self.bitget.req.assert_awaited_once_with("GET", MIX + "/order/detail", **MARKET,
                                                clientOid="sc_pending")

    async def test_position_and_fee_details_are_normalized_for_recovery(self):
        self.bitget.req = AsyncMock(side_effect=[
            [{"total": ".002", "holdSide": "short", "posMode": "one_way_mode",
              "marginMode": "crossed", "leverage": "100", "openPriceAvg": "51000",
              "liquidationPrice": "53000"}],
            {"fillList": [{"orderId": "child", "baseVolume": ".001", "quoteVolume": "51",
                           "profit": "-.25", "feeDetail": [{"feeCoin": "USDT", "totalFee": "-.03"}]}]},
        ])
        self.assertEqual(await self.bitget.position(), Position(D("-.002"), D(51000), D(53000)))
        fills = await self.bitget.trades("child")
        self.assertEqual(fills, [{"qty": ".001", "quoteQty": "51", "realizedPnl": "-.25",
                                  "commission": D(".03"), "commissionAsset": "USDT"}])

    async def test_contract_rules_and_leverage_are_fetched_and_apply_only_at_start(self):
        leverage = "20"
        spec = {**MARKET, "symbolType": "perpetual", "maxLever": "125", "priceEndStep": "5",
                "pricePlace": "2", "sizeMultiplier": ".0001", "minTradeNum": ".0001",
                "maxMarketOrderQty": "50", "minTradeUSDT": "5"}

        async def call(method, path, **params):
            nonlocal leverage
            if path.endswith("/time"):
                return {"serverTime": "1000000"}
            if path.endswith("/account/account"):
                return {"posMode": "one_way_mode", "marginMode": "crossed",
                        "crossedMarginLeverage": leverage}
            if path.endswith("/market/contracts"):
                return [spec]
            if path.endswith("/market/query-position-lever"):
                return [{"leverage": "125", "endUnit": "50000"}, {"leverage": "100", "endUnit": "200000"},
                        {"leverage": "75", "endUnit": "1000000"}]
            if path.endswith("/trade-rate"):
                return {"takerFeeRate": ".0006"}
            if path.endswith("/set-leverage") and method == "POST":
                leverage = params["leverage"]
                return {}
            raise AssertionError(path)

        self.bitget.req = AsyncMock(side_effect=call)
        self.bitget.position = AsyncMock(return_value=Position())
        self.bitget.open_orders = AsyncMock(return_value=([], []))
        self.assertEqual(await self.bitget.initialize(), D(20))
        self.assertEqual(leverage, "20")
        self.assertEqual(await self.bitget.initialize(configure_leverage=True), D(100))
        self.assertEqual(self.bitget.max_notional, D(200000))
        self.assertEqual(self.bitget.tick, D(".05"))
        self.assertEqual(self.bitget.minimum_opening_quantity(D(45000)), D(".0002"))
        self.assertEqual(self.bitget.opening_quantity(D("1.5"), D(45000)), D(".0033"))
        with self.assertRaises(ValueError):
            self.bitget.opening_quantity(D(".01"), D(45000))

    async def test_market_stream_dispatches_ticker_and_range_to_their_own_handlers(self):
        quote, candle, connection = AsyncMock(), AsyncMock(), AsyncMock()

        async def stream(channels, handle, on_connection):
            self.assertEqual(channels, ("ticker", "candle1m"))
            self.assertIs(on_connection, connection)
            await handle({"arg": {"channel": "ticker"},
                          "data": [{"bidPr": "49999", "askPr": "50000", "ts": "1796373180004"}]})
            await handle({"arg": {"channel": "candle1m"},
                          "data": [["1796373180000", "49910", "50010", "49900", "50000", "5"]]})

        self.bitget.stream = stream
        await self.bitget.stream_market(quote, candle, connection)
        quote.assert_awaited_once_with(D(49999), D(50000), 1796373180004)
        self.assertEqual(candle.await_args.args[0].high, D(50010))

    async def test_private_websocket_login_uses_seconds_and_accepts_numeric_ack(self):
        socket = SimpleNamespace(send_json=AsyncMock(),
                                 receive_json=AsyncMock(return_value={"event": "login", "code": 0}))
        self.bitget.clock_offset = 2000
        with patch("scalper.bitget.time.time", return_value=1796373180):
            await self.bitget.login(socket)
        timestamp = "1796373182"
        socket.send_json.assert_awaited_once_with({"op": "login", "args": [{
            "apiKey": "key", "passphrase": "phrase", "timestamp": timestamp,
            "sign": self.bitget.sign(timestamp + "GET/user/verify"),
        }]})
        self.assertEqual(self.bitget.channel("orders", private=True), {
            "instType": "USDT-FUTURES", "channel": "orders", "instId": "default",
        })

    async def test_range_backfill_orders_history_and_live_rows_by_minute(self):
        start = 1796373180000
        cutoff = start + 199 * 60_000
        def row(at):
            return [str(at), "50000", "50010", "49900", "49980", "100"]

        self.bitget.req = AsyncMock(side_effect=[
            [row(cutoff - 60_000), row(start)], [row(cutoff + 60_000), row(cutoff)],
        ])
        with patch("scalper.bitget.time.time", return_value=(cutoff + 60_500) / 1000):
            candles = await self.bitget.candles(start)
        self.assertEqual([c.start for c in candles], [start, cutoff - 60_000, cutoff, cutoff + 60_000])
        self.assertEqual([c.args[1] for c in self.bitget.req.await_args_list],
                         [MIX + "/market/history-candles", MIX + "/market/candles"])
