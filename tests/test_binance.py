import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from scalper.binance import Binance
from scalper.strategy import D


class BinanceLeverageTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.binance = Binance(None, SimpleNamespace(key="public", secret="private", mode="testnet"))
        self.binance.sync_clock = AsyncMock()
        self.responses = {
            ("GET", "/fapi/v1/exchangeInfo"): {"symbols": [{"symbol": "BTCUSDT", "filters": [
                {"filterType": "PRICE_FILTER", "tickSize": ".1"},
                {"filterType": "LOT_SIZE", "stepSize": ".001", "minQty": ".001"},
                {"filterType": "MARKET_LOT_SIZE", "stepSize": ".001",
                 "minQty": ".001", "maxQty": "120"},
                {"filterType": "MIN_NOTIONAL", "notional": "50"},
            ]}]},
            ("GET", "/fapi/v1/positionSide/dual"): {"dualSidePosition": False},
            ("GET", "/fapi/v1/symbolConfig"): [
                {"symbol": "BTCUSDT", "leverage": 14, "marginType": "CROSSED",
                 "maxNotionalValue": "1000000"},
            ],
            ("GET", "/fapi/v1/commissionRate"): {"takerCommissionRate": ".0005"},
            ("GET", "/fapi/v3/positionRisk"): [],
            ("GET", "/fapi/v1/openOrders"): [],
            ("GET", "/fapi/v1/openAlgoOrders"): [],
            ("GET", "/fapi/v1/leverageBracket"): {
                "symbol": "BTCUSDT", "brackets": [{"initialLeverage": 125}],
            },
            ("POST", "/fapi/v1/leverage"): {
                "symbol": "BTCUSDT", "leverage": 100, "maxNotionalValue": "50000",
            },
        }

        async def respond(verb, path, **kwargs):
            return self.responses[(verb, path)]

        self.binance.req = AsyncMock(side_effect=respond)

    def assert_no_exchange_writes(self):
        self.assertTrue(all(call.args[0] == "GET" for call in self.binance.req.await_args_list))

    async def test_preflight_leaves_current_leverage_untouched(self):
        self.assertEqual(await self.binance.initialize(), D(14))
        self.assert_no_exchange_writes()

    async def test_start_configures_leverage_and_uses_new_notional_cap(self):
        self.assertEqual(await self.binance.initialize(configure_leverage=True), D(100))
        self.binance.req.assert_any_await("POST", "/fapi/v1/leverage", signed=True,
                                          symbol="BTCUSDT", leverage=100)
        self.assertEqual(self.binance.max_notional, D(50000))

    async def test_start_leaves_already_configured_leverage_untouched(self):
        self.responses[("GET", "/fapi/v1/symbolConfig")][0]["leverage"] = 100
        self.assertEqual(await self.binance.initialize(configure_leverage=True), D(100))
        self.assert_no_exchange_writes()

    async def test_start_requires_no_existing_position_or_orders_to_change_leverage(self):
        position = {"positionSide": "BOTH", "positionAmt": ".001", "entryPrice": "52000",
                    "liquidationPrice": "13000"}
        for endpoint, existing in [
            ("/fapi/v3/positionRisk", [position]),
            ("/fapi/v1/openOrders", [{"clientOrderId": "manual"}]),
            ("/fapi/v1/openAlgoOrders", [{"clientAlgoId": "manual"}]),
        ]:
            with self.subTest(endpoint=endpoint):
                self.responses[("GET", endpoint)] = existing
                with self.assertRaisesRegex(ValueError, "미체결 주문"):
                    await self.binance.initialize(configure_leverage=True)
                self.assert_no_exchange_writes()
                self.responses[("GET", endpoint)] = []

    async def test_preflight_reports_account_leverage_cap(self):
        self.responses[("GET", "/fapi/v1/leverageBracket")] = [
            {"symbol": "BTCUSDT", "brackets": [{"initialLeverage": 50}]},
        ]
        with self.assertRaisesRegex(ValueError, "최대 레버리지는 50배"):
            await self.binance.initialize()
        self.assert_no_exchange_writes()

    async def test_candle_backfill_pages_through_current_minute(self):
        start = 60_000
        end = start + 1000 * 60_000
        sample = ["100000", "100500", "99900", "100100", "1"]
        self.binance.req = AsyncMock(side_effect=[[[start, *sample]], [[end, *sample]]])
        with patch("scalper.binance.time.time", return_value=end / 1000):
            candles = await self.binance.candles(start)
        self.assertEqual([candle.start for candle in candles], [start, end])
        self.assertEqual(
            [(call.kwargs["startTime"], call.kwargs["endTime"])
             for call in self.binance.req.await_args_list],
            [(start, end - 1), (end, end)],
        )
