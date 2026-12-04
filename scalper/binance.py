import asyncio
import hashlib
import hmac
import json
import logging
import time
from urllib.parse import urlencode

import aiohttp

from .strategy import D, LEVERAGE, SYMBOL, Candle, Position, down, up


log = logging.getLogger(__name__)


class ExchangeError(Exception):
    def __init__(self, status, code, message):
        super().__init__(f"Binance HTTP {status}, code {code}: {message}")
        self.status = status
        self.code = code

    @property
    def uncertain(self):
        return self.status >= 500 or self.code in {-1000, -1001, -1006, -1007}


class Binance:
    def __init__(self, session, env):
        self.session = session
        self.key = env.key
        self.secret = env.secret.encode()
        self.live = env.mode == "live"
        self.http = "https://fapi.binance.com" if self.live else "https://demo-fapi.binance.com"
        self.ws = "wss://fstream.binance.com" if self.live else "wss://demo-fstream.binance.com"
        self.clock_offset = 0

    async def req(self, verb, path, *, signed=False, auth=False, **parameters):
        if signed:
            parameters["timestamp"] = int(time.time() * 1000) + self.clock_offset
            parameters["recvWindow"] = 5000
        query = urlencode(parameters)
        if signed:
            signature = hmac.new(self.secret, query.encode(), hashlib.sha256).hexdigest()
            query += f"&signature={signature}"
        headers = {"X-MBX-APIKEY": self.key} if signed or auth else {}
        target = self.http + path + (f"?{query}" if query else "")
        async with self.session.request(verb, target, headers=headers) as response:
            raw = await response.text()
            try:
                data = json.loads(raw)
            except ValueError:
                raise ExchangeError(response.status, 0, "Non-JSON response") from None
            if response.status >= 300 or (isinstance(data, dict) and data.get("code", 0) < 0):
                details = data if isinstance(data, dict) else {}
                raise ExchangeError(response.status, details.get("code", 0),
                                    details.get("msg", "Request failed"))
            return data

    async def sync_clock(self):
        before = time.time() * 1000
        clock = await self.req("GET", "/fapi/v1/time")
        self.clock_offset = round(clock["serverTime"] - (before + time.time() * 1000) / 2)

    async def initialize(self, *, configure_leverage=False):
        await self.sync_clock()
        info, mode, configs, fees = await asyncio.gather(
            self.req("GET", "/fapi/v1/exchangeInfo"),
            self.req("GET", "/fapi/v1/positionSide/dual", signed=True),
            self.req("GET", "/fapi/v1/symbolConfig", signed=True, symbol=SYMBOL),
            self.req("GET", "/fapi/v1/commissionRate", signed=True, symbol=SYMBOL),
        )
        config = next((row for row in configs if row["symbol"] == SYMBOL), None)
        if not config:
            raise ValueError("Binance BTCUSDT 계좌 설정을 조회할 수 없어")
        position_mode = "헤지" if mode["dualSidePosition"] else "원웨이"
        margin_type = config["marginType"]
        leverage = D(config["leverage"])
        if mode["dualSidePosition"] or margin_type != "CROSSED":
            raise ValueError(
                "Binance BTCUSDT는 원웨이 / 크로스가 필요해. "
                f"현재 설정: {position_mode} / {margin_type} / {leverage}배"
            )
        max_notional = D(config["maxNotionalValue"])
        if leverage != LEVERAGE:
            position, orders, bracket_info = await asyncio.gather(
                self.position(),
                self.open_orders(),
                self.req("GET", "/fapi/v1/leverageBracket", signed=True, symbol=SYMBOL),
            )
            if position.size or any(orders):
                raise ValueError(
                    f"BTCUSDT 포지션 또는 미체결 주문이 있어 {leverage}배에서 "
                    f"{LEVERAGE}배로 자동 변경할 수 없어"
                )
            rows = bracket_info if isinstance(bracket_info, list) else [bracket_info]
            brackets = next((row["brackets"] for row in rows if row["symbol"] == SYMBOL), [])
            maximum = max((D(row["initialLeverage"]) for row in brackets), default=D(0))
            if maximum < LEVERAGE:
                raise ValueError(f"BTCUSDT 계좌의 최대 레버리지는 {maximum}배야")
            if configure_leverage:
                result = await self.req("POST", "/fapi/v1/leverage", signed=True,
                                        symbol=SYMBOL, leverage=int(LEVERAGE))
                if result["symbol"] != SYMBOL or D(result["leverage"]) != LEVERAGE:
                    raise ValueError(f"Binance가 BTCUSDT {LEVERAGE}배 변경을 확인하지 않았어")
                log.info("BTCUSDT leverage updated: %sx -> %sx", leverage, LEVERAGE)
                leverage = LEVERAGE
                max_notional = D(result["maxNotionalValue"])
        filters = {item["filterType"]: item
                   for symbol in info["symbols"] if symbol["symbol"] == SYMBOL
                   for item in symbol["filters"]}
        self.tick = D(filters["PRICE_FILTER"]["tickSize"])
        self.step = D(filters["LOT_SIZE"]["stepSize"])
        self.market_step = D(filters["MARKET_LOT_SIZE"]["stepSize"]) or self.step
        self.market_min = D(filters["MARKET_LOT_SIZE"]["minQty"])
        self.market_max = D(filters["MARKET_LOT_SIZE"]["maxQty"])
        self.limit_min = D(filters["LOT_SIZE"]["minQty"])
        self.minimum_notional = D(filters["MIN_NOTIONAL"]["notional"])
        self.max_notional = max_notional
        self.taker = D(fees["takerCommissionRate"])
        return leverage

    async def balance(self):
        balances = await self.req("GET", "/fapi/v3/balance", signed=True)
        row = next(item for item in balances if item["asset"] == "USDT")
        return D(row["balance"]), D(row["availableBalance"])

    async def position(self):
        rows = await self.req("GET", "/fapi/v3/positionRisk", signed=True, symbol=SYMBOL)
        for row in rows:
            if row["positionSide"] == "BOTH" and D(row["positionAmt"]):
                return Position(D(row["positionAmt"]), D(row["entryPrice"]),
                                D(row["liquidationPrice"]))
        return Position()

    async def open_orders(self):
        return await asyncio.gather(
            self.req("GET", "/fapi/v1/openOrders", signed=True, symbol=SYMBOL),
            self.req("GET", "/fapi/v1/openAlgoOrders", signed=True, symbol=SYMBOL),
        )

    async def open_bot_orders(self):
        regular, conditional = await self.open_orders()
        return {row["clientOrderId"] for row in regular if row["clientOrderId"].startswith("sc_")} | {
            row["clientAlgoId"] for row in conditional if row["clientAlgoId"].startswith("sc_")
        }

    async def candles(self, start):
        end = int(time.time() * 1000) + self.clock_offset
        page_minutes = 1000
        candles = []
        while start <= end:
            page_end = min(end, start + page_minutes * 60_000 - 1)
            rows = await self.req("GET", "/fapi/v1/klines", symbol=SYMBOL, interval="1m",
                                  startTime=start, endTime=page_end, limit=page_minutes)
            candles.extend(Candle(row[0], *(D(row[i]) for i in (1, 2, 3, 4, 5)))
                           for row in rows)
            start = page_end + 1
        return candles

    def opening_quantity(self, margin, estimate):
        qty = down(margin * LEVERAGE / estimate, self.market_step)
        if (qty < self.market_min or qty > self.market_max
                or qty * estimate < self.minimum_notional):
            raise ValueError(f"계산 수량 {qty:f} BTC · 허용 {self.market_min:f}–{self.market_max:f} BTC · "
                             f"계산 명목가 {qty * estimate:f} / 최소 {self.minimum_notional:f} USDT")
        return qty

    def exit_price(self, direction, price):
        return up(price, self.tick) if direction == 1 else down(price, self.tick)

    async def submit_market(self, order_id, side, qty, reduce):
        return await self.req("POST", "/fapi/v1/order", signed=True, symbol=SYMBOL,
                              type="MARKET", side=side, quantity=format(qty, "f"),
                              reduceOnly=str(reduce).lower(), newOrderRespType="RESULT",
                              newClientOrderId=order_id)

    async def submit_working(self, order):
        fields = {"symbol": SYMBOL, "side": order.side, "reduceOnly": "true"}
        qty, price = format(order.qty, "f"), format(order.price, "f")
        if not order.algo:
            return await self.req("POST", "/fapi/v1/order", signed=True, **fields,
                                  type="LIMIT", timeInForce="GTC", quantity=qty,
                                  price=price, newClientOrderId=order.id)
        kind = {"stop_limit": "STOP", "stop_market": "STOP_MARKET",
                "recovery": "TAKE_PROFIT_MARKET"}[order.kind]
        fields.update(algoType="CONDITIONAL", type=kind, quantity=qty,
                      clientAlgoId=order.id, triggerPrice=price)
        fields["workingType"] = "CONTRACT_PRICE" if order.kind == "recovery" else "MARK_PRICE"
        if kind == "STOP":
            fields.update(price=price, timeInForce="GTC")
        return await self.req("POST", "/fapi/v1/algoOrder", signed=True, **fields)

    async def lookup(self, order_id, algo=False):
        try:
            if algo:
                return await self.req("GET", "/fapi/v1/algoOrder", signed=True,
                                      clientAlgoId=order_id)
            return await self.req("GET", "/fapi/v1/order", signed=True, symbol=SYMBOL,
                                  origClientOrderId=order_id)
        except ExchangeError as e:
            if e.code in {-2013, -2011}:
                return None
            raise

    async def cancel(self, order):
        try:
            if order.algo:
                return await self.req("DELETE", "/fapi/v1/algoOrder", signed=True,
                                      clientAlgoId=order.id)
            return await self.req("DELETE", "/fapi/v1/order", signed=True, symbol=SYMBOL,
                                  origClientOrderId=order.id)
        except ExchangeError as e:
            if e.code not in {-2011, -2013}:
                raise
            return None

    async def child(self, order_id):
        return await self.req("GET", "/fapi/v1/order", signed=True, symbol=SYMBOL, orderId=order_id)

    async def trades(self, order_id):
        return await self.req("GET", "/fapi/v1/userTrades", signed=True,
                              symbol=SYMBOL, orderId=order_id)

    async def listen_key(self):
        return (await self.req("POST", "/fapi/v1/listenKey", auth=True))["listenKey"]

    async def renew(self, socket):
        while True:
            await asyncio.sleep(25 * 60)
            try:
                await self.req("PUT", "/fapi/v1/listenKey", auth=True)
            except (aiohttp.ClientError, asyncio.TimeoutError, ExchangeError):
                await socket.close()
                raise

    async def read_socket(self, url, callback, *, private=False, connection=None):
        async with self.session.ws_connect(url, heartbeat=30) as socket:
            keepalive = asyncio.create_task(self.renew(socket)) if private else None
            try:
                if connection:
                    await connection(True)
                async for message in socket:
                    if message.type != aiohttp.WSMsgType.TEXT:
                        continue
                    data = json.loads(message.data)
                    event = data.get("data", data)
                    if event.get("e") == "listenKeyExpired":
                        break
                    await callback(event)
            finally:
                if connection:
                    await connection(False)
                if keepalive:
                    keepalive.cancel()
                    await asyncio.gather(keepalive, return_exceptions=True)

    async def stream(self, kind, callback, connection=None):
        routed = {"kline": "/market", "book": "/public", "user": "/private"}
        while True:
            try:
                base = self.ws + (routed[kind] if self.live else "")
                if kind == "user":
                    token = await self.listen_key()
                    suffix = f"/ws/{token}"
                else:
                    stream = "btcusdt@kline_1m" if kind == "kline" else "btcusdt@bookTicker"
                    suffix = f"/ws/{stream}"
                await self.read_socket(base + suffix, callback, private=kind == "user",
                                       connection=connection)
            except (aiohttp.ClientError, asyncio.TimeoutError, ExchangeError, ValueError) as e:
                log.warning("%s stream reconnect: %s", kind, type(e).__name__)
            await asyncio.sleep(2)
