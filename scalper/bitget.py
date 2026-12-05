import asyncio
import base64
import hashlib
import hmac
import json
import logging
import time
from urllib.parse import urlencode

import aiohttp

from .exchange import ExchangeError
from .strategy import Candle, D, LEVERAGE, SYMBOL, Position, down, up


log = logging.getLogger(__name__)
PRODUCT = "USDT-FUTURES"
MARKET = {"symbol": SYMBOL, "productType": PRODUCT}
ACCOUNT = {**MARKET, "marginCoin": "USDT"}
MIX = "/api/v2/mix"
ORDER_STATES = {
    "init": "NEW", "new": "NEW", "live": "NEW", "partially_filled": "PARTIALLY_FILLED",
    "filled": "FILLED", "canceled": "CANCELED", "cancelled": "CANCELED",
    "rejected": "REJECTED", "expired": "EXPIRED",
}
ORDER_NOT_FOUND = {"40109", "40768", "43001", "43025"}
TRIGGER_PRICE_REJECTED = {"43034", "43035"}
UNCERTAIN = {"40010", "40015", "40725", "45001"}


def order_report(row):
    status = ORDER_STATES.get(row["state"])
    if status is None:
        raise ValueError(f"확인되지 않은 Bitget 주문 상태: {row['state']}")
    return {
        "status": status,
        "executedQty": row.get("baseVolume") or "0",
        "avgPrice": row.get("priceAvg") or "0",
        "orderId": row.get("orderId"),
        "updateTime": row.get("uTime"),
    }


def candle_row(row):
    return Candle(int(row[0]), *(D(value) for value in row[1:6]))


class Bitget:
    def __init__(self, session, env):
        self.session = session
        self.key = env.key
        self.secret = env.secret.encode()
        self.passphrase = env.passphrase
        self.demo = env.mode == "testnet"
        self.ws_host = "wspap.bitget.com" if self.demo else "ws.bitget.com"
        self.clock_offset = 0

    def sign(self, message):
        return base64.b64encode(hmac.new(self.secret, message.encode(), hashlib.sha256).digest()).decode()

    async def req(self, method, path, *, signed=True, **params):
        target = path
        body = ""
        if method == "GET" and params:
            target += "?" + urlencode(params)
        elif method == "POST":
            body = json.dumps(params, separators=(",", ":"))
        headers = {"Content-Type": "application/json"}
        if signed:
            timestamp = str(int(time.time() * 1000) + self.clock_offset)
            headers.update({
                "ACCESS-KEY": self.key, "ACCESS-PASSPHRASE": self.passphrase,
                "ACCESS-TIMESTAMP": timestamp, "ACCESS-SIGN": self.sign(timestamp + method + target + body),
            })
            if self.demo:
                headers["paptrading"] = "1"
        async with self.session.request(method, "https://api.bitget.com" + target,
                                        headers=headers, data=body or None) as response:
            try:
                result = json.loads(await response.text())
            except ValueError:
                raise ExchangeError(response.status, None, "invalid response", uncertain=True) from None
            code = str(result.get("code"))
            if response.status >= 300 or code != "00000":
                raise ExchangeError(response.status, code, result.get("msg", "request rejected"),
                                    uncertain=code in UNCERTAIN or response.status == 429)
            return result["data"]

    async def account(self):
        return await self.req("GET", MIX + "/account/account", **ACCOUNT)

    async def sync_clock(self):
        start = time.time() * 1000
        clock = await self.req("GET", "/api/v2/public/time", signed=False)
        self.clock_offset = round(int(clock["serverTime"]) - (start + time.time() * 1000) / 2)

    async def initialize(self, *, configure_leverage=False):
        await self.sync_clock()
        account, contracts, tiers, fees = await asyncio.gather(
            self.account(),
            self.req("GET", MIX + "/market/contracts", signed=False, **MARKET),
            self.req("GET", MIX + "/market/query-position-lever", signed=False, **MARKET),
            self.req("GET", "/api/v2/common/trade-rate", symbol=SYMBOL, businessType="mix"),
        )
        if account["posMode"] != "one_way_mode" or account["marginMode"] != "crossed":
            raise ValueError("Bitget BTCUSDT를 원웨이·크로스로 설정해")
        spec = next((row for row in contracts if row["symbol"] == SYMBOL), None)
        if not spec or spec["symbolType"] != "perpetual":
            raise ValueError("Bitget USDT 무기한 BTCUSDT 계약을 찾을 수 없어")
        self.max_notional = max((D(tier["endUnit"]) for tier in tiers
                                 if D(tier["leverage"]) >= LEVERAGE), default=D(0))
        if D(spec["maxLever"]) < LEVERAGE or not self.max_notional:
            raise ValueError(f"Bitget BTCUSDT에서 {LEVERAGE}배 레버리지를 사용할 수 없어")
        leverage = D(account["crossedMarginLeverage"])
        if leverage != LEVERAGE:
            position, orders = await asyncio.gather(self.position(), self.open_orders())
            if position.size or any(orders):
                raise ValueError(f"Bitget BTCUSDT 포지션과 미체결 주문을 정리해야 {LEVERAGE}배로 변경할 수 있어")
            if configure_leverage:
                await self.req("POST", MIX + "/account/set-leverage", **ACCOUNT, leverage=str(LEVERAGE))
                leverage = D((await self.account())["crossedMarginLeverage"])
                if leverage != LEVERAGE:
                    raise ValueError(f"Bitget이 {LEVERAGE}배 레버리지 변경을 확인하지 않았어")
        self.tick = D(spec["priceEndStep"]).scaleb(-int(spec["pricePlace"]))
        self.market_step = self.step = D(spec["sizeMultiplier"])
        self.market_min = self.limit_min = D(spec["minTradeNum"])
        self.market_max = D(spec["maxMarketOrderQty"])
        self.minimum_notional = D(spec["minTradeUSDT"])
        self.taker = D(fees["takerFeeRate"])
        if min(self.tick, self.market_step, self.market_min, self.market_max) <= 0:
            raise ValueError("Bitget BTCUSDT 주문 규격을 확인할 수 없어")
        return leverage

    async def balance(self):
        account = await self.account()
        seed = D(account["accountEquity"]) - D(account.get("unrealizedPL") or 0)
        return seed, D(account["crossedMaxAvailable"])

    async def position(self):
        rows = await self.req("GET", MIX + "/position/single-position", **ACCOUNT)
        active = [row for row in rows or [] if D(row["total"])]
        if not active:
            return Position()
        row = active[0]
        if (len(active) != 1 or row["posMode"] != "one_way_mode" or row["marginMode"] != "crossed"
                or row["holdSide"] not in {"long", "short"}):
            raise ValueError("Bitget BTCUSDT 원웨이·크로스 포지션을 확인할 수 없어")
        if D(row["leverage"]) != LEVERAGE:
            raise ValueError(f"Bitget BTCUSDT 포지션의 레버리지가 {LEVERAGE}배가 아니야")
        direction = 1 if row["holdSide"] == "long" else -1
        return Position(direction * D(row["total"]), D(row["openPriceAvg"]),
                        D(row.get("liquidationPrice") or 0))

    async def open_orders(self):
        regular, plans = await asyncio.gather(
            self.req("GET", MIX + "/order/orders-pending", **MARKET),
            self.req("GET", MIX + "/order/orders-plan-pending", **MARKET, planType="profit_loss"),
        )
        return (regular or {}).get("entrustedList") or [], (plans or {}).get("entrustedList") or []

    async def open_bot_orders(self):
        regular, plans = await self.open_orders()
        return {row["clientOid"] for row in regular + plans if (row.get("clientOid") or "").startswith("sc_")}

    async def candles(self, start):
        end = int(time.time() * 1000) + self.clock_offset
        cursor = start
        candles = {}
        while cursor <= end:
            page_end = min(end + 1, cursor + 199 * 60_000)
            endpoint = "/market/candles" if page_end > end else "/market/history-candles"
            rows = await self.req("GET", MIX + endpoint, signed=False, **MARKET,
                                  granularity="1m", startTime=str(cursor), endTime=str(page_end), limit="200")
            for row in rows:
                candle = candle_row(row)
                if cursor <= candle.start < page_end:
                    candles[candle.start] = candle
            cursor = page_end
        return [candles[key] for key in sorted(candles)]

    def minimum_opening_quantity(self, estimate):
        return up(max(self.market_min, self.minimum_notional / estimate), self.market_step)

    def opening_quantity(self, margin, estimate):
        qty = down(margin * LEVERAGE / estimate, self.market_step)
        if not self.minimum_opening_quantity(estimate) <= qty <= self.market_max:
            raise ValueError(f"계산 수량 {qty:f} BTC · 최소 명목가 {self.minimum_notional:f} USDT")
        return qty

    def exit_price(self, direction, price):
        return up(price, self.tick) if direction == 1 else down(price, self.tick)

    async def place_order(self, order_id, side, qty, reduce, price=None):
        fields = {**ACCOUNT, "marginMode": "crossed", "clientOid": order_id, "side": side.lower(),
                  "size": format(qty, "f"), "reduceOnly": "YES" if reduce else "NO",
                  "orderType": "market" if price is None else "limit"}
        if price is not None:
            fields.update(price=format(price, "f"), force="gtc")
        return await self.req("POST", MIX + "/order/place-order", **fields)

    async def submit_market(self, order_id, side, qty, reduce):
        result = await self.place_order(order_id, side, qty, reduce)
        # The REST acknowledgement does not describe a fill.
        return {"status": "NEW", "orderId": result.get("orderId")}

    async def stop_crossed(self, order):
        rows = await self.req("GET", MIX + "/market/symbol-price", signed=False, **MARKET)
        mark = next((D(row["markPrice"]) for row in rows or [] if row["symbol"] == SYMBOL), D(0))
        if mark <= 0:
            raise ValueError("Bitget BTCUSDT 마크 가격을 확인할 수 없어")
        return mark <= order.price if order.side == "SELL" else mark >= order.price

    async def submit_working(self, order):
        if not order.algo:
            return await self.place_order(order.id, order.side, order.qty, True, price=order.price)
        recovery = order.kind == "recovery"
        is_stop = not recovery
        if is_stop and await self.stop_crossed(order):
            raise ExchangeError(400, "stop_crossed", "mark price already crossed stop", trigger_crossed=True)
        fields = {
            **ACCOUNT, "clientOid": order.id, "planType": "profit_plan" if recovery else "loss_plan",
            "holdSide": "buy" if order.side == "SELL" else "sell",
            "size": format(order.qty, "f"), "triggerPrice": format(order.price, "f"),
            "triggerType": "fill_price" if recovery else "mark_price",
            "executePrice": format(order.price, "f") if order.kind == "stop_limit" else "0",
        }
        try:
            return await self.req("POST", MIX + "/order/place-tpsl-order", **fields)
        except ExchangeError as exc:
            if exc.code in TRIGGER_PRICE_REJECTED and (recovery or await self.stop_crossed(order)):
                exc.trigger_crossed = True
            raise

    async def order_detail(self, **where):
        try:
            row = await self.req("GET", MIX + "/order/detail", **MARKET, **where)
        except ExchangeError as exc:
            if exc.code in ORDER_NOT_FOUND:
                return None
            raise
        return order_report(row) if row else None

    async def lookup(self, order_id, algo=False):
        if not algo:
            return await self.order_detail(clientOid=order_id)
        filters = {**MARKET, "planType": "profit_loss", "clientOid": order_id}
        current = await self.plan_rows("pending", filters)
        if any(row.get("clientOid") == order_id for row in current):
            return {"algoStatus": "NEW"}
        for row in await self.plan_rows("history", filters):
            if row.get("clientOid") != order_id:
                continue
            state = row["planStatus"]
            if state == "executed":
                return {"algoStatus": "TRIGGERED", "actualOrderId": row.get("executeOrderId")}
            terminal = {"cancelled": "CANCELED", "canceled": "CANCELED", "fail_execute": "REJECTED",
                        "expired": "EXPIRED"}
            return {"algoStatus": terminal.get(state, "NEW")}
        return None

    async def plan_rows(self, state, filters):
        try:
            data = await self.req("GET", f"{MIX}/order/orders-plan-{state}", **filters)
        except ExchangeError as exc:
            if exc.code in ORDER_NOT_FOUND:
                return []
            raise
        return (data or {}).get("entrustedList") or []

    async def cancel_regular(self, **where):
        try:
            return await self.req("POST", MIX + "/order/cancel-order", **ACCOUNT, **where)
        except ExchangeError as exc:
            if exc.code in ORDER_NOT_FOUND:
                return None
            raise

    async def cancel(self, order):
        if not order.algo:
            return await self.cancel_regular(clientOid=order.id)
        plan_type = "profit_plan" if order.kind == "recovery" else "loss_plan"
        try:
            result = await self.req("POST", MIX + "/order/cancel-plan-order", **ACCOUNT,
                                    planType=plan_type, orderIdList=[{"clientOid": order.id}])
        except ExchangeError as exc:
            if exc.code in ORDER_NOT_FOUND or exc.code == "43026":
                return None
            raise
        failures = (result or {}).get("failureList") or []
        if failures:
            failure = failures[0]
            log.warning("Bitget %s cancellation failed for %s: %s", plan_type, order.id,
                        failure.get("errorMsg") or failure.get("errorCode") or "unknown reason")
            return None
        return result

    async def cancel_child(self, order_id):
        return await self.cancel_regular(orderId=order_id)

    async def child(self, order_id):
        result = await self.order_detail(orderId=order_id)
        if result is None:
            raise ValueError("Bitget 조건부 주문의 체결 상세 반영 대기")
        return result

    async def trades(self, order_id):
        result = await self.req("GET", MIX + "/order/fills", **MARKET, orderId=order_id, limit="100")
        fills = []
        for row in (result or {}).get("fillList") or []:
            if str(row["orderId"]) != str(order_id):
                continue
            fees = row.get("feeDetail") or []
            usdt = all(fee["feeCoin"].upper() == "USDT" for fee in fees)
            fills.append({"qty": row["baseVolume"], "quoteQty": row["quoteVolume"],
                          "realizedPnl": row["profit"],
                          "commission": sum((-D(fee["totalFee"]) for fee in fees), D(0)),
                          "commissionAsset": "USDT" if usdt else ""})
        return fills

    def channel(self, name, *, private=False):
        return {"instType": PRODUCT, "channel": name, "instId": "default" if private else SYMBOL}

    async def login(self, socket):
        timestamp = str(int(time.time() + self.clock_offset / 1000))
        await socket.send_json({"op": "login", "args": [{
            "apiKey": self.key, "passphrase": self.passphrase, "timestamp": timestamp,
            "sign": self.sign(timestamp + "GET/user/verify"),
        }]})
        reply = await socket.receive_json(timeout=8)
        if reply.get("event") != "login" or str(reply.get("code")) != "0":
            raise ValueError(f"Bitget 웹소켓 인증 실패 ({reply.get('code')})")

    @staticmethod
    async def heartbeat(socket):
        while True:
            await asyncio.sleep(25)
            await socket.send_str("ping")

    async def stream(self, channels, callback, connection, *, private=False):
        scope = "private" if private else "public"
        args = [self.channel(name, private=private) for name in channels]
        url = f"wss://{self.ws_host}/v2/ws/{scope}"
        while True:
            try:
                if private:
                    await self.sync_clock()
                async with self.session.ws_connect(
                        url, timeout=aiohttp.ClientWSTimeout(ws_receive=40)) as socket:
                    if private:
                        await self.login(socket)
                    await socket.send_json({"op": "subscribe", "args": args})
                    pending = set(channels)
                    async with asyncio.timeout(8):
                        while pending:
                            message = await socket.receive_json()
                            if message.get("event") == "error":
                                raise ValueError(f"Bitget 웹소켓 구독 실패 ({message.get('code')})")
                            if message.get("event") == "subscribe":
                                pending.discard(message["arg"]["channel"])
                    await connection(True)
                    heartbeat = asyncio.create_task(self.heartbeat(socket))
                    try:
                        async for message in socket:
                            if message.type != aiohttp.WSMsgType.TEXT or message.data == "pong":
                                continue
                            event = json.loads(message.data)
                            if event.get("event") == "error":
                                raise ValueError(f"Bitget 웹소켓 오류 ({event.get('code')})")
                            if event.get("data"):
                                await callback(event)
                    finally:
                        heartbeat.cancel()
                        await asyncio.gather(heartbeat, return_exceptions=True)
            except (aiohttp.ClientError, ExchangeError, TimeoutError, ValueError, KeyError,
                    ArithmeticError, TypeError) as exc:
                log.warning("Bitget %s stream reconnect: %s", scope, exc)
            finally:
                await connection(False)
            await asyncio.sleep(2)

    async def stream_market(self, quote, candle, connection):
        async def handle(event):
            if event["arg"]["channel"] == "ticker":
                for row in event["data"]:
                    await quote(D(row["bidPr"]), D(row["askPr"]), int(row["ts"]))
            else:
                for row in event["data"]:
                    await candle(candle_row(row))

        await self.stream(("ticker", "candle1m"), handle, connection)

    async def stream_account(self, callback, connection):
        async def handle(event):
            if any(row.get("instId", row.get("symbol")) in (None, SYMBOL) for row in event["data"]):
                await callback()

        await self.stream(("orders", "positions"), handle, connection, private=True)
