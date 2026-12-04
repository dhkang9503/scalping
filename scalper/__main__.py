import argparse
import asyncio
import fcntl
import hashlib
import logging
import os
import socket
import json
import sqlite3
from contextlib import closing

import aiohttp

from .binance import Binance, ExchangeError
from .engine import Engine
from .settings import Environment, Settings, Store
from .strategy import D, LEVERAGE, SYMBOL
from .telegram import Telegram


async def notify_when_ready(engine):
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    while not (engine.ready and engine.fresh_quote() and engine.candles):
        await asyncio.sleep(0.25)
    if address.startswith("@"):
        address = "\0" + address[1:]
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as connection:
        connection.sendto(b"READY=1", address)
    logging.info("Binance user stream and BTCUSDT market data are ready")


async def run(env, store):
    timeout = aiohttp.ClientTimeout(total=8, connect=4)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        exchange = Binance(session, env)
        telegram = Telegram(session, env)
        engine = Engine(exchange, store, telegram.notify)
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(engine.run())
            tasks.create_task(engine.timer())
            tasks.create_task(exchange.stream("kline", engine.on_candle))
            tasks.create_task(exchange.stream("book", engine.on_book))
            tasks.create_task(exchange.stream("user", engine.on_account, engine.on_connection))
            tasks.create_task(telegram.send())
            tasks.create_task(telegram.receive(engine.command))
            tasks.create_task(notify_when_ready(engine))


async def check_live_budget(exchange, env):
    settings = Settings()
    if env.state_path.exists():
        with closing(sqlite3.connect(env.state_path.as_uri() + "?mode=ro", uri=True)) as db:
            row = db.execute("SELECT value FROM state WHERE key = 'engine'").fetchone()
        if row:
            settings = settings.update(json.loads(row[0]).get("settings", {}))
    if settings.entry_pct != D("0.6"):
        raise ValueError("라이브 테스트에는 첫 진입 비중 0.6%가 필요해")
    wallet, available = await exchange.balance()
    if not 0 < wallet <= D(100):
        raise ValueError("100 USDT 테스트 범위에 맞게 선물 지갑 잔액을 확인해줘")
    margin = wallet * settings.entry_pct / 100
    if available < margin:
        raise ValueError("0.6% 진입에 사용할 수 있는 선물 증거금이 부족해")
    quote = await exchange.req("GET", "/fapi/v1/ticker/bookTicker", symbol=SYMBOL)
    exchange.opening_quantity(margin, D(quote["askPrice"]))
    print("Live test checked: wallet within 100 USDT and initial order fits 0.6% at current quote")


async def check_credentials(env, *, live_test=False):
    timeout = aiohttp.ClientTimeout(total=10, connect=4)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        exchange = Binance(session, env)
        telegram = Telegram(session, env)
        try:
            leverage = await exchange.initialize()
            if live_test:
                await check_live_budget(exchange, env)
        except (ExchangeError, ValueError) as exc:
            raise SystemExit(str(exc)) from None
        except (aiohttp.ClientError, TimeoutError) as exc:
            raise SystemExit(f"Binance 연결 실패: {type(exc).__name__}") from None

        try:
            await telegram.api("getMe")
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
            raise SystemExit(f"Telegram 토큰 확인 실패: {type(exc).__name__}") from None
        leverage_status = f"{leverage}x" if leverage == LEVERAGE else (
            f"currently {leverage}x, set to {LEVERAGE}x on service start"
        )
        print(f"Binance {env.mode}: BTCUSDT cross / one-way / {leverage_status}; Telegram getMe: OK")


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--check-env", choices=("testnet", "live"), help="Check credentials and exit")
    modes.add_argument("--require-env", choices=("testnet", "live"), help="Require this Binance mode")
    parser.add_argument("--live-test", action="store_true", help="Verify the 100 USDT live test")
    args = parser.parse_args()
    if args.live_test and args.check_env != "live":
        parser.error("--live-test requires --check-env live")
    try:
        env = Environment.read()
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    expected = args.check_env or args.require_env
    if expected and env.mode != expected:
        raise SystemExit(f"환경 불일치: 배포 선택={expected}, EC2 .env={env.mode}")
    if args.check_env:
        asyncio.run(check_credentials(env, live_test=args.live_test))
        return
    env.state_path.parent.mkdir(parents=True, exist_ok=True)
    with env.state_path.with_suffix(".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        store = Store(env.state_path)
        owner = [env.mode, hashlib.sha256(env.key.encode()).hexdigest()]
        if store.load("environment", owner) != owner:
            raise SystemExit("이 상태 파일은 다른 환경 또는 API 키에 연결돼 있어")
        store.save("environment", owner)
        try:
            asyncio.run(run(env, store))
        except KeyboardInterrupt:
            pass
        finally:
            store.db.close()


if __name__ == "__main__":
    main()
