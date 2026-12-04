import argparse
import asyncio
import fcntl
import hashlib
import logging
import os
import socket

import aiohttp

from .binance import Binance, ExchangeError
from .engine import Engine
from .settings import Environment, Store
from .strategy import LEVERAGE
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
            tasks.create_task(exchange.stream("kline", engine.on_candle, engine.on_candle_connection))
            tasks.create_task(exchange.stream("book", engine.on_book))
            tasks.create_task(exchange.stream("user", engine.on_account, engine.on_connection))
            tasks.create_task(telegram.send())
            tasks.create_task(telegram.receive(engine.command))
            tasks.create_task(notify_when_ready(engine))


async def check_credentials(env):
    timeout = aiohttp.ClientTimeout(total=10, connect=4)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        exchange = Binance(session, env)
        telegram = Telegram(session, env)
        try:
            leverage = await exchange.initialize()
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
    args = parser.parse_args()
    try:
        env = Environment.read()
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
    expected = args.check_env or args.require_env
    if expected and env.mode != expected:
        raise SystemExit(f"환경 불일치: 배포 선택={expected}, EC2 .env={env.mode}")
    if args.check_env:
        asyncio.run(check_credentials(env))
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
