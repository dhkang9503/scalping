import argparse
import asyncio
from contextlib import closing
import fcntl
import hashlib
import json
import logging
import os
import socket
import sqlite3

import aiohttp

from .binance import stream_signals
from .bitget import Bitget
from .engine import Engine
from .exchange import ExchangeError
from .settings import Environment, Settings, Store
from .strategy import LEVERAGE
from .telegram import Telegram


async def notify_when_ready(engine):
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    while not (engine.ready and engine.fresh_quote() and engine.signal_received):
        await asyncio.sleep(0.25)
    if address.startswith("@"):
        address = "\0" + address[1:]
    logging.info("Binance signal and Bitget market/account streams are ready")
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as connection:
        connection.sendto(b"READY=1", address)


async def run(env, store):
    timeout = aiohttp.ClientTimeout(total=8, connect=4)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        exchange = Bitget(session, env)
        telegram = Telegram(session, env)
        engine = Engine(exchange, store, telegram.notify)
        logging.info("Max reentries at startup: active=%d saved=%d mode=%s",
                     engine.config.max_reentries, engine.settings.max_reentries, engine.mode)
        for label, cfg in (("active", engine.config), ("saved", engine.settings)):
            # The deployment log is public. Keep custom USDT amounts private.
            entry = cfg.entry_pct
            if cfg.entry_mode == "fixed":
                entry = "fixed_default" if cfg.entry_usdt == Settings().entry_usdt else "fixed_custom"
            logging.info("Strategy %s entry=%s adds=%d add_roe=%s cap=%s stop=%s primary=%s fallback=%s",
                         label, entry, cfg.max_adds, cfg.add_loss_roe,
                         cfg.margin_cap_pct or cfg.max_margin_pct, cfg.stop_kind, cfg.stop_roe, cfg.market_stop_roe)
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(engine.run())
            tasks.create_task(engine.timer())
            tasks.create_task(stream_signals(session, engine.on_candle, engine.on_signal_connection))
            tasks.create_task(exchange.stream_market(engine.on_book, engine.on_range_candle,
                                                     engine.on_range_connection))
            tasks.create_task(exchange.stream_account(engine.on_account, engine.on_connection))
            tasks.create_task(telegram.send())
            tasks.create_task(telegram.receive(engine.command))
            tasks.create_task(notify_when_ready(engine))


async def check_credentials(env):
    timeout = aiohttp.ClientTimeout(total=10, connect=4)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        exchange = Bitget(session, env)
        telegram = Telegram(session, env)
        try:
            leverage = await exchange.initialize()
            position = await exchange.position()
            settings = {}
            if env.state_path.is_file():
                with closing(sqlite3.connect(env.state_path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                    row = db.execute("SELECT value FROM state WHERE key='engine'").fetchone()
                if row:
                    settings = json.loads(row[0])
            Settings.restore(settings.get("settings", {}))
            if settings.get("trade"):
                Settings.restore(settings["trade"]["settings"], active=True)
            if position.size and not settings.get("trade"):
                raise ValueError("활성 포지션과 저장된 봇 상태를 확인해")
            print("Preflight strategy validated. Active cycle preserved." if settings.get("trade")
                  else "Preflight strategy validated. No active cycle.")
        except (ExchangeError, ValueError) as exc:
            raise SystemExit(str(exc)) from None
        except (aiohttp.ClientError, TimeoutError) as exc:
            raise SystemExit(f"Bitget 연결 실패: {type(exc).__name__}") from None

        try:
            await telegram.api("getMe")
        except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
            raise SystemExit(f"Telegram 토큰 확인 실패: {type(exc).__name__}") from None
        leverage_status = f"{leverage}x" if leverage == LEVERAGE else (
            f"currently {leverage}x, set to {LEVERAGE}x on service start"
        )
        print(f"Bitget {env.mode}: BTCUSDT cross / one-way / {leverage_status}; Telegram getMe: OK")


def import_binance_settings(env, store):
    source = env.state_path.with_name(f"state-{env.mode}.sqlite3")
    if store.load("engine") is not None or not source.is_file():
        return
    with closing(sqlite3.connect(source.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        row = db.execute("SELECT value FROM state WHERE key='engine'").fetchone()
    if row:
        prior = json.loads(row[0])
        store.save("engine", {key: prior[key] for key in ("settings", "mode") if key in prior})


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--check-env", choices=("testnet", "live"), help="Check credentials and exit")
    modes.add_argument("--require-env", choices=("testnet", "live"), help="Require this Bitget mode")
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
        try:
            owner = ["bitget", env.mode, hashlib.sha256(env.key.encode()).hexdigest()]
            if store.load("environment", owner) != owner:
                raise SystemExit("이 상태 파일은 다른 환경 또는 API 키에 연결돼 있어")
            store.save("environment", owner)
            import_binance_settings(env, store)
            asyncio.run(run(env, store))
        except KeyboardInterrupt:
            pass
        finally:
            store.db.close()


if __name__ == "__main__":
    main()
