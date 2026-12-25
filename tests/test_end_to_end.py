"""Full scan then price check, over real HTTP: fake exchanges and a fake Telegram server,
with the real exchange clients and the real python-telegram-bot library."""
import time

import aiohttp
from aiohttp import web
from fakeredis import FakeAsyncRedis
from telegram import Bot

from scanner.bot import MarketScanBot
from scanner.config import Config
from scanner.messages import Messenger
from scanner.net import BinanceClient, BybitClient, ProxyPool
from scanner.signals import DAY_MS, period_start
from scanner.state import RedisStore

from .helpers import run, server


def test_full_scan_then_hit_and_ping():
    today = period_start(int(time.time() * 1000), "1d")
    state = {"low": 101, "calls": []}

    def klines():                      # oldest first, like Binance: green 110->100... red then green
        rows = [(today - 2 * DAY_MS, 110, 110, 100, 100), (today - DAY_MS, 100, 105, 100, 105),
                (today, 105, 106, state["low"], 105)]
        return [[t, str(o), str(h), str(l), str(c)] for t, o, h, l, c in rows]

    async def handler(request):
        path = request.path
        if path.startswith("/bot"):
            method = path.rsplit("/", 1)[1]
            data = dict(await request.post())
            state["calls"].append((method, data))
            if method == "deleteMessage":
                return web.json_response({"ok": True, "result": True})
            return web.json_response({"ok": True, "result": {
                "message_id": len(state["calls"]), "date": 0, "chat": {"id": 1, "type": "private"}, "text": "x"}})
        if path == "/ignore":
            return web.Response(text="\n".join(f"S{i}USDT" for i in range(30)))
        if path.endswith("/exchangeInfo"):
            return web.json_response({"symbols": [{"symbol": "BTCUSDT", "status": "TRADING",
                                                   "quoteAsset": "USDT", "contractType": "PERPETUAL"}]})
        if path.endswith("/ticker/price"):
            return web.json_response([{"symbol": "BTCUSDT", "price": "105"}])
        if path.endswith("/klines"):
            return web.json_response(klines() if request.query["interval"] == "1d" else [])
        if path.endswith("/instruments-info"):
            return web.json_response({"retCode": 0, "result": {"list": [
                {"symbol": "BTCUSDT", "status": "Trading", "quoteCoin": "USDT", "symbolType": ""}]}})
        if path.endswith("/tickers"):
            return web.json_response({"retCode": 0, "result": {"list": []}})
        return web.json_response({"retCode": 0, "result": {"list": []}})

    async def scenario():
        async with server(handler) as url, aiohttp.ClientSession() as session:
            cfg = Config()
            cfg.ignore_list_url, cfg.dry_run = f"{url}/ignore", False
            pool = ProxyPool()
            binance, bybit = BinanceClient(session, pool, cfg), BybitClient(session, pool, cfg)
            binance.SPOT = binance.PERP = bybit.URL = url
            store = RedisStore(FakeAsyncRedis(decode_responses=True))
            tg = Messenger(Bot(token="1:test", base_url=f"{url}/bot"), "1")
            scanner = MarketScanBot(cfg, store, tg, [binance, bybit], session)
            await scanner.run_full_scan()
            state["low"] = 99                       # price comes back to the level
            await scanner.run_price_check()
            return await store.get_daily_hits()

    hits = run(scenario())
    assert [(h.symbol, h.interval, h.level_price) for h in hits] == [("BTCUSDT", "1d", 100.0)]
    methods = [m for m, _ in state["calls"]]
    assert methods == ["sendMessage", "sendMessage", "editMessageText", "sendMessage"]
    report, board, edit, ping = [d for _, d in state["calls"]]
    assert "REVERSAL SCAN" in report["text"] and report["parse_mode"] == "HTML"
    assert "No hits yet today" in board["text"]
    assert "BTC · 100" in edit["text"] and "DAILY" in edit["text"]
    assert "1 new hit" in ping["text"] and "2" in ping.get("reply_to_message_id", ping.get("reply_parameters", ""))
