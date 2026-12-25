import aiohttp
import pytest
from aiohttp import web

from scanner import net
from scanner.config import Config

from .helpers import run, server


def client(cls, session, url, pool=None):
    c = cls(session, pool or net.ProxyPool(), Config())
    c.URL = c.SPOT = c.PERP = url
    return c


def serve(handler, cls, call):
    async def go():
        async with server(handler) as url, aiohttp.ClientSession() as s:
            return await call(client(cls, s, url))
    return run(go())


def row(symbol, kind=""):
    return {"symbol": symbol, "status": "Trading", "quoteCoin": "USDT", "symbolType": kind}


def test_bybit_follows_the_cursor_and_drops_non_crypto():
    seen = []

    async def handler(request):
        seen.append(request.query.get("cursor"))
        if not request.query.get("cursor"):
            return web.json_response({"retCode": 0, "result": {
                "list": [row("AAAUSDT"), row("TSLAUSDT", "stock"), row("NEWUSDT", "innovation")],
                "nextPageCursor": "first%3DAAAUSDT%26last%3DMMMUSDT"}})
        return web.json_response({"retCode": 0, "result": {
            "list": [row("ZZZUSDT"), row("XAUUSDT", "commodity")], "nextPageCursor": ""}})

    crypto, excluded = serve(handler, net.BybitClient, lambda c: c.symbols("perp"))
    assert crypto == ["AAAUSDT", "NEWUSDT", "ZZZUSDT"]
    assert excluded == ["TSLAUSDT", "XAUUSDT"]
    assert seen == [None, "first=AAAUSDT&last=MMMUSDT"]        # not double encoded


def test_binance_perp_skips_tradfi():
    async def handler(request):
        base = {"status": "TRADING", "quoteAsset": "USDT"}
        return web.json_response({"symbols": [
            {**base, "symbol": "BTCUSDT", "contractType": "PERPETUAL"},
            {**base, "symbol": "TSLAUSDT", "contractType": "TRADIFI_PERPETUAL"}]})

    assert serve(handler, net.BinanceClient, lambda c: c.symbols("perp")) == (["BTCUSDT"], ["TSLAUSDT"])


@pytest.mark.parametrize("code,calls", [(10006, 2), (10001, 1)])
def test_bybit_error_inside_http_200(code, calls, monkeypatch):
    hits = []

    async def instant(_):
        pass

    async def handler(request):
        hits.append(1)
        if len(hits) == 1:
            return web.json_response({"retCode": code, "result": {}})
        return web.json_response({"retCode": 0, "result": {"list": [["1", "1", "2", "0.5", "1.5"]]}})

    monkeypatch.setattr(net.asyncio, "sleep", instant)
    candles = serve(handler, net.BybitClient, lambda c: c.klines("XUSDT", "1d", "spot", 2))
    assert len(hits) == calls and bool(candles) == (calls == 2)


def test_bad_symbol_is_not_retried():
    hits = []

    async def handler(request):
        hits.append(1)
        return web.Response(status=400)

    assert serve(handler, net.BinanceClient, lambda c: c.klines("NOPE", "1d", "spot", 2)) == []
    assert len(hits) == 1


def test_direct_ban_stops_hammering_the_host():
    hits = []

    async def handler(request):
        hits.append(1)
        return web.Response(status=418)

    async def call(c):
        await c.klines("A", "1d", "spot", 2)
        await c.klines("B", "1d", "spot", 2)

    serve(handler, net.BinanceClient, call)
    assert len(hits) == 1


@pytest.mark.parametrize("cls", [net.BinanceClient, net.BybitClient])
def test_3m_can_never_reach_an_exchange(cls):
    async def handler(request):
        raise AssertionError("must not be called")

    with pytest.raises((ValueError, KeyError)):
        serve(handler, cls, lambda c: c.klines("XUSDT", "3M", "spot", 3))


def test_pool_drops_dead_proxies_but_never_drains():
    pool = net.ProxyPool(keep_at_least=1)
    pool.good = {"a": {"h"}, "b": {"h"}}
    assert {pool.get("h"), pool.get("h")} == {"a", "b"}
    for _ in range(3):
        pool.fail("a", "h")
    assert pool.get("h") == "b"
    for _ in range(9):
        pool.fail("b", "h")
    assert pool.get("h") == "b"


def test_pool_validates_against_all_three_hosts(monkeypatch):
    monkeypatch.setattr(net, "HEALTH_URLS", {h: f"http://{h}/time" for h in net.HEALTH_URLS})

    async def good(request):
        return web.Response(text="ok")

    async def no_bybit(request):
        return web.Response(status=403 if request.host == "api.bybit.com" else 200)

    async def go():
        async with server(good) as a, server(no_bybit) as b, aiohttp.ClientSession() as s:
            async def listing(request):
                return web.Response(text=f"{a}\n{b}\nhttp://127.0.0.1:1\n")
            async with server(listing) as url:
                pool = net.ProxyPool()
                await pool.populate(url, s)
            return pool, a, b

    pool, a, b = run(go())
    assert pool.good == {a: set(net.HEALTH_URLS), b: {"api.binance.com", "fapi.binance.com"}}
