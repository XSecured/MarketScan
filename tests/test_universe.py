import aiohttp
import pytest
from aiohttp import web
from fakeredis import FakeAsyncRedis

from scanner.config import IGNORED_SYMBOLS
from scanner.state import RedisStore
from scanner.universe import (Listing, is_sane, load_ignore_list, merge_listings, parse_ignore_list,
                              split_multiplier)

from .helpers import run, server


@pytest.mark.parametrize("symbol,expected", [
    ("SHIBUSDT", ("SHIB", 1)), ("1000SHIBUSDT", ("SHIB", 1000)), ("SHIB1000USDT", ("SHIB", 1000)),
    ("1000000CHEEMSUSDT", ("CHEEMS", 1_000_000)), ("1MBABYDOGEUSDT", ("BABYDOGE", 1_000_000)),
    ("10000SATSUSDT", ("SATS", 10000)), ("1INCHUSDT", ("1INCH", 1)), ("BANANAS31USDT", ("BANANAS31", 1)),
    ("L3USDT", ("L3", 1)), ("API3USDT", ("API3", 1)), ("USDTBUSDT", ("USDTB", 1))])
def test_split_multiplier(symbol, expected):
    assert split_multiplier(symbol) == expected


def test_one_coin_one_entry_first_listing_wins():
    perp = Listing("Binance", "perp", "1000SHIBUSDT")
    spot = Listing("Binance", "spot", "SHIBUSDT")
    bybit = Listing("Bybit", "perp", "SHIB1000USDT")
    kept, dropped, splits = merge_listings([perp, spot, bybit], {perp: 0.0079, spot: 0.0000079, bybit: 0.00791})
    assert kept == [perp] and dropped == [spot, bybit] and splits == []


def test_same_ticker_different_coin_is_kept():
    a, b, c = Listing("Binance", "perp", "ABCUSDT"), Listing("Bybit", "spot", "ABCUSDT"), \
        Listing("Bybit", "perp", "ABCUSDT")
    kept, dropped, splits = merge_listings([a, b, c], {a: 1.0, b: 40.0, c: 40.1})
    assert kept == [a, b] and dropped == [c] and splits == ["ABC"]


def test_unknown_price_merges_by_name():
    a, b = Listing("Binance", "perp", "ABCUSDT"), Listing("Bybit", "spot", "ABCUSDT")
    assert merge_listings([a, b], {})[0] == [a]


def test_stables_are_ignored_and_lookalikes_are_not():
    for s in ("PYUSD", "USDD", "USDTB", "USDC", "FRXUSD", "EUR", "U"):
        assert f"{s}USDT" in IGNORED_SYMBOLS
    for s in ("MUSDT", "BUSDT", "FRAXUSDT", "XAUTUSDT", "PAXGUSDT", "USUALUSDT", "BTCUSDT"):
        assert s not in IGNORED_SYMBOLS


def test_parse_and_sanity():
    text = "AAPLBUSDT\n aaplusdt \nEURUSDUSDC\n\n<html>\nSPCXUSD1\n"
    assert parse_ignore_list(text) == {"AAPLBUSDT", "AAPLUSDT"}
    good = {f"S{i}USDT" for i in range(30)}
    assert is_sane(good) and not is_sane(set()) and not is_sane(good | {"BTCUSDT"})


def test_ignore_list_live_then_saved_copy_then_nothing():
    good = "\n".join(f"S{i}USDT" for i in range(30))
    state = {"status": 200}

    async def handler(request):
        return web.Response(status=state["status"], text=good)

    async def scenario():
        store = RedisStore(FakeAsyncRedis(decode_responses=True))
        async with server(handler) as url, aiohttp.ClientSession() as s:
            live = await load_ignore_list(s, url, store)
            state["status"] = 500
            cached = await load_ignore_list(s, url, store)
            await store.delete("ignore_list")
            nothing = await load_ignore_list(s, url, store)
        return live, cached, nothing

    live, cached, nothing = run(scenario())
    assert live[1] == "live" and len(live[0]) == 30
    assert cached == (live[0], "cache")
    assert nothing == (None, "none")
