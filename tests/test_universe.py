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


def test_identical_symbol_is_one_coin_even_if_prices_diverge():
    # INIT showed up three times in the first dry run
    items = [Listing("Binance", "perp", "INITUSDT"), Listing("Binance", "spot", "INITUSDT"),
             Listing("Bybit", "perp", "INITUSDT")]
    kept, dropped, apart = merge_listings(items, dict(zip(items, [1.0, 1.3, 1.15])))
    assert kept == items[:1] and dropped == items[1:] and apart == []


@pytest.mark.parametrize("names", [("RAYSOLUSDT", "RAYUSDT", "RAYDIUMUSDT"),
                                   ("BEAMXUSDT", "BEAMXUSDT", "BEAMUSDT"),
                                   ("PUMPUSDT", "PUMPUSDT", "PUMPFUNUSDT")])
def test_exchange_aliases_are_one_coin(names):
    items = [Listing("Binance", "perp", names[0]), Listing("Binance", "spot", names[1]),
             Listing("Bybit", "perp", names[2])]
    assert merge_listings(items, {i: 1.0 for i in items})[0] == items[:1]


def test_different_coins_sharing_a_base_are_both_kept():
    a, b, c = (Listing("Binance", "perp", "1000000BOBUSDT"), Listing("Binance", "perp", "BOBUSDT"),
               Listing("Bybit", "spot", "BOBUSDT"))
    kept, dropped, apart = merge_listings([a, b, c], {a: 40_000.0, b: 1.0, c: 1.0})
    assert kept == [a, b] and dropped == [c] and apart == ["Binance:BOBUSDT"]


def test_unknown_price_merges_by_name():
    a, b = Listing("Binance", "perp", "ABCUSDT"), Listing("Bybit", "spot", "ABCUSDT")
    assert merge_listings([a, b], {})[0] == [a]


def test_stables_are_ignored_and_lookalikes_are_not():
    for s in ("RWUSD", "USAT", "PYUSD", "USDD", "USDTB", "USDC", "FRXUSD", "EUR", "U"):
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


def test_wrapped_copies_are_ignored_and_real_coins_are_not():
    for s in "WBTC WBETH STETH BNSOL BBSOL METH CMETH STONE".split():
        assert f"{s}USDT" in IGNORED_SYMBOLS
    for s in ("BTCDOMUSDT", "ETHBTCUSDT", "BTCUSDT", "ETHUSDT", "METUSDT", "SOLVUSDT", "STONKUSDT", "WIFUSDT"):
        assert s not in IGNORED_SYMBOLS
