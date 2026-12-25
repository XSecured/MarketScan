import time

import pytest
from fakeredis import FakeAsyncRedis

from scanner import bot as botmod
from scanner.config import Config
from scanner.messages import Messenger
from scanner.signals import DAY_MS, LevelHit, period_start
from scanner.state import RedisStore

from .helpers import candle, run
from .test_messages import FakeBot

TODAY = period_start(int(time.time() * 1000), "1d")


class Exchange:
    failed_requests = 0

    def __init__(self, name, lists=None, daily=None):
        self.name, self.lists, self.daily = name, lists or {}, daily or {}

    async def symbols(self, market):
        return self.lists.get(market)

    async def prices(self, market):
        return {}

    async def klines(self, symbol, interval, market, limit):
        if symbol in self.daily:
            return self.daily[symbol][:limit]
        # red then green from 100, live candle above it
        return [candle(105, 106, TODAY), candle(100, 105, TODAY - DAY_MS),
                candle(110, 100, TODAY - 2 * DAY_MS)][:limit]


def make(monkeypatch, exchanges, ignore=frozenset(), dry=False):
    async def fake_ignore(*a):
        return (None, "none") if ignore is None else (set(ignore), "live")

    async def instant(_):
        pass

    monkeypatch.setattr(botmod, "load_ignore_list", fake_ignore)
    monkeypatch.setattr(botmod.asyncio, "sleep", instant)
    store = RedisStore(FakeAsyncRedis(decode_responses=True))
    tg, cfg = FakeBot(), Config()
    cfg.dry_run = dry
    return botmod.MarketScanBot(cfg, store, Messenger(tg, "c"), exchanges, None), store, tg


def test_late_wick_is_reported_once_newest_first_with_one_ping(monkeypatch):
    wick = [candle(101, 101, TODAY, lo=100.7), candle(102, 101, TODAY - DAY_MS, lo=99.8)]
    calm = [candle(101, 101, TODAY, lo=100.7), candle(102, 101, TODAY - DAY_MS, lo=100.5)]
    ex = Exchange("Binance", daily={"BBBUSDT": wick, "AAAUSDT": calm})
    scanner, store, tg = make(monkeypatch, [ex])

    async def scenario():
        await store.save_levels([LevelHit("Binance", s, "perp", "1d", "bullish", 100, formed=TODAY - DAY_MS)
                                 for s in ("AAAUSDT", "BBBUSDT")])
        await scanner.run_price_check()
        first = list(tg.sent)
        monkeypatch.setattr(botmod.time, "time", lambda: TODAY / 1000 + DAY_MS / 1000 - 60)
        ex.daily["AAAUSDT"] = wick
        await scanner.run_price_check()
        return first, await store.get_daily_hits(), await store.get_levels()

    first, hits, levels = run(scenario())
    assert len(first) == 2 and "1 new hit" in first[1]["text"]       # board, then ping
    assert first[1]["reply_to_message_id"] == 101
    assert [h.symbol for h in hits] == ["AAAUSDT", "BBBUSDT"] and not levels
    assert hits[0].hit_timestamp > hits[1].hit_timestamp > 0
    assert len(tg.sent) == 3 and tg.deleted == [102] and tg.edited == [101]


def test_full_scan_saves_resets_and_sends(monkeypatch):
    ex = Exchange("Binance", {"perp": (["BTCUSDT", "USDCUSDT"], ["TSLAUSDT"]),
                              "spot": (["BTCUSDT", "AAPLBUSDT", "ETHUSDT"], [])})
    by = Exchange("Bybit", {"perp": (["BTCUSDT"], []), "spot": (["SOLUSDT"], ["AAPLXUSDT"])})
    scanner, store, tg = make(monkeypatch, [ex, by], ignore={"AAPLBUSDT"})

    async def scenario():
        await store.save_levels([LevelHit("Bybit", "AAPLXUSDT", "spot", "1d", "bullish", 1)])
        await store.record_hit(LevelHit("Binance", "OLDUSDT", "perp", "1d", "bullish", 1, 1.0), "none")
        await scanner.run_full_scan()
        return await store.get_levels(), await store.get_daily_hits()

    levels, hits = run(scenario())
    assert {d["symbol"] for _, d in levels} == {"BTCUSDT", "ETHUSDT", "SOLUSDT"}
    assert not hits
    assert any("REVERSAL SCAN" in m["text"] for m in tg.sent)
    assert "No hits yet today" in tg.sent[-1]["text"]


def test_no_ignore_list_skips_binance_spot(monkeypatch):
    ex = Exchange("Binance", {"perp": (["BTCUSDT"], []), "spot": (["AAPLBUSDT"], [])})
    scanner, store, tg = make(monkeypatch, [ex, Exchange("Bybit", {"perp": (["X1USDT"], []),
                                                                     "spot": (["YUSDT"], [])})], ignore=None)
    listings, _, warnings = run(scanner.build_universe())
    assert "AAPLBUSDT" not in {l.symbol for l in listings}
    assert any("Binance spot skipped" in w for w in warnings)


def test_failed_scan_keeps_yesterdays_state(monkeypatch):
    scanner, store, tg = make(monkeypatch, [Exchange("Binance"), Exchange("Bybit")])

    async def scenario():
        await store.record_hit(LevelHit("Binance", "OLDUSDT", "perp", "1d", "bullish", 1, 1.0), "none")
        with pytest.raises(SystemExit):
            await scanner.run_full_scan()
        return await store.get_daily_hits()

    assert [h.symbol for h in run(scenario())] == ["OLDUSDT"] and not tg.sent


def test_dry_run_writes_and_sends_nothing(monkeypatch, capsys):
    ex = Exchange("Binance", {"perp": (["BTCUSDT"], []), "spot": (["ETHUSDT"], [])})
    by = Exchange("Bybit", {"perp": (["X1USDT"], []), "spot": (["YUSDT"], [])})
    scanner, store, tg = make(monkeypatch, [ex, by], dry=True)

    async def scenario():
        await scanner.run_full_scan()
        return await store.redis.keys("*")

    assert run(scenario()) == [] and not tg.sent
    assert "REVERSAL SCAN" in capsys.readouterr().out


def test_no_levels_left_still_shows_todays_hits(monkeypatch):
    scanner, store, tg = make(monkeypatch, [Exchange("Binance")])

    async def scenario():
        await store.record_hit(LevelHit("Binance", "ABCUSDT", "perp", "1d", "bullish", 1, 1.0), "none")
        await scanner.run_price_check()

    run(scenario())
    assert "ABC" in tg.sent[0]["text"] and len(tg.sent) == 1        # no ping: nothing is new


def test_levels_saved_by_the_old_bot_still_work(monkeypatch):
    daily = [candle(101, 99, TODAY)]
    scanner, store, tg = make(monkeypatch, [Exchange("Binance", daily={"ABCUSDT": daily})])
    old = ('{"exchange":"Binance","symbol":"ABCUSDT","market":"perp","interval":"1d","price":100,'
           '"signal_type":"bullish","timestamp":"","hit_timestamp":0.0}')

    async def scenario():
        await store.redis.set("reversal_bot:level:Binance:ABCUSDT:1d", old)
        await store.redis.set("reversal_bot:message_ids", "[7]")
        await scanner.run_price_check()
        return await store.get_daily_hits(), await store.get_levels()

    hits, levels = run(scenario())
    assert [h.symbol for h in hits] == ["ABCUSDT"] and not levels and tg.edited == [7]


def test_full_scan_reports_a_late_touch_before_resetting(monkeypatch):
    wick = [candle(101, 101, TODAY, lo=100.7), candle(102, 101, TODAY - DAY_MS, lo=99.8)]
    ex = Exchange("Binance", {"perp": (["ABCUSDT"], []), "spot": (["ETHUSDT"], [])}, {"ABCUSDT": wick})
    by = Exchange("Bybit", {"perp": (["X1USDT"], []), "spot": (["YUSDT"], [])})
    scanner, store, tg = make(monkeypatch, [ex, by])

    async def scenario():
        await store.save_levels([LevelHit("Binance", "ABCUSDT", "perp", "1d", "bullish", 100,
                                          formed=TODAY - DAY_MS)])
        await scanner.run_full_scan()

    run(scenario())
    texts = [m["text"] for m in tg.sent]
    assert "ABC" in texts[0] and "1 new hit" in texts[1] and "REVERSAL SCAN" in texts[2]
