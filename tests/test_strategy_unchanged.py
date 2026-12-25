"""Proof that the 1M, 1W, 1D and squeeze results are the same as before."""
import random

from scanner.bot import MarketScanBot
from scanner.signals import DAY_MS, Candle, aggregate, level_touched
from scanner.universe import Listing

from . import baseline
from .helpers import ms, run

MONTHS = [ms(2026, m, 1) for m in range(12, 3, -1)]     # newest first


def series(rng, n, times):
    price, out = 100.0, []
    for _ in range(n):
        o = price if rng.random() < 0.9 else price * (1 + rng.uniform(-.02, .02))
        c = o * (1 + rng.choice([-1, 1]) * rng.choice([0.002, 0.03, 0.08]))
        out.append((o, max(o, c) * (1 + rng.random() * .02), min(o, c) * (1 - rng.random() * .02), c))
        price = c
    return [Candle(*v, t) for v, t in zip(reversed(out), times)]


class Fake:
    name = "Binance"
    data: dict

    async def klines(self, symbol, interval, market, limit):
        return self.data[interval][:limit]


def test_scan_matches_original_on_random_charts():
    rng, fake, signals = random.Random(7), Fake(), 0
    bot = MarketScanBot(None, None, None, [fake], None)

    async def check():
        nonlocal signals
        for _ in range(3000):
            weekly = [ms(2026, 12, 21) - i * 7 * DAY_MS for i in range(3)]
            daily = [ms(2026, 12, 24) - i * DAY_MS for i in range(3)]
            fake.data = {"1M": series(rng, 9, MONTHS), "1w": series(rng, 3, weekly), "1d": series(rng, 3, daily)}
            levels, squeeze, loaded = await bot.scan_symbol(Listing("Binance", "perp", "XUSDT"))
            expected, low = baseline.scan({k: v[:3] for k, v in fake.data.items()})
            assert sorted((l.interval, l.signal_type, l.level_price)
                          for l in levels if l.interval != "3M") == sorted(expected)
            assert (squeeze.movement_percent if squeeze else None) == low
            assert loaded == 3
            signals += len(expected)

    run(check())
    assert signals > 500                 # the comparison exercised real signals


def test_daily_based_check_matches_live_candle_check():
    rng = random.Random(11)
    for _ in range(1000):
        times = [ms(2026, 12, 24) - i * DAY_MS for i in range(40)]
        daily = series(rng, 40, times)
        for tf in ("1d", "1w", "1M"):
            live = aggregate(daily, tf)[0]
            price = rng.uniform(live.low * .9, live.high * 1.1)
            assert level_touched(daily, price, tf, 0, times[0]) == \
                baseline.current_candle_touched_price([live], price)
