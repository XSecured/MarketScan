import pytest

from scanner.bot import MarketScanBot
from scanner.signals import DAY_MS, aggregate, days_needed, level_touched, period_start
from scanner.universe import Listing

from .helpers import candle, ms, run


def test_period_start():
    t = ms(2026, 12, 24, 15)
    assert period_start(t, "1d") == ms(2026, 12, 24)
    assert period_start(t, "1w") == ms(2026, 12, 21)          # Monday
    assert period_start(t, "1M") == ms(2026, 12, 1)
    assert period_start(t, "3M") == ms(2026, 10, 1)
    with pytest.raises(ValueError):
        period_start(t, "4h")


def test_quarters_across_a_year_boundary():
    months = [(2027, 1, 9, 9.5), (2026, 12, 8, 9), (2026, 11, 7, 8), (2026, 10, 6, 7), (2026, 9, 5, 6),
              (2026, 8, 4, 5), (2026, 7, 3, 4), (2026, 6, 2, 3), (2026, 5, 1, 2)]
    q = aggregate([candle(o, c, ms(y, m, 1)) for y, m, o, c in months], "3M")
    assert [x.open_time for x in q] == [ms(2027, 1, 1), ms(2026, 10, 1), ms(2026, 7, 1), ms(2026, 4, 1)]
    assert (q[1].open, q[1].close, q[1].high, q[1].low) == (6, 9, 9, 6)
    assert (q[2].open, q[2].close) == (3, 6)


def test_scan_finds_a_3_month_signal():
    # Q2 red to 100, Q3 green from 100, Q4 so far stays above 100
    months = [(12, 130, 131), (11, 125, 130), (10, 120, 125), (9, 110, 120), (8, 105, 110), (7, 100, 105),
              (6, 110, 100), (5, 115, 110), (4, 120, 115)]
    data = [candle(o, c, ms(2026, m, 1)) for m, o, c in months]

    class Fake:
        name = "Binance"

        async def klines(self, s, interval, m, limit):
            return data[:limit] if interval == "1M" else []

    bot = MarketScanBot(None, None, None, [Fake()], None)
    levels, _, _ = run(bot.scan_symbol(Listing("Binance", "perp", "XUSDT")))
    hit = [l for l in levels if l.interval == "3M"]
    assert [(h.signal_type, h.level_price, h.formed) for h in hit] == [("bullish", 100, ms(2026, 10, 1))]


def test_wick_just_before_the_daily_close_is_caught():
    d, next_day = ms(2026, 12, 23), ms(2026, 12, 24)
    daily = [candle(101, 101.5, next_day, lo=100.7), candle(102, 101, d, lo=99.8)]
    now = next_day + 5 * 60_000
    assert level_touched(daily, 100, "1d", d, now)
    assert not level_touched(daily, 100, "1d", 0, now)        # what the old bot did


def test_the_candle_that_formed_the_level_does_not_count():
    d = ms(2026, 12, 23)
    daily = [candle(102, 103, d, lo=101), candle(100, 102, d - DAY_MS, lo=99)]
    assert not level_touched(daily, 100, "1d", d, d + 3_600_000)


def test_days_needed_stays_in_the_cheapest_binance_weight():
    for month in (1, 4, 7, 10):
        formed = ms(2026, month, 1)
        for extra in range(0, 96):                             # a quarter plus the 3 day TTL
            assert days_needed("3M", formed, formed + extra * DAY_MS) <= 99
    assert days_needed("1d", 0, ms(2026, 12, 24, 1)) == 2
