"""The signal logic copied verbatim from the original marketscan.py. Do not edit."""


def floats_are_equal(a: float, b: float, rel_tol: float = 0.003) -> bool:
    return abs(a - b) <= rel_tol * ((a + b) / 2.0)

def check_reversal(candles):
    """Analyzes 3 candles. Expects Index 0 = Newest."""
    if len(candles) < 3: return None, None
    last_closed = candles[1]
    second_last_closed = candles[2]
    if floats_are_equal(second_last_closed.close, last_closed.open):
        equal_price = second_last_closed.close
        second_last_is_red = second_last_closed.close < second_last_closed.open
        second_last_is_green = second_last_closed.close > second_last_closed.open
        last_is_green = last_closed.close > last_closed.open
        last_is_red = last_closed.close < last_closed.open
        if second_last_is_red and last_is_green:
            return equal_price, "bullish"
        elif second_last_is_green and last_is_red:
            return equal_price, "bearish"
    return None, None

def current_candle_touched_price(candles, price: float) -> bool:
    if not candles: return False
    curr = candles[0]
    return curr.low <= price <= curr.high

def check_low_movement(candles, threshold_percent: float = 1.0):
    if len(candles) < 2: return None
    last = candles[1]
    if last.open == 0: return None
    move_pct = abs((last.close - last.open) / last.open) * 100
    if move_pct < threshold_percent:
        return move_pct
    return None

def scan(data):
    reversals, low = [], None
    for interval in ["1M", "1w", "1d"]:
        candles = data[interval]
        price, sig = check_reversal(candles)
        if price and sig:
            if not current_candle_touched_price(candles, price):
                reversals.append((interval, sig, price))
        if interval == "1d":
            low = check_low_movement(candles, threshold_percent=1.0)
    return reversals, low
