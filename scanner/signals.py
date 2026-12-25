"""Pure logic: no network, no storage. All times are UTC milliseconds."""
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Tuple

DAY_MS = 86_400_000
TIMEFRAMES = ("3M", "1M", "1w", "1d")          # display and sort order
TF_TAG = {"3M": "3M", "1M": "1M", "1w": "1W", "1d": "1D"}


@dataclass
class Candle:
    open: float
    high: float
    low: float
    close: float
    open_time: int = 0


@dataclass
class LevelHit:
    exchange: str
    symbol: str
    market: str
    interval: str
    signal_type: str
    level_price: float
    hit_timestamp: float = 0.0       # epoch seconds, when the bot detected it
    formed: int = 0                  # open_time of the live candle when the level was found

    def identity(self) -> dict:
        return {"exchange": self.exchange, "symbol": self.symbol, "market": self.market,
                "interval": self.interval, "price": self.level_price, "signal_type": self.signal_type}

    def to_dict(self) -> dict:
        return {**self.identity(), "hit_timestamp": self.hit_timestamp, "formed": self.formed}

    @classmethod
    def from_dict(cls, d: dict) -> "LevelHit":
        return cls(d["exchange"], d["symbol"], d["market"], d["interval"], d["signal_type"], d["price"],
                   d.get("hit_timestamp", 0.0), d.get("formed", 0))


@dataclass
class LowMovementHit:
    exchange: str
    symbol: str
    market: str
    interval: str
    movement_percent: float


# --- strategy, unchanged from the original marketscan.py ------------------

def floats_are_equal(a: float, b: float, rel_tol: float = 0.003) -> bool:
    return abs(a - b) <= rel_tol * ((a + b) / 2.0)


def check_reversal(candles: List[Candle]) -> Tuple[Optional[float], Optional[str]]:
    """Index 0 = newest (live), 1 = last closed, 2 = the one before."""
    if len(candles) < 3:
        return None, None
    last, prev = candles[1], candles[2]
    if floats_are_equal(prev.close, last.open):
        if prev.close < prev.open and last.close > last.open:
            return prev.close, "bullish"
        if prev.close > prev.open and last.close < last.open:
            return prev.close, "bearish"
    return None, None


def current_candle_touched_price(candles: List[Candle], price: float) -> bool:
    if not candles:
        return False
    return candles[0].low <= price <= candles[0].high


def check_low_movement(candles: List[Candle], threshold_percent: float = 1.0) -> Optional[float]:
    if len(candles) < 2:
        return None
    last = candles[1]
    if last.open == 0:
        return None
    move = abs((last.close - last.open) / last.open) * 100
    return move if move < threshold_percent else None


# --- periods --------------------------------------------------------------

def period_start(ts_ms: int, interval: str) -> int:
    d = datetime.fromtimestamp(ts_ms / 1000, timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
    if interval == "1w":
        d -= timedelta(days=d.weekday())
    elif interval == "1M":
        d = d.replace(day=1)
    elif interval == "3M":
        d = d.replace(month=(d.month - 1) // 3 * 3 + 1, day=1)
    elif interval != "1d":
        raise ValueError(f"unknown interval {interval!r}")
    return int(d.timestamp() * 1000)


def aggregate(candles: List[Candle], interval: str) -> List[Candle]:
    """Builds bigger candles from smaller ones. Input and output are newest first."""
    out: List[Candle] = []
    for c in reversed(candles):
        start = period_start(c.open_time, interval)
        if out and out[-1].open_time == start:
            big = out[-1]
            big.high, big.low, big.close = max(big.high, c.high), min(big.low, c.low), c.close
        else:
            out.append(Candle(c.open, c.high, c.low, c.close, start))
    return out[::-1]


def days_needed(interval: str, formed: int, now_ms: int) -> int:
    """Daily candles required to check a level of this timeframe."""
    start = period_start(now_ms, interval)
    if formed:
        start = min(start, formed)
    return max(2, (period_start(now_ms, "1d") - start) // DAY_MS + 1)


def level_touched(daily: List[Candle], price: float, interval: str, formed: int, now_ms: int) -> bool:
    """True if any candle of this timeframe since the level was found contains the price.
    Levels saved before `formed` existed only look at the live candle, as before."""
    first = formed or period_start(now_ms, interval)
    return any(p.open_time >= first and p.low <= price <= p.high for p in aggregate(daily, interval))
