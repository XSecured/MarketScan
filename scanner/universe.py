"""Which symbols get scanned: the ignore list and the one-entry-per-coin merge."""
import logging
import re
from dataclasses import dataclass
from typing import Dict, List, Optional, Set, Tuple

_PREFIX = re.compile(r"^(1000000|100000|10000|1000|1M)(?=[A-Z])")
_SUFFIX = re.compile(r"(?<=[A-Z])(1000)$")
PRICE_TOLERANCE = 0.10
IGNORE_CACHE_SECONDS = 14 * 86_400
# One coin under different tickers. The price check still applies, so a wrong entry cannot merge two coins.
ALIASES = {"RAYSOL": "RAY", "RAYDIUM": "RAY", "PUMPFUN": "PUMP", "BEAMX": "BEAM", "DODOX": "DODO",
           "LUNA2": "LUNA", "NEIROCTO": "NEIRO", "BTTC": "BTT"}


@dataclass(frozen=True)
class Listing:
    exchange: str
    market: str
    symbol: str


def split_multiplier(symbol: str) -> Tuple[str, int]:
    """'1000SHIBUSDT' and 'SHIB1000USDT' -> ('SHIB', 1000)."""
    base = symbol.removesuffix("USDT")
    for pattern in (_PREFIX, _SUFFIX):
        m = pattern.search(base)
        if m:
            mult = 1_000_000 if m.group(1) == "1M" else int(m.group(1))
            return pattern.sub("", base), mult
    return base, 1


def merge_listings(listings: List[Listing], prices: Dict[Listing, float]):
    """Keeps the first listing of each coin (input order = priority).
    The identical symbol is always the same coin, as in the original bot. A different spelling
    (1000X, or an alias) merges only if its price per coin matches one already seen.
    Returns (kept, dropped_duplicates, kept_apart)."""
    seen: Dict[str, List[Optional[float]]] = {}      # coin -> per-coin prices seen
    symbols: Set[str] = set()
    kept, dropped, apart = [], [], []
    for item in listings:
        base, mult = split_multiplier(item.symbol)
        coin = ALIASES.get(base, base)
        price = prices.get(item)
        per_coin = price / mult if price else None
        others = seen.get(coin)
        duplicate = others is not None and (item.symbol in symbols or any(
            per_coin is None or o is None or abs(per_coin - o) <= PRICE_TOLERANCE * o for o in others))
        symbols.add(item.symbol)
        if duplicate:
            dropped.append(item)
            if per_coin is not None:
                others.append(per_coin)
            continue
        if others is not None:
            apart.append(f"{item.exchange}:{item.symbol}")
        seen.setdefault(coin, []).append(per_coin)
        kept.append(item)
    return kept, dropped, apart


def parse_ignore_list(text: str) -> Set[str]:
    lines = (line.strip().upper() for line in text.splitlines())
    return {s for s in lines if re.fullmatch(r"\w+USDT", s)}


def is_sane(symbols: Set[str]) -> bool:
    """Refuses an empty or broken list, and one that would hide the majors."""
    return len(symbols) >= 20 and not symbols & {"BTCUSDT", "ETHUSDT"}


async def load_ignore_list(session, url: str, store) -> Tuple[Optional[Set[str]], str]:
    """Live list, else the last good copy, else None."""
    try:
        async with session.get(url, timeout=_timeout(20)) as resp:
            if resp.status == 200:
                symbols = parse_ignore_list(await resp.text())
                if is_sane(symbols):
                    await store.set_json("ignore_list", sorted(symbols), IGNORE_CACHE_SECONDS)
                    return symbols, "live"
                logging.error("Ignore list rejected: %d usable symbols", len(symbols))
            else:
                logging.error("Ignore list HTTP %s", resp.status)
    except Exception as e:
        logging.error("Ignore list fetch failed: %s", type(e).__name__)
    cached = await store.get_json("ignore_list")
    return (set(cached), "cache") if cached else (None, "none")


def _timeout(seconds: float):
    import aiohttp
    return aiohttp.ClientTimeout(total=seconds)
