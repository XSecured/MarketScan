"""Proxies and exchange REST clients."""
import asyncio
import logging
import random
import time
from collections import Counter
from typing import Iterable, List, Optional
from urllib.parse import unquote, urlsplit

import aiohttp

from .signals import Candle

HEALTH_URLS = {
    "api.binance.com": "https://api.binance.com/api/v3/time",
    "fapi.binance.com": "https://fapi.binance.com/fapi/v1/time",
    "api.bybit.com": "https://api.bybit.com/v5/market/time",
}
TEST_CONCURRENCY = 100               # must not exceed the connector limit
BYBIT_CRYPTO_TYPES = {"", "innovation", "adventure"}


class ProxyPool:
    def __init__(self, target: int = 25, max_failures: int = 3, keep_at_least: int = 3):
        self.target, self.max_failures, self.keep_at_least = target, max_failures, keep_at_least
        self.good: dict = {}             # proxy -> set of hosts it works for
        self.fails: Counter = Counter()
        self._turn: Counter = Counter()

    def has_any(self) -> bool:
        return any(self.good.values())

    def _for(self, host: str) -> list:
        return [p for p, hosts in self.good.items() if host in hosts]

    def get(self, host: str) -> Optional[str]:
        candidates = self._for(host)
        if not candidates:
            return None
        self._turn[host] += 1
        return candidates[self._turn[host] % len(candidates)]

    def ok(self, proxy: Optional[str], host: str):
        self.fails.pop((proxy, host), None)

    def fail(self, proxy: Optional[str], host: str):
        if not proxy:
            return
        self.fails[(proxy, host)] += 1
        # Never drain the pool on timeouts alone: a direct call would be geo-blocked.
        if self.fails[(proxy, host)] >= self.max_failures and len(self._for(host)) > self.keep_at_least:
            self.ban(proxy, host)

    def ban(self, proxy: Optional[str], host: str):
        if proxy in self.good:
            self.good[proxy].discard(host)

    def export(self) -> list:
        return [p for p, hosts in self.good.items() if hosts]

    def _enough(self, per_host: int) -> bool:
        complete = sum(len(h) == len(HEALTH_URLS) for h in self.good.values())
        return complete >= per_host or all(len(self._for(h)) >= per_host for h in HEALTH_URLS)

    async def _test(self, proxy: str, session) -> tuple:
        hosts = set()
        for host, url in HEALTH_URLS.items():
            try:
                async with session.get(url, proxy=proxy, timeout=aiohttp.ClientTimeout(total=5)) as r:
                    if r.status == 200:
                        hosts.add(host)
            except Exception:
                if not hosts:
                    break              # dead proxy, do not spend 10 more seconds on it
        return proxy, hosts

    async def _validate(self, proxies: List[str], session, per_host: int, deadline: float):
        sem = asyncio.Semaphore(TEST_CONCURRENCY)

        async def guarded(p):
            async with sem:
                return await self._test(p, session)

        tasks = [asyncio.create_task(guarded(p)) for p in proxies]
        try:
            for future in asyncio.as_completed(tasks):
                proxy, hosts = await future
                if hosts:
                    self.good[proxy] = hosts
                if self._enough(per_host) or time.monotonic() > deadline:
                    break
        finally:
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def populate(self, url: str, session, cached: Iterable[str] = ()):
        deadline = time.monotonic() + 90
        cached = list(cached or [])
        if cached:
            await self._validate(cached, session, self.target, deadline)
            if self._enough(10):
                logging.info("Proxy pool ready from cache: %d", len(self.export()))
                return
        try:
            async with session.get(url, timeout=aiohttp.ClientTimeout(total=20)) as resp:
                resp.raise_for_status()
                lines = (await resp.text()).splitlines()
        except Exception as e:
            logging.error("Proxy list fetch failed: %s", type(e).__name__)   # URL is a secret
            return
        fresh = [l.strip() if "://" in l else f"http://{l.strip()}" for l in lines if l.strip()]
        fresh = [p for p in fresh if p not in cached]
        random.shuffle(fresh)
        await self._validate(fresh, session, self.target, deadline)
        logging.info("Proxy pool: %d working (%s)", len(self.export()),
                     ", ".join(f"{h}={len(self._for(h))}" for h in HEALTH_URLS))


class ExchangeClient:
    name = ""

    def __init__(self, session, proxies: ProxyPool, cfg):
        self.session, self.proxies, self.cfg = session, proxies, cfg
        self.sem = asyncio.Semaphore(cfg.max_concurrency if proxies.has_any() else 5)
        self.blocked: set = set()        # hosts that refused a direct connection
        self.failed_requests = 0

    def api_error(self, data) -> Optional[str]:
        return None

    async def _request(self, url: str, params: dict = None, timeout: float = None):
        host = urlsplit(url).netloc
        for attempt in range(self.cfg.max_retries):
            if host in self.blocked:
                break
            proxy = self.proxies.get(host)
            status, data, retry_after = 0, None, None
            try:
                async with self.sem:
                    async with self.session.get(
                            url, params=params, proxy=proxy,
                            timeout=aiohttp.ClientTimeout(total=timeout or self.cfg.request_timeout)) as resp:
                        status, retry_after = resp.status, resp.headers.get("Retry-After")
                        if status == 200:
                            data = await resp.json(content_type=None)
            except Exception:
                status = 0
            wait = 0.5 * attempt                 # every sleep happens outside the semaphore
            if status == 200 and data is not None:
                error = self.api_error(data)
                if error is None:
                    self.proxies.ok(proxy, host)
                    return data
                if error == "fatal":
                    break
                if error == "rate":
                    wait = 2
            elif status in (400, 404):
                break                            # bad symbol: retrying cannot help
            elif status in (403, 418, 451):      # banned or geo-blocked IP
                if proxy:
                    self.proxies.ban(proxy, host)
                else:
                    self.blocked.add(host)
                    logging.error("%s refused us with HTTP %s", host, status)
            elif status == 429:
                wait = min(float(retry_after) if (retry_after or "").isdigit() else 2, 10)
            else:
                self.proxies.fail(proxy, host)
            if attempt < self.cfg.max_retries - 1:
                await asyncio.sleep(wait)
        self.failed_requests += 1
        return None


def _candles(rows) -> List[Candle]:
    out = []
    for c in rows:
        try:
            out.append(Candle(float(c[1]), float(c[2]), float(c[3]), float(c[4]), int(c[0])))
        except (ValueError, TypeError, IndexError):
            return []          # a hole would silently shift which candle is "last closed"
    return out


class BinanceClient(ExchangeClient):
    name = "Binance"
    SPOT = "https://api.binance.com/api/v3"
    PERP = "https://fapi.binance.com/fapi/v1"

    def _base(self, market: str) -> str:
        return self.SPOT if market == "spot" else self.PERP

    async def symbols(self, market: str):
        """(crypto_symbols, excluded_non_crypto) or None if the list could not be loaded."""
        data = await self._request(f"{self._base(market)}/exchangeInfo", timeout=self.cfg.list_timeout)
        if not data or "symbols" not in data:
            return None
        crypto, excluded = [], []
        for s in data["symbols"]:
            if s.get("status") != "TRADING" or s.get("quoteAsset") != "USDT":
                continue
            if market == "spot" or s.get("contractType") == "PERPETUAL":
                crypto.append(s["symbol"])
            elif s.get("contractType") == "TRADIFI_PERPETUAL":
                excluded.append(s["symbol"])
        return crypto, excluded

    async def prices(self, market: str) -> dict:
        data = await self._request(f"{self._base(market)}/ticker/price", timeout=self.cfg.list_timeout)
        return {r["symbol"]: float(r["price"]) for r in data or []}

    async def klines(self, symbol: str, interval: str, market: str, limit: int) -> List[Candle]:
        if interval not in ("1d", "1w", "1M"):
            raise ValueError(f"Binance has no {interval!r} candles")
        data = await self._request(f"{self._base(market)}/klines",
                                   {"symbol": symbol, "interval": interval, "limit": limit})
        return _candles(data)[::-1] if isinstance(data, list) else []      # oldest first -> newest first


class BybitClient(ExchangeClient):
    name = "Bybit"
    URL = "https://api.bybit.com/v5/market"
    INTERVALS = {"1M": "M", "1w": "W", "1d": "D"}     # no default: "3M" must fail loudly

    def api_error(self, data) -> Optional[str]:
        code = data.get("retCode", 0)
        if code == 0:
            return None
        if code in (10006, 10018):
            return "rate"
        return "fatal" if code == 10001 else "retry"

    @staticmethod
    def _category(market: str) -> str:
        return "linear" if market == "perp" else "spot"

    async def symbols(self, market: str):
        params = {"category": self._category(market)}
        if market == "perp":
            params["limit"] = 1000
        rows, cursors = [], set()
        while True:
            data = await self._request(f"{self.URL}/instruments-info", params, timeout=self.cfg.list_timeout)
            if not data:
                return None                  # half a list is worse than a retry
            rows += data["result"]["list"]
            cursor = data["result"].get("nextPageCursor")
            if market != "perp" or not cursor or cursor in cursors:
                break
            cursors.add(cursor)
            params = {**params, "cursor": unquote(cursor)}    # aiohttp encodes it again
        crypto, excluded = [], []
        for s in rows:
            if s.get("status") != "Trading" or s.get("quoteCoin") != "USDT":
                continue
            kind = s.get("symbolType") or ""
            (crypto if kind in BYBIT_CRYPTO_TYPES else excluded).append(s["symbol"])
        kinds = Counter(s.get("symbolType") or "" for s in rows)
        logging.info("Bybit %s symbolType counts: %s", market, dict(kinds))
        return crypto, excluded

    async def prices(self, market: str) -> dict:
        data = await self._request(f"{self.URL}/tickers", {"category": self._category(market)},
                                   timeout=self.cfg.list_timeout)
        rows = data["result"]["list"] if data else []
        return {r["symbol"]: float(r["lastPrice"]) for r in rows if r.get("lastPrice")}

    async def klines(self, symbol: str, interval: str, market: str, limit: int) -> List[Candle]:
        data = await self._request(f"{self.URL}/kline", {
            "category": self._category(market), "symbol": symbol,
            "interval": self.INTERVALS[interval], "limit": limit})
        return _candles(data["result"].get("list", [])) if data else []    # already newest first
