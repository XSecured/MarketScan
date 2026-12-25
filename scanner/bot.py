"""The two runs: daily full scan and hourly price check."""
import asyncio
import logging
import time
from collections import defaultdict

import aiohttp

from . import messages
from .config import IGNORED_SYMBOLS, Config
from .net import TEST_CONCURRENCY, BinanceClient, BybitClient, ProxyPool
from .signals import (LevelHit, LowMovementHit, aggregate, check_low_movement, check_reversal,
                      current_candle_touched_price, days_needed, level_touched)
from .state import NullStore, RedisStore
from .universe import Listing, load_ignore_list, merge_listings

SCAN_LIMITS = (("1M", 9), ("1w", 3), ("1d", 3))     # 9 months always covers 3 quarters
MARKETS = (("Binance", "perp"), ("Binance", "spot"), ("Bybit", "perp"), ("Bybit", "spot"))  # priority
PING_TTL = 172_800
PROXY_TTL = 21_600


class ScanFailed(SystemExit):
    """Exit code 1, so GitHub marks the run red. Yesterday's state is left alone."""
    def __init__(self, reason: str):
        logging.error("Scan failed: %s", reason)
        super().__init__(1)


class MarketScanBot:
    def __init__(self, cfg, store, messenger, clients, session):
        self.cfg, self.db, self.tg, self.session = cfg, store, messenger, session
        self.clients = {c.name: c for c in clients}
        self.peg_like: list = []

    # --- which coins ------------------------------------------------------

    async def _symbol_list(self, exchange: str, market: str):
        for attempt in range(5):
            try:
                result = await self.clients[exchange].symbols(market)
                if result and result[0]:
                    return result
            except Exception as e:
                logging.warning("%s %s list error: %r", exchange, market, e)
            await asyncio.sleep(0.5 * (attempt + 1))
        return None

    async def _prices(self, exchange: str, market: str) -> dict:
        try:
            return await self.clients[exchange].prices(market)
        except Exception as e:
            logging.warning("%s %s prices failed, merging by name: %r", exchange, market, e)
            return {}

    async def build_universe(self):
        """(listings to scan, filtered-out keys, warnings)"""
        lists = await asyncio.gather(*(self._symbol_list(*m) for m in MARKETS))
        ignore, source = await load_ignore_list(self.session, self.cfg.ignore_list_url, self.db)
        warnings = ["Ignore list is down, using the saved copy"] if source == "cache" else []
        listings, excluded = [], set()
        for (exchange, market), result in zip(MARKETS, lists):
            if result is None:
                warnings.append(f"{exchange} {market} symbol list failed")
                continue
            crypto, not_crypto = result
            excluded |= {(exchange, market, s) for s in not_crypto}
            if (exchange, market) == ("Binance", "spot") and ignore is None:
                warnings.append("No ignore list, Binance spot skipped to keep stocks out")
                continue
            removed = []
            for s in crypto:
                if not s.endswith("USDT"):
                    continue
                if s in IGNORED_SYMBOLS or (exchange == "Binance" and s in (ignore or ())):
                    removed.append(s)
                    excluded.add((exchange, market, s))
                else:
                    listings.append(Listing(exchange, market, s))
            logging.info("%s %s: ignore lists removed %d: %s", exchange, market, len(removed), " ".join(removed))
            logging.info("%s %s: exchange label removed %d: %s", exchange, market,
                         len(not_crypto), " ".join(not_crypto))
        tables = dict(zip(MARKETS, await asyncio.gather(*(self._prices(*m) for m in MARKETS))))
        prices = {l: tables[(l.exchange, l.market)].get(l.symbol) for l in listings}
        kept, dropped, splits = merge_listings(listings, prices)
        excluded |= {(l.exchange, l.market, l.symbol) for l in dropped}
        logging.info("Coins: %d kept, %d duplicates merged", len(kept), len(dropped))
        if splits:
            logging.info("Looks like the same coin but the price differs, kept both: %s", " ".join(splits))
        return kept, excluded, warnings

    # --- full scan --------------------------------------------------------

    async def scan_symbol(self, listing: Listing):
        client = self.clients[listing.exchange]
        fetched = await asyncio.gather(*(client.klines(listing.symbol, i, listing.market, n)
                                         for i, n in SCAN_LIMITS), return_exceptions=True)
        levels, squeeze, loaded = [], None, 0
        for (interval, _), candles in zip(SCAN_LIMITS, fetched):
            if isinstance(candles, BaseException) or not candles:
                continue
            loaded += 1
            views = [(interval, candles)]
            if interval == "1M":
                views.append(("3M", aggregate(candles, "3M")))
            for tf, view in views:
                price, side = check_reversal(view)
                if price and side and not current_candle_touched_price(view, price):
                    levels.append(LevelHit(listing.exchange, listing.symbol, listing.market, tf, side, price,
                                           formed=view[0].open_time))
            if interval == "1d":
                move = check_low_movement(candles, threshold_percent=1.0)
                if move is not None:
                    squeeze = LowMovementHit(listing.exchange, listing.symbol, listing.market, interval, move)
                if len(candles) > 1:
                    c = candles[1]
                    if 0.98 <= c.close <= 1.02 and (c.high - c.low) / c.close < 0.005:
                        self.peg_like.append(listing.symbol)
        return levels, squeeze, loaded

    async def close_out(self):
        """Before the daily reset: clear the old ping and catch touches since the last check."""
        ping_id = await self.db.get_json("ping_id")
        if ping_id:
            await self.tg.delete(ping_id)
            await self.db.delete("ping_id")
        try:
            await self.run_price_check(only_if_new=True)
        except Exception:
            logging.exception("Closing price check failed")

    async def run_full_scan(self):
        logging.info("Starting FULL market scan")
        listings, excluded, warnings = await self.build_universe()
        if not listings:
            raise ScanFailed("no symbols")
        if not self.cfg.dry_run:
            logging.info("Purged %d saved levels of filtered coins", await self.db.purge_levels(excluded))
            await self.close_out()

        results, squeeze, loaded = [], [], 0
        for i, future in enumerate(asyncio.as_completed([self.scan_symbol(l) for l in listings]), 1):
            try:
                levels, low, count = await future
            except Exception:
                logging.exception("Symbol scan failed")
                continue
            results += levels
            squeeze += [low] if low else []
            loaded += count
            if i % 200 == 0:
                logging.info("Scanned %d/%d", i, len(listings))
        if not loaded:
            raise ScanFailed("no candles")
        total = len(listings) * len(SCAN_LIMITS)
        logging.info("Candle requests loaded: %d/%d. Levels: %d", loaded, total, len(results))
        if self.peg_like:
            logging.info("Look like stablecoins but are not ignored: %s", " ".join(sorted(self.peg_like)))

        now = float(int(time.time()))
        chunks = messages.scan_report(results, squeeze, len(listings), loaded * 100 // total,
                                      warnings, now, self.cfg.max_tg_chars)
        if self.cfg.dry_run:
            print("\n\n----- next message -----\n\n".join(chunks))
            return
        # Reset the day only now that there is something to replace it with.
        await self.db.save_levels(results)
        await self.db.clear_daily_hits()
        for chunk in chunks:
            await self.tg.send(chunk)
            await asyncio.sleep(0.5)
        await self.db.save_message_ids(await self.tg.sync(messages.board([], now), []))

    # --- hourly price check -----------------------------------------------

    async def _check_coin(self, coin, rows, now_ms):
        exchange, market, symbol = coin
        limit = max(days_needed(level.interval, level.formed, now_ms) for _, level in rows)
        daily = await self.clients[exchange].klines(symbol, "1d", market, limit)
        return [(key, level) for key, level in rows if daily and
                level_touched(daily, level.level_price, level.interval, level.formed, now_ms)]

    async def run_price_check(self, only_if_new: bool = False):
        stamp = float(int(time.time()))
        now_ms = int(stamp * 1000)
        coins = defaultdict(list)
        for key, data in await self.db.get_levels():
            coins[(data["exchange"], data["market"], data["symbol"])].append((key, LevelHit.from_dict(data)))
        found = await asyncio.gather(*(self._check_coin(c, rows, now_ms) for c, rows in coins.items()),
                                     return_exceptions=True)
        new, errors = [], 0
        for item in found:
            if isinstance(item, BaseException):
                errors += 1
                logging.warning("Check failed: %r", item)
                continue
            for key, level in item:
                level.hit_timestamp = stamp
                if await self.db.record_hit(level, key):
                    new.append(level)
        logging.info("Price check: %d levels, %d coins, %d new hits, %d errors, %d failed requests",
                     sum(map(len, coins.values())), len(coins), len(new), errors,
                     sum(c.failed_requests for c in self.clients.values()))

        if only_if_new and not new:
            return
        chunks = messages.board(await self.db.get_daily_hits(), stamp, self.cfg.max_tg_chars)
        ids = await self.tg.sync(chunks, await self.db.get_message_ids())
        await self.db.save_message_ids(ids)
        if new:
            await self.send_ping(new, stamp, ids)

    async def send_ping(self, new, stamp, board_ids):
        """A new message notifies, an edit does not. Only one ping stays in the chat."""
        old = await self.db.get_json("ping_id")
        reply = {"reply_to_message_id": board_ids[0], "allow_sending_without_reply": True} if board_ids else {}
        message_id = await self.tg.send(messages.ping(new, stamp), **reply)
        if not message_id:
            return
        await self.db.set_json("ping_id", message_id, PING_TTL)
        if old:
            await self.tg.delete(old)


async def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)      # its INFO lines print the bot token
    cfg = Config()
    if not cfg.dry_run and not (cfg.telegram_token and cfg.chat_id):
        logging.error("Missing Telegram env vars")
        raise SystemExit(1)
    store = NullStore() if cfg.dry_run else RedisStore.from_url(cfg.redis_url)
    try:
        connector = aiohttp.TCPConnector(limit=TEST_CONCURRENCY, ttl_dns_cache=300)
        async with aiohttp.ClientSession(connector=connector) as session:
            pool = ProxyPool()
            if cfg.proxy_url:
                await pool.populate(cfg.proxy_url, session, await store.get_json("proxies") or [])
            else:
                logging.warning("No proxy URL, connecting directly")
            clients = [BinanceClient(session, pool, cfg), BybitClient(session, pool, cfg)]
            bot = None
            if not cfg.dry_run:
                from telegram import Bot
                bot = Bot(token=cfg.telegram_token)
            scanner = MarketScanBot(cfg, store, messages.Messenger(bot, cfg.chat_id), clients, session)
            if cfg.run_mode == "price_check" and not cfg.dry_run:
                await scanner.run_price_check()
            else:
                await scanner.run_full_scan()
            if cfg.proxy_url:
                await store.set_json("proxies", pool.export(), PROXY_TTL)   # after evictions
    finally:
        await store.close()
