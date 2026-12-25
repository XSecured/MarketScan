"""Telegram layouts (HTML) and message handling."""
import asyncio
import html
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from telegram.error import BadRequest, RetryAfter, TelegramError

from .signals import TF_TAG, TIMEFRAMES

LOCAL = timezone(timedelta(hours=3))
EXCHANGES = (("Binance", "🟡"), ("Bybit", "⚫"))
ICON = dict(EXCHANGES)
SIDES = (("bullish", "🟢"), ("bearish", "🔴"))
SIDE = dict(SIDES)
LEGEND = "🟡 Binance   ⚫ Bybit"
TITLES = {"3M": "🗓 <b>3 MONTH</b>", "1M": "📅 <b>MONTHLY</b>", "1w": "📆 <b>WEEKLY</b>", "1d": "☀️ <b>DAILY</b>"}
COLLAPSED = {"1w", "1d"}


def name(symbol: str) -> str:
    return html.escape(symbol.removesuffix("USDT"))


def fmt_price(p: float) -> str:
    s = format(Decimal(repr(float(p))), "f")
    return s.rstrip("0").rstrip(".") if "." in s else s


def tg_len(s: str) -> int:
    return len(s.encode("utf-16-le")) // 2


def clock(ts: float) -> str:
    return datetime.fromtimestamp(ts, LOCAL).strftime("%H:%M") if ts else "--:--"


def day(ts: float) -> str:
    return datetime.fromtimestamp(ts, LOCAL).strftime("%a %d %b")


def wrap(prefix: str, items: list, sep: str = ", ", width: int = 900) -> list:
    """Splits one long list into several lines, so a message can always be split between lines."""
    lines, current = [], prefix
    for item in items:
        if current == prefix:
            current += item
        elif tg_len(current + sep + item) > width:
            lines.append(current)
            current = prefix + item
        else:
            current += sep + item
    if current != prefix:
        lines.append(current)
    return lines


def pack(sections: list, limit: int) -> list:
    """[(title, lines, collapsed)] -> messages under the limit, with every tag closed."""
    chunks, current = [], ""
    for title, lines, collapsed in sections:
        def block(rows):
            body = "\n".join(rows)
            if collapsed:
                body = f"<blockquote expandable>{body}</blockquote>"
            return "\n".join(p for p in (title, body) if p) + "\n\n"

        buffer = []
        for line in lines:
            if tg_len(current + block(buffer + [line])) > limit:
                if buffer:
                    current += block(buffer)
                    buffer = []
                if current.strip():
                    chunks.append(current.rstrip())
                    current = ""
            buffer.append(line)
        if buffer:
            current += block(buffer)
    if current.strip():
        chunks.append(current.rstrip())
    return chunks


def scan_report(results, squeeze, pairs, loaded_pct, warnings, now, limit=4000) -> list:
    bull = sum(r.signal_type == "bullish" for r in results)
    header = [f"📊 <b>REVERSAL SCAN</b> · {day(now)} {clock(now)} (UTC+3)",
              f"{pairs:,} pairs · {loaded_pct}% loaded",
              f"🟢 {bull} bull · 🔴 {len(results) - bull} bear"]
    header += [f"⚠️ {html.escape(w)}" for w in warnings]
    sections = [("", header, False)]
    for tf in TIMEFRAMES:
        lines, count = [], 0
        for exchange, icon in EXCHANGES:
            for side, dot in SIDES:
                names = sorted(name(r.symbol) for r in results
                               if (r.interval, r.exchange, r.signal_type) == (tf, exchange, side))
                lines += wrap(f"{icon}{dot} ", names)
                count += len(names)
        if lines:
            title = TITLES[tf] + (f" · {count}" if tf in COLLAPSED else "")
            sections.append((title, lines, tf in COLLAPSED))
    if not results:
        sections.append(("", ["❌ No reversal signals."], False))
    if squeeze:
        lines = []
        for exchange, icon in EXCHANGES:
            items = sorted((x for x in squeeze if x.exchange == exchange), key=lambda x: x.movement_percent)
            parts = [f"{name(x.symbol)} {x.movement_percent:.2f}%" for x in items[:10]]
            if len(items) > 10:
                parts.append(f"+{len(items) - 10} more")
            lines += wrap(f"{icon} ", parts, sep=" · ")
        sections.append(("💤 <b>SQUEEZE (&lt;1%)</b>", lines, False))
    sections.append(("", [LEGEND], False))
    return pack(sections, limit)


def _order(h):
    return -h.hit_timestamp, TIMEFRAMES.index(h.interval), h.symbol, h.exchange


def _hit_line(h) -> str:
    return (f"{clock(h.hit_timestamp)} {SIDE[h.signal_type]} {name(h.symbol)} · {TF_TAG[h.interval]} · "
            f"{fmt_price(h.level_price)} {ICON.get(h.exchange, '')}")


def board(hits, stamp: float, limit=4000) -> list:
    title = f"⚡ <b>LEVEL HITS</b> · {day(stamp)}"
    if not hits:
        return pack([("", [title, f"No hits yet today · updated {clock(stamp)}"], False)], limit)
    hits = sorted(hits, key=_order)          # newest first
    new = [h for h in hits if h.hit_timestamp == stamp]
    old = [h for h in hits if h.hit_timestamp != stamp]
    sections = [("", [title, f"{len(hits)} today · {len(new)} new · updated {clock(stamp)}"], False),
                ("🆕 <b>NEW</b>", [_hit_line(h) for h in new], False),
                ("<b>EARLIER</b>", [_hit_line(h) for h in old], False),
                ("", [LEGEND], False)]
    return pack(sections, limit)


def ping(new_hits, stamp: float) -> str:
    hits = sorted(new_hits, key=_order)
    lines = [f"⚡ <b>{len(hits)} new hit{'s' if len(hits) != 1 else ''}</b> · {clock(stamp)}"]
    lines += [f"{SIDE[h.signal_type]} {name(h.symbol)} · {TF_TAG[h.interval]}" for h in hits[:15]]
    if len(hits) > 15:
        lines.append(f"+{len(hits) - 15} more")
    return "\n".join(lines)


class Messenger:
    def __init__(self, bot, chat_id):
        self.bot, self.chat_id = bot, chat_id

    async def _call(self, method, **kwargs):
        for attempt in range(3):
            try:
                return await method(chat_id=self.chat_id, **kwargs)
            except RetryAfter as e:
                if attempt == 2:
                    raise
                wait = e.retry_after
                await asyncio.sleep(getattr(wait, "total_seconds", lambda: wait)() + 1)

    async def send(self, text: str, **kwargs):
        try:
            message = await self._call(self.bot.send_message, text=text, parse_mode="HTML", **kwargs)
            return message.message_id
        except TelegramError as e:
            logging.error("Telegram send failed: %s", e)
            return None

    async def delete(self, message_id):
        try:
            await self._call(self.bot.delete_message, message_id=message_id)
        except TelegramError as e:
            logging.warning("Telegram delete failed: %s", e)

    async def sync(self, chunks: list, previous: list) -> list:
        """Makes the chat show `chunks`, editing the `previous` messages where possible."""
        ids = []
        for i, text in enumerate(chunks):
            if i < len(previous):
                try:
                    await self._call(self.bot.edit_message_text, message_id=previous[i],
                                     text=text, parse_mode="HTML")
                    ids.append(previous[i])
                    continue
                except BadRequest as e:
                    reason = str(e).lower()
                    gone = any(s in reason for s in ("not found", "can't be edited", "message_id_invalid"))
                    if not gone:                     # e.g. "not modified": never post a duplicate
                        if "not modified" not in reason:
                            logging.error("Telegram edit failed: %s", e)
                        ids.append(previous[i])
                        continue
                except TelegramError as e:           # network trouble: retry on the next run
                    logging.error("Telegram edit failed: %s", e)
                    ids.append(previous[i])
                    continue
            message_id = await self.send(text)
            if message_id:
                ids.append(message_id)
        for leftover in previous[len(chunks):]:
            await self.delete(leftover)
        return ids
