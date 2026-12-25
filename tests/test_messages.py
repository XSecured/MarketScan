import re

from telegram.error import BadRequest, NetworkError

from scanner import messages
from scanner.signals import LevelHit, LowMovementHit

from .helpers import run

NOW = 1_798_113_600.0      # a fixed instant


def level(symbol, tf="1d", side="bullish", ex="Binance", price=1.5, at=0.0):
    return LevelHit(ex, symbol, "perp", tf, side, price, at)


def test_huge_report_is_split_with_balanced_tags_and_nothing_lost():
    results = [level(f"COIN{i:04d}USDT", tf, side, ex) for i in range(600)
               for tf, side, ex in [("1d", "bullish", "Binance"), ("1w", "bearish", "Bybit")]]
    chunks = messages.scan_report(results, [], 1200, 99, [], NOW)
    assert len(chunks) > 1
    for c in chunks:
        assert messages.tg_len(c) <= 4000
        assert c.count("<blockquote expandable>") == c.count("</blockquote>")
        assert c.count("<b>") == c.count("</b>")
        assert len(re.findall(r"<b>|<blockquote", c)) <= 100
    text = "".join(chunks)
    assert all(f"COIN{i:04d}" in text for i in range(600))


def test_report_sections_and_squeeze():
    squeeze = [LowMovementHit("Binance", f"S{i}USDT", "spot", "1d", i / 100) for i in range(13)]
    text = messages.scan_report([level("ARBUSDT", "3M"), level("BTCUSDT")], squeeze, 2, 100,
                                ["Bybit spot symbol list failed"], NOW)[0]
    assert text.index("3 MONTH") < text.index("DAILY") < text.index("SQUEEZE")
    assert "+3 more" in text and "⚠️ Bybit spot" in text and "http" not in text


def test_formatting():
    assert messages.fmt_price(4.16e-06) == "0.00000416"
    assert messages.fmt_price(103456.78) == "103456.78"
    assert messages.fmt_price(8.0) == "8"
    assert messages.name("USDTBUSDT") == "USDTB"
    assert messages.name("A<BUSDT") == "A&lt;B"


def test_board_is_grouped_and_newest_first_inside_a_group():
    hits = [level("OLDUSDT", at=NOW - 7200), level("FRESHUSDT", at=NOW), level("MIDUSDT", at=NOW - 3600),
            level("WKUSDT", "1w", "bearish", at=NOW), level("BYBUSDT", ex="Bybit", at=NOW - 60)]
    text = messages.board(hits, NOW)[0]
    order = ["5 today · 2 new", "NEW</b>", "BINANCE", "WEEKLY", "Bear", "WK ·", "DAILY", "Bull", "FRESH ·",
             "EARLIER", "BINANCE", "MID ·", "OLD ·", "BYBIT", "BYB ·"]
    at = 0
    for piece in order:
        at = text.index(piece, at) + len(piece)
    rows = [l for l in text.splitlines() if " · 1.5" in l]
    assert len(rows) == 5 and not any(e in l for l in rows for e in "🍏🔻🌕🌑")
    assert "No hits yet today" in messages.board([], NOW)[0]


def test_a_split_message_repeats_its_headings():
    hits = [level(f"C{i:04d}USDT", "1w", "bearish", "Bybit", at=NOW - 60) for i in range(700)]
    chunks = messages.board(hits, NOW)
    assert len(chunks) > 2
    for c in chunks:
        assert all(h in c for h in ("BYBIT", "WEEKLY", "Bear")) and messages.tg_len(c) <= 4000
        assert not c.endswith("</b>")
    assert sum(c.count(" · 1.5 · ") for c in chunks) == 700
    report = messages.scan_report([level(f"LONGCOINNAME{i:04d}USDT") for i in range(900)], [], 900, 100, [], NOW)
    assert len(report) > 2 and all("BINANCE" in c and "Bull" in c for c in report if "LONGCOINNAME" in c)


def test_ping():
    text = messages.ping([level(f"C{i}USDT", at=NOW) for i in range(20)], NOW)
    assert "20 new hits" in text and "+5 more" in text
    assert "1 new hit</b>" in messages.ping([level("BTCUSDT", at=NOW)], NOW)


class FakeBot:
    def __init__(self, edit_error=None):
        self.edit_error, self.sent, self.deleted, self.edited = edit_error, [], [], []

    async def send_message(self, **kw):
        self.sent.append(kw)
        return type("M", (), {"message_id": 100 + len(self.sent)})()

    async def edit_message_text(self, **kw):
        if self.edit_error:
            raise self.edit_error
        self.edited.append(kw["message_id"])

    async def delete_message(self, **kw):
        self.deleted.append(kw["message_id"])


def sync(bot, chunks, previous):
    return run(messages.Messenger(bot, "c").sync(chunks, previous))


def test_unchanged_or_network_error_never_duplicates():
    for error in (BadRequest("Message is not modified"), NetworkError("boom")):
        bot = FakeBot(error)
        assert sync(bot, ["x"], [1]) == [1] and not bot.sent


def test_deleted_message_is_sent_again():
    bot = FakeBot(BadRequest("Message to edit not found"))
    assert sync(bot, ["x"], [1]) == [101]


def test_shrinking_board_removes_the_leftover():
    bot = FakeBot()
    assert sync(bot, ["x"], [1, 2, 3]) == [1] and bot.deleted == [2, 3]
