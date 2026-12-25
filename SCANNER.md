# Market scanner

Daily full scan finds reversal levels on 3M, 1M, 1W and 1D candles (Binance and Bybit, crypto only).
Hourly price check reports which levels price has come back to.

## Run

    pip install -r requirements.txt
    RUN_MODE=full_scan python marketscan.py       # or price_check
    DRY_RUN=true python marketscan.py             # prints the scan; no Redis writes, no Telegram

Env: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `REDIS_URL`, `PROXY_LIST_URL`, `IGNORE_LIST_URL` (optional).
On GitHub, "Run workflow" has a `dry_run` input.

## Layout

| File | What it holds |
|---|---|
| `scanner/signals.py` | strategy and candle math, no I/O |
| `scanner/universe.py` | ignore list, one entry per coin |
| `scanner/config.py` | settings and stablecoin ignores |
| `scanner/net.py` | proxies, Binance and Bybit clients |
| `scanner/state.py` | Redis |
| `scanner/messages.py` | Telegram layouts and sending |
| `scanner/bot.py` | the two runs |

## Rules worth knowing

- Stocks: Bybit by its `symbolType` label, Binance perps by `contractType`, Binance spot by the ignore list.
  If the list is unreachable the last copy is used; with no copy at all, Binance spot is skipped and the report says so.
- One entry per coin: `1000SHIB`, `SHIB1000` and `SHIB` merge. Priority: Binance perp, Binance spot,
  Bybit perp, Bybit spot. The identical symbol always merges. A different spelling (`1000X`, or an alias such as `RAYSOL`)
  merges only if the price per coin is within 10%.
- Stablecoins and wrapped or staked copies (`WBTC`, `STETH`, ...) are ignored: see `scanner/config.py`.
- 3M candles are calendar quarters built from monthly candles.
- A hit is stamped with the time the bot detected it.
- The full scan first runs one price check, so touches since the last check are not lost.

## Tests

    pip install -r requirements-dev.txt && python -m pytest -q

`tests/baseline.py` is the original signal code, verbatim. `test_strategy_unchanged.py` compares the
scanner against it on random charts.
