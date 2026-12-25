import os
from dataclasses import dataclass, field

# Dollar and fiat pegged tickers. NOT here on purpose: FRAX (volatile since it took over FXS),
# USTC (depegged), XAUT and PAXG (gold tokens).
STABLE_BASES = """
USDC USDP USD1 TUSD FDUSD XUSD USDE USDY USDR U RLUSD PYUSD USDD USDTB DAI BUSD USDS USDG USDQ
USDX USDF USDB USDA USDH USDL USDM USD0 BFUSD GHO LUSD GUSD SUSD CRVUSD CUSD FRXUSD AUSD MUSD
RWUSD USAT
EUR EURI AEUR EURC EURT EURQ EURR EUROP GBP AUD KGST
""".split()

# Wrapped and staked copies of coins that are scanned under their own name.
WRAPPED_BASES = """
WBTC CBBTC TBTC LBTC SOLVBTC WETH WBETH STETH WSTETH CBETH RETH WEETH EZETH RSETH METH CMETH STONE
WBNB WSOL BNSOL BBSOL JITOSOL MSOL JUPSOL STSOL
""".split()

# Non-stables that were already on the hand-written ignore list.
ALSO_IGNORED = ("ZKJUSDT", "GODSUSDT", "IDOLUSDT", "ETH3LUSDT")

IGNORED_SYMBOLS = frozenset(f"{b}USDT" for b in STABLE_BASES + WRAPPED_BASES) | frozenset(ALSO_IGNORED)


def _env(name: str, default: str = ""):
    return field(default_factory=lambda: os.getenv(name) or default)


@dataclass
class Config:
    request_timeout: float = 5
    list_timeout: float = 30          # symbol lists and tickers are far bigger than 3 candles
    max_retries: int = 3
    max_tg_chars: int = 4000
    max_concurrency: int = 50
    redis_url: str = _env("REDIS_URL", "redis://localhost:6379/0")
    telegram_token: str = _env("TELEGRAM_BOT_TOKEN")
    chat_id: str = _env("TELEGRAM_CHAT_ID")
    proxy_url: str = _env("PROXY_LIST_URL")
    run_mode: str = _env("RUN_MODE", "full_scan")
    ignore_list_url: str = _env("IGNORE_LIST_URL", "https://pumpora.duckdns.org/api/ignored-symbols?format=txt")
    dry_run: bool = field(default_factory=lambda: os.getenv("DRY_RUN", "").lower() == "true")
